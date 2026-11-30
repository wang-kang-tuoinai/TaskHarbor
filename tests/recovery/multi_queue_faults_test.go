//go:build recovery

package recovery

import (
	"context"
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"
)

func TestMultiQueueRecoveryFaults(t *testing.T) {
	runDrill(t, []string{"worker-crash", "short-network", "long-network", "failures"}, threeQueueTopology)
}

func TestMultiQueueCrashRequiresW1ToTakeOverW2EmailTask(t *testing.T) {
	started := time.Now()
	fault := faultControl{Scenario: "worker-crash", Target: "email-task", TargetQueue: "email", TargetWorker: 2,
		Attempt: 1, Started: started, Ended: started.Add(time.Second), Reclaimed: true}
	history := []event{
		{At: started.Add(-time.Second), Kind: "handler_start", Worker: 2, TaskID: fault.Target, Attempt: 1, Long: true},
		{At: fault.Ended, Kind: "worker_exit", Worker: 2},
		{At: started.Add(time.Minute), Kind: "handler_start", Worker: 3, TaskID: fault.Target, Attempt: 2, Long: true},
	}
	if err := fault.verify(history); err == nil {
		t.Fatal("crash coverage passed without W1 taking over the W2 email task")
	}
	history[2].Worker = 1
	if err := fault.verify(history); err != nil {
		t.Fatalf("W1 takeover of the W2 task was rejected: %v", err)
	}
}

func TestMultiQueueShortNetworkRequiresW2IsolationAndRecovery(t *testing.T) {
	started := time.Now()
	fault := faultControl{Scenario: "short-network", Target: "email-task", TargetQueue: "email", TargetWorker: 2,
		Attempt: 1, Started: started, Ended: started.Add(5 * time.Second)}
	history := []event{
		{At: started.Add(time.Second), Kind: "proxy_blocked", Worker: 2},
		{At: started.Add(time.Second), Kind: "redis_network_error", Worker: 2},
		{At: started.Add(time.Second), Kind: "handler_start", Worker: 1},
		{At: fault.Ended.Add(time.Second), Kind: "handler_start", Worker: 2, TaskID: "next-task", Attempt: 1},
	}
	if err := fault.verify(history); err != nil {
		t.Fatalf("real W2 isolation and recovery were rejected: %v", err)
	}
	history[1].Worker = 0
	if err := fault.verify(history); err == nil {
		t.Fatal("short outage passed with a network error from a different worker")
	}
}

func TestMultiQueueLongNetworkRequiresReplayAgainstRunningTakeover(t *testing.T) {
	started := time.Now()
	fault := faultControl{Scenario: "long-network", Target: "email-task", TargetQueue: "email", TargetWorker: 2,
		Attempt: 1, Token: "old", OriginalOwner: "owner-2", Started: started, Ended: started.Add(time.Minute),
		Reclaimed: true, Unchanged: true,
		Delayed: &heldCommand{TaskID: "email-task", Token: "old", Queue: "email", Wire: []byte("captured request"), Reply: ":0\r\n"}}
	history := []event{
		{At: started.Add(time.Second), Kind: "proxy_blocked", Worker: 2},
		{At: started.Add(time.Second), Kind: "redis_network_error", Worker: 2, Timeout: true},
		{At: started.Add(time.Second), Kind: "handler_start", Worker: 1},
		{At: started.Add(50 * time.Second), Kind: "handler_start", Worker: 1, TaskID: fault.Target, Attempt: 2},
		{At: fault.Ended.Add(time.Second), Kind: "handler_start", Worker: 2, TaskID: "next-task", Attempt: 1},
	}
	if err := fault.verify(history); err == nil {
		t.Fatal("long outage passed without showing rejection against a newer running attempt")
	}
	fault.Takeover = &history[3]
	fields := map[string]string{"task_id": fault.Target, "status": "running", "queue": "email", "attempts": "2",
		"owner_id": "owner-1", "attempt_token": "new"}
	observe := func(now int64, active []string, lease string) *targetObservation {
		state := snapshot{RedisTimeMS: now, Tasks: map[string]map[string]string{fault.Target: maps.Clone(fields)},
			Queues: map[string]queueIndexes{"email": {Active: active, Lease: []string{fault.Target, lease}}}}
		observation := targetState(state, fault.Target)
		return &observation
	}
	active := []string{fault.Target}
	fault.BeforeReplay = observe(50_000, active, "78000")
	for _, tc := range []struct {
		name, score, problem string
		active               []string
	}{
		{name: "unchanged", score: "78000", active: active},
		{name: "concurrent renew", score: "80500", active: active},
		{name: "active removed", score: "78000", problem: "active"},
		{name: "lease shortened", score: "77000", active: active, problem: "lease"},
		{name: "lease added outside replay window", score: "79999", active: active, problem: "lease"},
		{name: "lease extended beyond configured duration", score: "81001", active: active, problem: "lease"},
		{name: "lease expired", score: "51000", active: active, problem: "lease"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fault.AfterReplay = observe(51_000, tc.active, tc.score)
			err := fault.verify(history)
			if tc.problem == "" && err != nil || tc.problem != "" && (err == nil || !strings.Contains(err.Error(), tc.problem)) {
				t.Fatalf("expected %q, got %v", tc.problem, err)
			}
		})
	}
}

func TestMultiQueuePlannedFailureMustRetryInItsOwnQueue(t *testing.T) {
	id := "sms-task"
	fault := faultControl{Scenario: "failures", manifest: []expectedTask{{ID: id, Queue: "sms", Fail: true}}}
	state := snapshot{RedisTimeMS: 1000,
		Tasks: map[string]map[string]string{id: {
			"queue": "sms", "status": "retry_wait", "attempts": "1",
			"last_error": "drill planned failure in attempt <=2", "last_failed_at": "1000", "last_claimed_at": "100",
		}},
		Queues: map[string]queueIndexes{
			"default": {Retry: []string{id, "16000"}}, "email": {}, "sms": {},
		}}
	if err := fault.advance(context.Background(), state, nil, nil, nil, nil); err == nil {
		t.Fatal("planned sms failure passed with retry membership in default")
	}
	state.Queues["sms"], state.Queues["default"] = state.Queues["default"], queueIndexes{}
	state.Queues["email"] = queueIndexes{Pending: []string{id}}
	if err := fault.advance(context.Background(), state, nil, nil, nil, nil); err == nil {
		t.Fatal("planned sms failure passed with pending membership in email")
	}
	state.Queues["email"] = queueIndexes{}
	if err := fault.advance(context.Background(), state, nil, nil, nil, nil); err != nil {
		t.Fatalf("owning-queue retry was rejected: %v", err)
	}
}

func TestMultiQueuePlannedFailureCountsAttemptsWithoutHandlerReturns(t *testing.T) {
	queues := []string{"default", "email", "sms"}
	state := snapshot{RedisTimeMS: 1000, Tasks: make(map[string]map[string]string), Queues: make(map[string]queueIndexes)}
	fault := faultControl{Scenario: "failures"}
	started := time.Now()
	var history []event
	for i := range 100 {
		id, worker := fmt.Sprintf("task-%04d", i), i%len(queues)
		queue := queues[worker]
		fault.manifest = append(fault.manifest, expectedTask{ID: id, Queue: queue, Fail: true})
		state.Tasks[id] = map[string]string{"queue": queue, "status": "retry_wait", "attempts": "2",
			"last_error": "drill planned failure in attempt <=2", "last_failed_at": "1000", "last_claimed_at": "100"}
		indexes := state.Queues[queue]
		indexes.Retry = append(indexes.Retry, id, "16000")
		state.Queues[queue] = indexes
		history = append(history,
			event{At: started, Kind: "handler_start", Worker: worker, TaskID: id, Attempt: 2},
			event{At: started.Add(time.Second), Kind: "handler_return", Worker: worker, TaskID: id, Attempt: 2, Detail: "planned failure"},
			event{At: started.Add(17 * time.Second), Kind: "handler_start", Worker: worker, TaskID: id, Attempt: 3},
			event{At: started.Add(18 * time.Second), Kind: "handler_return", Worker: worker, TaskID: id, Attempt: 3, Detail: "success"})
	}
	if err := fault.advance(context.Background(), state, nil, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	state.RedisTimeMS = 18000
	clear(state.Queues)
	for _, fields := range state.Tasks {
		fields["status"], fields["attempts"], fields["last_claimed_at"] = "completed", "3", "17000"
	}
	if err := fault.advance(context.Background(), state, nil, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := fault.verify(history); err != nil {
		t.Fatalf("a consumed attempt without a Handler return prevented failure coverage: %v", err)
	}
	if err := fault.verify(append(history[:2:2], history[3:]...)); err == nil {
		t.Fatal("failure coverage passed without observing the later Handler start")
	}
	history = append(history, event{At: started.Add(-time.Second), Kind: "handler_return", TaskID: "task-0000", Attempt: 1, Detail: "planned failure"})
	if err := fault.verify(history); err == nil {
		t.Fatal("failure coverage passed with an actual Handler failure lacking retry evidence")
	}
}
