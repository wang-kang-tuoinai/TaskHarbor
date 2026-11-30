//go:build recovery

package recovery

import (
	"context"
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
		{At: fault.Ended.Add(time.Second), Kind: "handler_start", Worker: 2},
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
		Attempt: 1, Token: "old", Started: started, Ended: started.Add(time.Minute), Reclaimed: true, Unchanged: true,
		Delayed: &heldCommand{TaskID: "email-task", Token: "old", Reply: ":0\r\n"}}
	history := []event{
		{At: started.Add(time.Second), Kind: "proxy_blocked", Worker: 2},
		{At: started.Add(time.Second), Kind: "redis_network_error", Worker: 2, Timeout: true},
		{At: started.Add(time.Second), Kind: "handler_start", Worker: 1},
		{At: started.Add(50 * time.Second), Kind: "handler_start", Worker: 1, TaskID: fault.Target, Attempt: 2},
		{At: fault.Ended.Add(time.Second), Kind: "handler_start", Worker: 2},
	}
	if err := fault.verify(history); err == nil {
		t.Fatal("long outage passed without showing rejection against a newer running attempt")
	}
}

func TestMultiQueuePlannedFailureMustRetryInItsOwnQueue(t *testing.T) {
	id := "sms-task"
	fault := faultControl{Scenario: "failures", manifest: []expectedTask{{ID: id, Queue: "sms", Fail: true}}}
	state := snapshot{RedisTimeMS: 1000,
		Tasks: map[string]map[string]string{id: {
			"queue": "sms", "status": "retry_wait", "attempts": "1",
			"last_error": "drill planned failure in attempt <=2", "last_failed_at": "1000",
		}},
		Queues: map[string]queueIndexes{
			"default": {Retry: []string{id, "16000"}}, "email": {}, "sms": {},
		}}
	if err := fault.advance(context.Background(), state, nil, nil, nil, nil); err == nil {
		t.Fatal("planned sms failure passed with retry membership in default")
	}
	state.Queues["sms"], state.Queues["default"] = state.Queues["default"], queueIndexes{}
	if err := fault.advance(context.Background(), state, nil, nil, nil, nil); err != nil {
		t.Fatalf("owning-queue retry was rejected: %v", err)
	}
}
