//go:build recovery

package recovery

import (
	"fmt"
	"testing"
	"time"
)

func TestMultiProcessRecovery(t *testing.T) {
	runDrill(t, []string{"baseline", "worker-crash", "short-network", "long-network", "failures"},
		drillTopology{TaskQueues: []string{"default"}, WorkerQueues: make([][]string, 3)})
}

const multiQueueBaseline = "multi-queue-baseline"

var threeQueueTopology = drillTopology{
	TaskQueues:   []string{"default", "email", "sms"},
	WorkerQueues: [][]string{nil, {"default", "email"}, {"email", "sms"}, {"sms", "default"}},
}

func TestMultiQueueRecoveryBaseline(t *testing.T) {
	runDrill(t, []string{multiQueueBaseline}, threeQueueTopology)
}

func TestPlannedFailureCoverageNeedsRetryAndCompletionEvidence(t *testing.T) {
	fault := faultControl{Scenario: "failures", FailurePaths: make(map[string]map[string]bool)}
	var events []event
	for i := range 100 {
		id := fmt.Sprintf("task-%04d", i)
		fault.FailurePaths[id] = map[string]bool{"retry_wait/1": true, "retry_wait/2": true, "completed/3": true}
		events = append(events, event{Kind: "handler_return", TaskID: id, Attempt: 1, Detail: "planned failure"})
	}
	if err := fault.verify(events); err != nil {
		t.Fatal(err)
	}
	delete(fault.FailurePaths["task-0000"], "retry_wait/1")
	delete(fault.FailurePaths["task-0000"], "retry_wait/2")
	if err := fault.verify(events); err == nil {
		t.Fatal("completed task without observed retry was accepted as failure-path coverage")
	}
}

func TestLongNetworkCoverageRequiresRealOldRequestRejection(t *testing.T) {
	fault := faultControl{Scenario: "long-network", Target: "task", Attempt: 1,
		Started: time.Now().Add(-time.Minute), Ended: time.Now(), Reclaimed: true}
	events := []event{{Kind: "handler_start", TaskID: "task", Attempt: 2, Worker: 1}}
	if err := fault.verify(events); err == nil {
		t.Fatal("long outage passed without a real delayed request and rejection")
	}
}

func TestNetworkCoverageRequiresIsolationAndRecoveryEvidence(t *testing.T) {
	fault := faultControl{Scenario: "short-network", Target: "task", Attempt: 1, Started: time.Now(), Reclaimed: true}
	events := []event{{Kind: "handler_start", TaskID: "task", Attempt: 2, Worker: 1}}
	if err := fault.verify(events); err == nil {
		t.Fatal("network scenario passed with only crash recovery evidence")
	}
}

func TestSingleQueueNetworkCoverageRequiresHealthyHandlerReturn(t *testing.T) {
	started := time.Now()
	fault := faultControl{Scenario: "short-network", Target: "task", Started: started, Ended: started.Add(5 * time.Second)}
	history := []event{
		{At: started.Add(time.Second), Kind: "proxy_blocked", Worker: 0},
		{At: started.Add(time.Second), Kind: "redis_network_error", Worker: 0},
		{At: started.Add(time.Second), Kind: "handler_start", Worker: 1},
		{At: fault.Ended.Add(time.Second), Kind: "handler_start", Worker: 0},
	}
	if err := fault.verify(history); err == nil {
		t.Fatal("network coverage passed with only a healthy Handler start during isolation")
	}
	history = append(history, event{At: started.Add(2 * time.Second), Kind: "handler_return", Worker: 1})
	if err := fault.verify(history); err != nil {
		t.Fatalf("healthy Handler return during isolation was rejected: %v", err)
	}
}
