//go:build recovery

package recovery

import (
	"testing"
	"time"
)

func TestPerformanceTimingAllowsHandlerStartBeforeSubmitAcknowledgement(t *testing.T) {
	initiated := time.Unix(100, 0)
	manifest := []expectedTask{{ID: "task-email", Queue: "email"}}
	submissions := []performanceSubmission{{TaskID: "task-email", InitiatedAt: initiated, ReturnedAt: initiated.Add(5 * time.Millisecond), Created: true}}
	start := event{TaskID: "task-email", Kind: "handler_start", Attempt: 1, At: initiated.Add(time.Millisecond)}
	byQueue, beforeAck, err := performanceWaitSamples(manifest, submissions, []event{start})
	if err != nil || beforeAck != 1 || len(byQueue["email"]) != 1 || byQueue["email"][0] != time.Millisecond {
		t.Fatalf("unexpected wait evidence: samples=%v before acknowledgement=%d error=%v", byQueue, beforeAck, err)
	}
	if _, _, err := performanceWaitSamples(manifest, submissions, []event{start, start}); err == nil {
		t.Fatal("duplicate Handler start accepted")
	}
	if _, _, err := performanceWaitSamples(manifest, submissions, nil); err == nil {
		t.Fatal("missing Handler start accepted")
	}
	start.At = initiated.Add(-time.Millisecond)
	if _, _, err := performanceWaitSamples(manifest, submissions, []event{start}); err == nil {
		t.Fatal("Handler start before Submit invocation accepted")
	}
}
