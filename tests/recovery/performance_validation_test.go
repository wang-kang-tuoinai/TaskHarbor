//go:build recovery

package recovery

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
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

func TestPerformanceAuditSkipsFinalStateFileWhenSnapshotReadFails(t *testing.T) {
	directory := t.TempDir()
	rdb := redis.NewClient(drillRedisOptions("127.0.0.1:6379"))
	if err := rdb.Close(); err != nil {
		t.Fatal(err)
	}
	var report performanceRound
	err := auditPerformanceRound(context.Background(), directory, rdb, nil, nil, performanceTrace{}, performanceTrace{}, nil, nil, &report)
	if !errors.Is(err, redis.ErrClosed) {
		t.Fatalf("audit did not return snapshot read failure: %v", err)
	}
	if _, err := os.Stat(filepath.Join(directory, "final-state.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed snapshot should not have a final-state file: %v", err)
	}
}
