//go:build recovery

package recovery

import (
	"strings"
	"testing"
	"time"
)

func TestRedisRestartFirstEvidenceDistinguishesWindowLossAndIndexAnomaly(t *testing.T) {
	manifest := []expectedTask{
		{ID: "synced", Queue: "default"},
		{ID: "confirmed", Queue: "email"},
		{ID: "unknown-present", Queue: "email"},
		{ID: "unknown-missing", Queue: "sms"},
		{ID: "not-sent", Queue: "sms"},
	}
	classes := map[string]restartSubmission{
		"confirmed": restartConfirmed, "unknown-present": restartUnknown,
		"unknown-missing": restartUnknown, "not-sent": restartNotSent,
	}
	state := snapshot{
		Tasks: map[string]map[string]string{
			"synced":          {"task_id": "synced", "queue": "default", "status": "pending"},
			"unknown-present": {"task_id": "unknown-present", "queue": "email", "status": "pending"},
		},
		Queues: map[string]queueIndexes{
			"default": {Pending: []string{"synced", "unknown-present"}},
			"email":   {Pending: []string{"unknown-present"}},
			"sms":     {},
		},
	}
	public := map[string]restartPublicRead{
		"synced":          {Task: &taskObservation{ID: "synced", Queue: "default", Status: "pending"}},
		"unknown-present": {Task: &taskObservation{ID: "unknown-present", Queue: "email", Status: "pending"}},
		"confirmed":       {Missing: true}, "unknown-missing": {Missing: true}, "not-sent": {Missing: true},
	}
	first := analyzeRestartState(manifest, 1, classes, state, public, false)
	if len(first.Rows) != 5 {
		t.Fatalf("expected first observation for each ID, got %+v", first)
	}
	if first.Counts[restartConfirmed].Missing != 1 || first.Counts[restartUnknown].Missing != 1 ||
		first.Counts[restartUnknown].Present != 1 || first.Counts[restartNotSent].Missing != 1 {
		t.Fatalf("retention outcomes were conflated: %+v", first.Counts)
	}
	if len(first.Rows[1].Problems) != 0 || len(first.Rows[2].Problems) != 1 ||
		len(first.Rows[3].Problems) != 0 || len(first.Rows[4].Problems) != 0 {
		t.Fatalf("first observation did not distinguish allowed window loss from foreign pending membership: %+v", first.Rows)
	}
}

func TestRedisRestartProbeAuditKeepsPartialRecoveryEvidence(t *testing.T) {
	probes := []expectedTask{
		{ID: "default-ok", Queue: "default", Result: "1"},
		{ID: "email-ok", Queue: "email", Result: "4"},
		{ID: "sms-ok", Queue: "sms", Result: "9"},
		{ID: "email-incomplete", Queue: "email", Result: "16"},
	}
	queues := []string{"default", "email", "sms"}
	state := snapshot{
		Tasks: map[string]map[string]string{
			"default-ok":       {"task_id": "default-ok", "queue": "default", "status": "completed", "attempts": "2", "result": "1"},
			"email-ok":         {"task_id": "email-ok", "queue": "email", "status": "completed", "attempts": "1", "result": "4"},
			"sms-ok":           {"task_id": "sms-ok", "queue": "sms", "status": "completed", "attempts": "1", "result": "9"},
			"email-incomplete": {"task_id": "email-incomplete", "queue": "email", "status": "running", "attempts": "1", "owner_id": "worker", "attempt_token": "token"},
		},
		Queues: map[string]queueIndexes{
			"default": {Pending: []string{"old-task"}},
			"email":   {Active: []string{"email-incomplete"}, Lease: []string{"email-incomplete", "100"}},
			"sms":     {},
		},
	}
	public := map[string]restartPublicRead{
		"default-ok":       {Task: &taskObservation{ID: "default-ok", Queue: "default", Status: "completed", Attempts: 2, MaxRetry: 10, Result: "1"}},
		"email-ok":         {Task: &taskObservation{ID: "email-ok", Queue: "email", Status: "completed", Attempts: 1, MaxRetry: 10, Result: "4"}},
		"sms-ok":           {Task: &taskObservation{ID: "sms-ok", Queue: "sms", Status: "completed", Attempts: 1, MaxRetry: 10, Result: "9"}},
		"email-incomplete": {Task: &taskObservation{ID: "email-incomplete", Queue: "email", Status: "running", Attempts: 1, MaxRetry: 10}},
	}
	baseline := []expectedTask{{ID: "old-task", Queue: "default"}}
	report := restartProbeReport{Submitted: 4, CorrectCompleted: make(map[string]int)}
	if err := report.audit(probes, baseline, queues, public, state, true); err != nil {
		t.Fatalf("valid partial recovery at the deadline: %v", err)
	}
	for _, queue := range queues {
		if got := report.CorrectCompleted[queue]; got != 1 {
			t.Fatalf("correct completions for %s=%d, want 1", queue, got)
		}
	}

	report.CorrectCompleted = make(map[string]int)
	state.Tasks["sms-ok"]["attempts"] = "12"
	state.Queues["sms"] = queueIndexes{Pending: []string{"email-incomplete"}}
	err := report.audit(probes, baseline, queues, public, state, true)
	if err == nil || !strings.Contains(err.Error(), "sms-ok") || !strings.Contains(err.Error(), "email-incomplete") ||
		report.CorrectCompleted["sms"] != 0 {
		t.Fatalf("invalid data or cross-queue membership accepted: counts=%v error=%v", report.CorrectCompleted, err)
	}
}

func TestRedisRestartReportChecksLateHandlerExitEvidence(t *testing.T) {
	start := event{Kind: "handler_start", At: time.Unix(100, 0), TaskID: "baseline-long", Attempt: 1, Worker: 0, PID: 101, Long: true}
	kill := event{Kind: "redis_sigkill_confirmed", At: start.At.Add(2 * time.Second)}
	history := []event{start, kill, {
		Kind: "handler_canceled", At: kill.At.Add(-time.Millisecond), TaskID: start.TaskID, Attempt: 1, Worker: 0, PID: 101,
	}}
	report := redisRestartReport{Outage: restartOutage{LongHandler: start, KillConfirmedAt: kill.At}}
	report.checkWorkerJournal(nil, nil, history)
	if len(report.Problems) != 1 || !strings.Contains(report.Problems[0], "baseline-long") {
		t.Fatalf("handler exit delivered after the kill event was ignored: %v", report.Problems)
	}

	report.Problems = nil
	history[2].At = kill.At.Add(time.Millisecond)
	report.checkWorkerJournal(nil, nil, history)
	if len(report.Problems) != 0 {
		t.Fatalf("handler exited only after Redis was killed: %v", report.Problems)
	}
}
