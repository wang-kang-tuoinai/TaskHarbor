//go:build recovery

package recovery

import "testing"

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
