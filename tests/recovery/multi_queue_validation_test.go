package recovery

import (
	"strings"
	"testing"
)

func TestMultiQueueBaselineChecksPublicTaskResults(t *testing.T) {
	manifest := []expectedTask{{ID: "task-email", Queue: "email", Result: `{"square":9}`}}
	valid := taskObservation{ID: "task-email", Queue: "email", Status: "completed", Attempts: 1, Result: `{"square":9}`}
	for _, test := range []struct {
		name, want string
		change     func(map[string]taskObservation)
	}{
		{"valid", "", func(map[string]taskObservation) {}},
		{"missing", "missing", func(tasks map[string]taskObservation) { delete(tasks, "task-email") }},
		{"wrong queue", "queue", func(tasks map[string]taskObservation) {
			task := valid
			task.Queue = "sms"
			tasks["task-email"] = task
		}},
		{"wrong result", "result", func(tasks map[string]taskObservation) {
			task := valid
			task.Result = `{"square":8}`
			tasks["task-email"] = task
		}},
		{"unfinished", "status", func(tasks map[string]taskObservation) {
			task := valid
			task.Status = "running"
			tasks["task-email"] = task
		}},
		{"retried", "attempts", func(tasks map[string]taskObservation) {
			task := valid
			task.Attempts = 2
			tasks["task-email"] = task
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			tasks := map[string]taskObservation{"task-email": valid}
			test.change(tasks)
			err := verifyPublicTasks(manifest, tasks)
			if test.want == "" && err != nil || test.want != "" && (err == nil || !strings.Contains(err.Error(), test.want)) {
				t.Fatalf("expected %q, got %v", test.want, err)
			}
		})
	}
}

func TestMultiQueueFaultsCheckPublicTaskRetryBudget(t *testing.T) {
	manifest := []expectedTask{{ID: "task-email", Queue: "email", Result: `{"square":9}`}}
	observed := map[string]taskObservation{"task-email": {
		ID: "task-email", Queue: "email", Status: "completed", Attempts: 2, Result: `{"square":9}`,
	}}
	if err := verifyTaskResults(manifest, observed, true); err == nil {
		t.Fatal("fault report accepted a missing GetTask retry budget")
	}
	task := observed["task-email"]
	task.MaxRetry = 10
	observed[task.ID] = task
	if err := verifyTaskResults(manifest, observed, true); err != nil {
		t.Fatalf("fault report rejected the configured retry budget: %v", err)
	}
}

func TestMultiQueueBaselineRejectsResidualIndexesAndIdentity(t *testing.T) {
	manifest := []expectedTask{{ID: "task-default", Queue: "default"}}
	queues := []string{"default", "email", "sms"}
	for _, test := range []struct {
		name, want string
		change     func(*snapshot)
	}{
		{"valid", "", func(*snapshot) {}},
		{"unobserved queue", "sms indexes missing", func(s *snapshot) { delete(s.Queues, "sms") }},
		{"foreign pending", "email pending", func(s *snapshot) {
			s.Queues["email"] = queueIndexes{Pending: []string{"unknown-id"}}
		}},
		{"foreign active", "sms active", func(s *snapshot) {
			s.Queues["sms"] = queueIndexes{Active: []string{"task-default"}}
		}},
		{"foreign lease", "email lease", func(s *snapshot) {
			s.Queues["email"] = queueIndexes{Lease: []string{"task-default", "123"}}
		}},
		{"foreign retry", "sms retry", func(s *snapshot) {
			s.Queues["sms"] = queueIndexes{Retry: []string{"task-default", "123"}}
		}},
		{"empty owner", "owner_id", func(s *snapshot) { s.Tasks["task-default"]["owner_id"] = "" }},
		{"empty token", "attempt_token", func(s *snapshot) { s.Tasks["task-default"]["attempt_token"] = "" }},
	} {
		t.Run(test.name, func(t *testing.T) {
			state := snapshot{Queues: map[string]queueIndexes{"default": {}, "email": {}, "sms": {}},
				Tasks: map[string]map[string]string{"task-default": {"task_id": "task-default"}}}
			test.change(&state)
			err := verifyCleanQueues(manifest, queues, state)
			if test.want == "" && err != nil || test.want != "" && (err == nil || !strings.Contains(err.Error(), test.want)) {
				t.Fatalf("expected %q, got %v", test.want, err)
			}
		})
	}
}

func TestMultiQueueBaselineChecksObservedRoutes(t *testing.T) {
	manifest := []expectedTask{{ID: "task-default", Queue: "default"}, {ID: "task-email", Queue: "email"},
		{ID: "task-sms", Queue: "sms"}}
	workers := []workerProcess{
		{workerConfig: workerConfig{Number: 0}, PID: 10},
		{workerConfig: workerConfig{Number: 1, Queues: []string{"default", "email"}}, PID: 20},
	}
	for _, test := range []struct {
		name, want string
		change     func([]event) []event
	}{
		{"valid", "", func(events []event) []event { return events }},
		{"default worker unobserved", "worker 0 never started", func(events []event) []event { return events[1:] }},
		{"wrong queue", "not configured for sms", func(events []event) []event {
			events[1].TaskID = "task-sms"
			return events
		}},
		{"wrong PID", "PID", func(events []event) []event {
			events[1].PID = 10
			return events
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			events := []event{{Kind: "handler_start", TaskID: "task-default", Worker: 0, PID: 10},
				{Kind: "handler_start", TaskID: "task-email", Worker: 1, PID: 20}}
			routes, err := verifyWorkerRoutes(manifest, workers, test.change(events))
			if test.want == "" {
				if err != nil || routes[0]["default"] != 1 || routes[1]["email"] != 1 {
					t.Fatalf("expected one start on each worker, got %v, %v", routes, err)
				}
			} else if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("expected %q, got %v", test.want, err)
			}
		})
	}
}
