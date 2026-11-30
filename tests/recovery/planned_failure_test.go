//go:build recovery

package recovery

import (
	"fmt"
	"strconv"
)

type retryObservation struct {
	RedisTimeMS int64 `json:"redis_time_ms"`
	FailedAtMS  int64 `json:"last_failed_at_ms"`
	RetryAtMS   int64 `json:"retry_score_ms"`
}

type plannedRetry struct {
	Queue            string                   `json:"queue"`
	Waiting          map[int]retryObservation `json:"retry_wait_by_attempt"`
	FailureReturns   map[int]event            `json:"failure_returns_by_attempt"`
	Success          *event                   `json:"completed_handler_return,omitempty"`
	CompletedAttempt int                      `json:"completed_attempt,omitempty"`
}

func (f *faultControl) observePlannedRetries(state snapshot) error {
	if f.PlannedRetries == nil {
		f.PlannedRetries = make(map[string]*plannedRetry)
		for _, task := range f.manifest {
			if task.Fail {
				f.PlannedRetries[task.ID] = &plannedRetry{Queue: task.Queue, Waiting: make(map[int]retryObservation)}
			}
		}
	}
	scores := make(map[string]string, len(f.PlannedRetries))
	for queue, indexes := range state.Queues {
		for i := 0; i < len(indexes.Retry); i += 2 {
			id := indexes.Retry[i]
			if retry := f.PlannedRetries[id]; retry != nil {
				if retry.Queue != queue {
					return fmt.Errorf("planned failure %s entered %s retry index, want %s", id, queue, retry.Queue)
				}
				scores[id] = indexes.Retry[i+1]
			}
		}
	}
	for id, retry := range f.PlannedRetries {
		fields := state.Tasks[id]
		attempt, _ := strconv.Atoi(fields["attempts"])
		if fields["status"] == "completed" {
			retry.CompletedAttempt = attempt
		}
		if fields["status"] != "retry_wait" || fields["last_error"] != "drill planned failure in attempt <=2" {
			continue
		}
		failedAt, failedErr := strconv.ParseInt(fields["last_failed_at"], 10, 64)
		retryAt, retryErr := strconv.ParseInt(scores[id], 10, 64)
		// 快照内的详情与索引来自同一原子读取，可以直接核对所属队列。
		if fields["queue"] != retry.Queue || failedErr != nil || retryErr != nil ||
			attempt < 1 || attempt > 2 || retryAt-failedAt != 15_000 {
			return fmt.Errorf("planned failure %s has inconsistent retry evidence in %s at attempt %d", id, retry.Queue, attempt)
		}
		if _, alreadyObserved := retry.Waiting[attempt]; !alreadyObserved {
			retry.Waiting[attempt] = retryObservation{RedisTimeMS: state.RedisTimeMS, FailedAtMS: failedAt, RetryAtMS: retryAt}
		}
	}
	return nil
}

func (f *faultControl) verifyPlannedRetries(events []event) error {
	for _, e := range events {
		if retry := f.PlannedRetries[e.TaskID]; retry != nil && e.Kind == "handler_return" {
			switch e.Detail {
			case "planned failure":
				if retry.FailureReturns == nil {
					retry.FailureReturns = make(map[int]event, 2)
				}
				retry.FailureReturns[e.Attempt] = e
			case "success":
				if e.Attempt == retry.CompletedAttempt {
					retry.Success = &e
				}
			}
		}
	}
	if len(f.PlannedRetries) != 100 {
		return fmt.Errorf("manifest has %d planned failures, want 100", len(f.PlannedRetries))
	}
	covered := make(map[string]int, 3)
	for id, retry := range f.PlannedRetries {
		for attempt := 1; attempt <= 2; attempt++ {
			_, failed := retry.FailureReturns[attempt]
			_, waiting := retry.Waiting[attempt]
			if !failed || !waiting {
				return fmt.Errorf("planned failure %s in %s lacks Handler failure or retry index at attempt %d", id, retry.Queue, attempt)
			}
		}
		if retry.CompletedAttempt < 3 || retry.Success == nil {
			return fmt.Errorf("planned failure %s in %s lacks completion on a subsequent attempt", id, retry.Queue)
		}
		covered[retry.Queue]++
	}
	for _, queue := range []string{"default", "email", "sms"} {
		if covered[queue] == 0 {
			return fmt.Errorf("no planned failure retry verified in %s", queue)
		}
	}
	return nil
}
