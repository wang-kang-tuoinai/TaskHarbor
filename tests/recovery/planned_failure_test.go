//go:build recovery

package recovery

import (
	"fmt"
	"strconv"
)

type retryObservation struct {
	RedisTimeMS int64 `json:"redis_time_ms"`
	ClaimedAtMS int64 `json:"last_claimed_at_ms"`
	FailedAtMS  int64 `json:"last_failed_at_ms"`
	RetryAtMS   int64 `json:"retry_score_ms"`
}

type plannedRetry struct {
	Queue                string                   `json:"queue"`
	Waiting              map[int]retryObservation `json:"retry_wait_by_attempt"`
	FailureReturns       map[int]event            `json:"failure_returns_by_attempt"`
	StartsAfterWait      map[int]event            `json:"handler_starts_after_wait"`
	Success              *event                   `json:"completed_handler_return,omitempty"`
	CompletedAttempt     int                      `json:"completed_attempt,omitempty"`
	CompletedClaimedAtMS int64                    `json:"completed_last_claimed_at_ms,omitempty"`
}

type retryCoverage struct {
	Tasks            int `json:"tasks"`
	ConfirmedRetries int `json:"confirmed_retries"`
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
		for _, id := range indexes.Pending {
			if retry := f.PlannedRetries[id]; retry != nil && retry.Queue != queue {
				return fmt.Errorf("planned failure %s entered %s pending index, want %s", id, queue, retry.Queue)
			}
		}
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
			retry.CompletedClaimedAtMS, _ = strconv.ParseInt(fields["last_claimed_at"], 10, 64)
		}
		if fields["status"] != "retry_wait" || fields["last_error"] != "drill planned failure in attempt <=2" {
			continue
		}
		failedAt, failedErr := strconv.ParseInt(fields["last_failed_at"], 10, 64)
		retryAt, retryErr := strconv.ParseInt(scores[id], 10, 64)
		claimedAt, claimErr := strconv.ParseInt(fields["last_claimed_at"], 10, 64)
		// 快照内的详情与索引来自同一原子读取，可以直接核对所属队列。
		if fields["queue"] != retry.Queue || failedErr != nil || retryErr != nil || claimErr != nil ||
			attempt < 1 || attempt > 2 || retryAt-failedAt != drillRetryDelay.Milliseconds() {
			return fmt.Errorf("planned failure %s has inconsistent retry evidence in %s at attempt %d", id, retry.Queue, attempt)
		}
		if _, alreadyObserved := retry.Waiting[attempt]; !alreadyObserved {
			retry.Waiting[attempt] = retryObservation{RedisTimeMS: state.RedisTimeMS, ClaimedAtMS: claimedAt, FailedAtMS: failedAt, RetryAtMS: retryAt}
		}
	}
	return nil
}

func (f *faultControl) verifyPlannedRetries(events []event) error {
	if len(f.PlannedRetries) != 100 {
		return fmt.Errorf("manifest has %d planned failures, want 100", len(f.PlannedRetries))
	}
	starts := make(map[string]map[int]event, len(f.PlannedRetries))
	for id, retry := range f.PlannedRetries {
		starts[id] = make(map[int]event, 3)
		retry.FailureReturns = make(map[int]event, 2)
		retry.StartsAfterWait = make(map[int]event, 2)
		retry.Success = nil
	}
	for _, e := range events {
		retry := f.PlannedRetries[e.TaskID]
		if retry == nil {
			continue
		}
		switch e.Kind {
		case "handler_start":
			starts[e.TaskID][e.Attempt] = e
		case "handler_return":
			switch e.Detail {
			case "planned failure":
				retry.FailureReturns[e.Attempt] = e
			case "success":
				if e.Attempt == retry.CompletedAttempt {
					retry.Success = &e
				}
			}
		}
	}
	f.PlannedRetryCoverage = make(map[string]retryCoverage, 3)
	for id, retry := range f.PlannedRetries {
		completedStart := starts[id][retry.CompletedAttempt]
		if retry.CompletedAttempt < 3 || retry.Success == nil || completedStart.At.IsZero() ||
			completedStart.Worker != retry.Success.Worker || completedStart.PID != retry.Success.PID || !completedStart.At.Before(retry.Success.At) {
			return fmt.Errorf("planned failure %s in %s lacks completion on a subsequent attempt", id, retry.Queue)
		}
		// Claim 响应丢失也会消耗尝试次数。验证实际 Handler 失败的每一次等待和后续领取。
		if len(retry.FailureReturns) == 0 || len(retry.FailureReturns) != len(retry.Waiting) {
			return fmt.Errorf("planned failure %s in %s lacks matching Handler failures and retry waits", id, retry.Queue)
		}
		for attempt, failed := range retry.FailureReturns {
			waiting, ok := retry.Waiting[attempt]
			if !ok {
				return fmt.Errorf("planned failure %s in %s lacks a retry wait for attempt %d", id, retry.Queue, attempt)
			}
			laterStart, claimedAt := completedStart, retry.CompletedClaimedAtMS
			if next, ok := retry.Waiting[attempt+1]; ok {
				laterStart, claimedAt = starts[id][attempt+1], next.ClaimedAtMS
			}
			// Handler 路由由场景统一验证。用 Redis 时间核对重新领取未早于对应的重试分数。
			if !laterStart.At.After(failed.At) || claimedAt < waiting.RetryAtMS {
				return fmt.Errorf("planned failure %s in %s lacks a later Handler start after retry wait at attempt %d", id, retry.Queue, attempt)
			}
			retry.StartsAfterWait[attempt] = laterStart
		}
		coverage := f.PlannedRetryCoverage[retry.Queue]
		coverage.Tasks++
		coverage.ConfirmedRetries += len(retry.StartsAfterWait)
		f.PlannedRetryCoverage[retry.Queue] = coverage
	}
	for _, queue := range []string{"default", "email", "sms"} {
		if f.PlannedRetryCoverage[queue].Tasks == 0 {
			return fmt.Errorf("no planned failure retry verified in %s", queue)
		}
	}
	return nil
}
