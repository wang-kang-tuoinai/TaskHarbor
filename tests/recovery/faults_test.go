//go:build recovery

package recovery

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

type targetObservation struct {
	RedisTimeMS int64             `json:"redis_time_ms"`
	Fields      map[string]string `json:"fields"`
	Active      bool              `json:"active"`
	LeaseScore  string            `json:"lease_score,omitempty"`
}

type faultControl struct {
	TargetQueue          string                     `json:"target_queue,omitempty"`
	TargetWorker         int                        `json:"target_worker"`
	OriginalStart        *event                     `json:"target_handler_start,omitempty"`
	Takeover             *event                     `json:"takeover_handler_start,omitempty"`
	WorkerExit           *event                     `json:"target_worker_exit,omitempty"`
	OriginalOwner        string                     `json:"old_owner,omitempty"`
	BeforeReplay         *targetObservation         `json:"before_old_report_delivery,omitempty"`
	AfterReplay          *targetObservation         `json:"after_old_report_delivery,omitempty"`
	Scenario             string                     `json:"scenario"`
	Target               string                     `json:"target,omitempty"`
	Token                string                     `json:"old_token,omitempty"`
	Attempt              int                        `json:"old_attempt,omitempty"`
	Started              time.Time                  `json:"started,omitempty"`
	Ended                time.Time                  `json:"ended,omitempty"`
	LeaseAtFault         string                     `json:"lease_at_fault,omitempty"`
	Reclaimed            bool                       `json:"lease_reclaim_observed"`
	Delayed              *heldCommand               `json:"actual_delayed_request,omitempty"`
	Unchanged            bool                       `json:"new_result_unchanged_after_delayed_request"`
	Observations         []targetObservation        `json:"target_observations,omitempty"`
	FailurePaths         map[string]map[string]bool `json:"planned_failure_paths,omitempty"`
	PlannedRetries       map[string]*plannedRetry   `json:"planned_retries,omitempty"`
	PlannedRetryCoverage map[string]retryCoverage   `json:"planned_retry_coverage_by_queue,omitempty"`
	manifest             []expectedTask
}

func targetState(state snapshot, id string) targetObservation {
	observation := targetObservation{RedisTimeMS: state.RedisTimeMS, Fields: state.Tasks[id]}
	indexes := state.Queues[observation.Fields["queue"]]
	observation.Active = slices.Contains(indexes.Active, id)
	lease := indexes.Lease
	for i := 0; i < len(lease); i += 2 {
		if lease[i] == id {
			observation.LeaseScore = lease[i+1]
			break
		}
	}
	return observation
}

func (f *faultControl) advance(ctx context.Context, state snapshot, events *journal, workers []*childWorker, proxy *networkProxy, rdb *redis.Client) error {
	if f.Scenario == "baseline" {
		return nil
	}
	if f.Scenario == "failures" {
		if f.manifest != nil {
			return f.observePlannedRetries(state)
		}
		if f.FailurePaths == nil {
			f.FailurePaths = make(map[string]map[string]bool)
		}
		for id, fields := range state.Tasks {
			if fields["last_error"] == "drill planned failure in attempt <=2" || f.FailurePaths[id] != nil {
				if f.FailurePaths[id] == nil {
					f.FailurePaths[id] = make(map[string]bool)
				}
				f.FailurePaths[id][fields["status"]+"/"+fields["attempts"]] = true
			}
		}
		return nil
	}
	if f.Target == "" {
		for _, e := range events.all() {
			fields := state.Tasks[e.TaskID]
			if e.Kind != "handler_start" || e.Worker != f.TargetWorker || !e.Long || fields["status"] != "running" ||
				fields["attempts"] != strconv.Itoa(e.Attempt) || f.TargetQueue != "" && (fields["queue"] != f.TargetQueue || e.Attempt != 1) {
				continue
			}
			f.Target, f.Token, f.Attempt = e.TaskID, fields["attempt_token"], e.Attempt
			f.OriginalStart = &e
			f.OriginalOwner = fields["owner_id"]
			f.LeaseAtFault = targetState(state, f.Target).LeaseScore
			if f.Token == "" || f.OriginalOwner == "" || f.LeaseAtFault == "" {
				return errors.New("fault target has no current execution identity or lease")
			}
			switch f.Scenario {
			case "worker-crash":
				f.Started = time.Now().UTC()
				events.record(event{Kind: "fault_started", Worker: f.TargetWorker, PID: e.PID, TaskID: f.Target, Attempt: f.Attempt, Detail: "forced process termination"})
				if err := workers[f.TargetWorker].kill(f.TargetQueue == ""); err != nil {
					return err
				}
				f.Ended = time.Now().UTC()
			case "short-network":
				proxy.Isolate("cut", f.Target)
				f.Started = time.Now().UTC()
				events.record(event{Kind: "fault_started", Worker: f.TargetWorker, PID: e.PID, TaskID: f.Target, Attempt: f.Attempt, Detail: "cut existing and new connections"})
			case "long-network":
				// 先由 Handler 启动事件布置屏障，再让真实成功请求触发隔离。
				// 这样捕获的旧请求确实来自平台，且从未被 Redis 执行。
				var match func([]frame) bool
				if f.TargetQueue != "" {
					var expectedResult string
					for _, task := range f.manifest {
						if task.ID == f.Target {
							expectedResult = task.Result
							break
						}
					}
					if expectedResult == "" {
						return fmt.Errorf("fault target %s missing expected result", f.Target)
					}
					prefix, token := "taskq:"+f.TargetQueue+":", f.Token
					match = func(args []frame) bool {
						return args[3].text == "taskq:meta:"+e.TaskID && args[4].text == prefix+"active" &&
							args[5].text == prefix+"lease" && args[7].text == token &&
							args[8].text == expectedResult && args[9].text == f.TargetQueue
					}
				}
				proxy.ArmLongOutage(f.Target, match)
				events.record(event{Kind: "outage_armed", Worker: f.TargetWorker, PID: e.PID, TaskID: f.Target, Attempt: f.Attempt})
			}
			break
		}
	}
	if f.Scenario == "long-network" && f.Target != "" && f.Started.IsZero() {
		for _, e := range events.all() {
			if e.Kind == "fault_started" && e.TaskID == f.Target {
				f.Started = e.At
				break
			}
		}
	}
	if f.Target != "" {
		observation := targetState(state, f.Target)
		f.Observations = append(f.Observations, observation)
		// 已在途的续租可能先于断网在 Redis 生效，保留原执行尝试最后一次可见的租约。
		if f.Scenario == "long-network" && observation.Fields["attempt_token"] == f.Token && observation.LeaseScore != "" {
			f.LeaseAtFault = observation.LeaseScore
		}
		if observation.Fields["last_error"] == "lease expired" {
			failedAt, err := strconv.ParseInt(observation.Fields["last_failed_at"], 10, 64)
			lease, leaseErr := strconv.ParseInt(f.LeaseAtFault, 10, 64)
			if err == nil && leaseErr == nil && failedAt >= lease && observation.RedisTimeMS >= lease {
				f.Reclaimed = true
			}
		}
	}
	if f.Scenario == "long-network" && f.TargetQueue != "" {
		return f.advanceMultiQueueLongOutage(ctx, state, events, proxy, rdb)
	}
	duration := 5 * time.Second
	if f.Scenario == "long-network" {
		duration = 45 * time.Second
	}
	if (f.Scenario == "short-network" || f.Scenario == "long-network") && !f.Started.IsZero() && f.Ended.IsZero() && time.Since(f.Started) >= duration {
		proxy.Restore()
		f.Ended = time.Now().UTC()
		events.record(event{Kind: "network_restored", Worker: f.TargetWorker, TaskID: f.Target, Detail: "target path restored"})
	}
	if f.Scenario == "long-network" && !f.Ended.IsZero() && f.Delayed == nil {
		fields := state.Tasks[f.Target]
		attempts, err := strconv.Atoi(fields["attempts"])
		if err == nil && attempts > f.Attempt && fields["status"] == "completed" {
			request, cancel := context.WithTimeout(ctx, 3*time.Second)
			held, err := proxy.DeliverHeld(request)
			cancel()
			f.Delayed = &held
			if err != nil {
				return err
			}
			after, err := readSnapshot(ctx, rdb, []expectedTask{{ID: f.Target}})
			if err != nil {
				return err
			}
			f.Unchanged = reflect.DeepEqual(fields, after.Tasks[f.Target])
			if !f.Unchanged {
				return errors.New("delayed old report changed the completed task")
			}
			events.record(event{Kind: "old_report_rejected", Worker: 0, TaskID: f.Target, Detail: held.Reply})
		}
	}
	return nil
}

func (f *faultControl) advanceMultiQueueLongOutage(ctx context.Context, state snapshot, events *journal, proxy *networkProxy, rdb *redis.Client) error {
	if f.Started.IsZero() || !f.Ended.IsZero() {
		return nil
	}
	if f.Reclaimed && f.Delayed == nil {
		before := targetState(state, f.Target)
		fields := before.Fields
		attempt, attemptErr := strconv.Atoi(fields["attempts"])
		lease, leaseErr := strconv.ParseInt(before.LeaseScore, 10, 64)
		if attemptErr == nil && leaseErr == nil && attempt > f.Attempt && lease > before.RedisTimeMS &&
			fields["status"] == "running" && fields["queue"] == f.TargetQueue &&
			fields["owner_id"] != "" && fields["owner_id"] != f.OriginalOwner &&
			fields["attempt_token"] != "" && fields["attempt_token"] != f.Token {
			for _, e := range events.all() {
				if e.Kind == "handler_start" && e.TaskID == f.Target && e.Attempt == attempt && e.Worker == 1 && e.At.After(f.Started) {
					f.Takeover = &e
					break
				}
			}
			if f.Takeover != nil {
				// 保持 W2 隔离，在 W1 仍持有新执行权时递交真实旧请求。
				f.BeforeReplay = &before
				request, cancel := context.WithTimeout(ctx, 3*time.Second)
				held, err := proxy.DeliverHeld(request)
				cancel()
				f.Delayed = &held
				if err != nil {
					return err
				}
				after, err := readSnapshot(ctx, rdb, []expectedTask{{ID: f.Target}}, f.TargetQueue)
				if err != nil {
					return err
				}
				observed := targetState(after, f.Target)
				f.AfterReplay = &observed
				events.record(event{Kind: "old_report_rejected", Worker: f.TargetWorker, TaskID: f.Target, Attempt: f.Attempt, Detail: held.Reply})
			}
		}
	}
	if f.Delayed != nil && time.Since(f.Started) >= 45*time.Second {
		proxy.Restore()
		f.Ended = time.Now().UTC()
		events.record(event{Kind: "network_restored", Worker: f.TargetWorker, TaskID: f.Target, Detail: "target path restored"})
	}
	return nil
}

func (f *faultControl) verifyRunningReplay(events []event) error {
	before, after := f.BeforeReplay, f.AfterReplay
	if !f.Reclaimed || before == nil || after == nil || f.Takeover == nil {
		return errors.New("long outage did not prove rejection against a newer running attempt")
	}
	fields := before.Fields
	takeover := *f.Takeover
	if takeover.Kind != "handler_start" || takeover.Worker != 1 || takeover.TaskID != f.Target || takeover.Attempt <= f.Attempt ||
		!takeover.At.After(f.Started) || !takeover.At.Before(f.Ended) || !slices.Contains(events, takeover) ||
		fields["task_id"] != f.Target || fields["queue"] != f.TargetQueue || fields["status"] != "running" ||
		fields["attempts"] != strconv.Itoa(takeover.Attempt) || fields["owner_id"] == "" || fields["owner_id"] == f.OriginalOwner ||
		fields["attempt_token"] == "" || fields["attempt_token"] == f.Token {
		return errors.New("old report was not delivered against the W1 takeover of the target task")
	}
	if !reflect.DeepEqual(fields, after.Fields) {
		return errors.New("delayed old report changed the newer running task hash")
	}
	if !before.Active || !after.Active {
		return errors.New("newer running attempt was not active before and after replay")
	}
	beforeLease, beforeErr := strconv.ParseInt(before.LeaseScore, 10, 64)
	afterLease, afterErr := strconv.ParseInt(after.LeaseScore, 10, 64)
	leaseMS := drillLeaseDuration.Milliseconds()
	if beforeErr != nil || afterErr != nil || after.RedisTimeMS < before.RedisTimeMS ||
		beforeLease <= before.RedisTimeMS || beforeLease-before.RedisTimeMS > leaseMS || afterLease <= after.RedisTimeMS {
		return errors.New("newer running attempt lacks a valid live lease before or after replay")
	}
	// Renew 只会把 score 更新为续租时的 Redis 时间加配置租期。
	renewedAt := afterLease - leaseMS
	if afterLease != beforeLease && (afterLease < beforeLease || renewedAt < before.RedisTimeMS || renewedAt > after.RedisTimeMS) {
		return errors.New("newer running attempt lease changed outside the expected Renew window")
	}
	if f.Token == "" || f.OriginalOwner == "" || f.Delayed.TaskID != f.Target || f.Delayed.Queue != f.TargetQueue || len(f.Delayed.Wire) == 0 {
		return errors.New("long outage is missing the captured old request for the target task")
	}
	f.Unchanged = true
	return nil
}

func (f *faultControl) verify(events []event) error {
	if f.Scenario == "baseline" {
		return nil
	}
	if f.Scenario == "failures" {
		if f.manifest != nil {
			return f.verifyPlannedRetries(events)
		}
		if len(f.FailurePaths) != 100 {
			return fmt.Errorf("observed %d planned-failure paths, expected 100", len(f.FailurePaths))
		}
		for id, states := range f.FailurePaths {
			retried, completed, returnedFailure := false, false, false
			for state := range states {
				retried = retried || strings.HasPrefix(state, "retry_wait/")
				completed = completed || strings.HasPrefix(state, "completed/")
			}
			for _, e := range events {
				returnedFailure = returnedFailure || e.Kind == "handler_return" && e.TaskID == id && e.Attempt <= 2 && e.Detail == "planned failure"
			}
			if !retried || !completed || !returnedFailure {
				return fmt.Errorf("planned failure %s lacks observed failure/retry/completion evidence", id)
			}
		}
		return nil
	}
	if f.Scenario == "short-network" || f.Scenario == "long-network" {
		duration := 5 * time.Second
		if f.Scenario == "long-network" {
			duration = 45 * time.Second
		}
		if f.Target == "" || f.Started.IsZero() || f.Ended.IsZero() || f.Ended.Sub(f.Started) < duration {
			return errors.New("network isolation or restoration was not observed")
		}
		blocked, networkError, resumed, healthy, timeout := false, false, false, false, false
		for _, e := range events {
			inFault := !e.At.Before(f.Started) && !e.At.After(f.Ended)
			blocked = blocked || inFault && e.Kind == "proxy_blocked" && e.Worker == f.TargetWorker
			networkError = networkError || inFault && e.Kind == "redis_network_error" && e.Worker == f.TargetWorker
			timeout = timeout || inFault && e.Kind == "redis_network_error" && e.Worker == f.TargetWorker && e.Timeout
			resumed = resumed || e.At.After(f.Ended) && e.Kind == "handler_start" && e.Worker == f.TargetWorker
			progress := f.TargetQueue == "" && e.Kind == "handler_return" || f.TargetQueue != "" && e.Kind == "handler_start"
			healthy = healthy || inFault && progress && e.Worker != f.TargetWorker
		}
		if !blocked || !networkError || !resumed || !healthy {
			return fmt.Errorf("network coverage incomplete: blocked=%v error=%v resumed=%v healthy=%v", blocked, networkError, resumed, healthy)
		}
		if f.Scenario == "short-network" {
			return nil
		}
		if !timeout || f.Delayed == nil || f.Delayed.Token != f.Token || f.Delayed.Reply != ":0\r\n" {
			return errors.New("long outage missing real timeout or actual old report rejection")
		}
		if f.TargetQueue != "" {
			return f.verifyRunningReplay(events)
		}
		if !f.Unchanged {
			return errors.New("long outage missing unchanged completed task after old report rejection")
		}
	}
	if f.Target == "" || f.Started.IsZero() || !f.Reclaimed {
		return errors.New("fault did not cover a real lease expiry and reclaim")
	}
	if f.TargetQueue != "" && f.Scenario == "worker-crash" {
		for _, e := range events {
			if e.Kind == "worker_exit" && e.Worker == f.TargetWorker && e.At.After(f.Started) {
				f.WorkerExit = &e
				break
			}
		}
		if f.WorkerExit == nil {
			return errors.New("target worker exit was not observed after forced termination")
		}
		for _, e := range events {
			if e.Kind == "handler_start" && e.TaskID == f.Target && e.Attempt > f.Attempt && e.Worker == 1 && e.At.After(f.WorkerExit.At) {
				f.Takeover = &e
				return nil
			}
		}
		return fmt.Errorf("worker 1 did not start a new attempt of %s after worker %d exited", f.Target, f.TargetWorker)
	}
	for _, e := range events {
		if e.Kind == "handler_start" && e.TaskID == f.Target && e.Attempt > f.Attempt && (f.Scenario != "worker-crash" || e.Worker != 0) {
			return nil
		}
	}
	return fmt.Errorf("task %s was not restarted by another worker", f.Target)
}
