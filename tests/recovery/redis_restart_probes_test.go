//go:build recovery

package recovery

import (
	"context"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	taskq "github.com/wang-kang-tuoinai/TaskHarbor"
)

const restartProbeBatchSize = 36
const restartProbeBatchLimit = 4
const restartProbeTimeLimit = 30 * time.Second
const restartProbeAuditLimit = 20 * time.Second

type restartProbeWorker struct {
	Worker int    `json:"worker"`
	PID    int    `json:"pid"`
	Status string `json:"status"`
	Start  *event `json:"first_eligible_handler_start,omitempty"`
}

type restartProbeReport struct {
	Started          time.Time            `json:"started_at"`
	Deadline         time.Time            `json:"deadline"`
	BatchSize        int                  `json:"batch_size"`
	MaxBatches       int                  `json:"max_batches"`
	MaxSeconds       int                  `json:"max_seconds"`
	Submitted        int                  `json:"confirmed_submissions"`
	CorrectCompleted map[string]int       `json:"correct_completions_per_queue"`
	Workers          []restartProbeWorker `json:"original_workers"`
}

func runRestartProbes(ctx context.Context, runID, directory string, queues []string, processes []workerProcess, baseline []expectedTask,
	rdb *redis.Client, client *taskq.Client, events *journal, report *restartProbeReport,
) (probes []expectedTask, err error) {
	end, _ := ctx.Deadline()
	deadline := time.Now().Add(restartProbeTimeLimit)
	if latest := end.Add(-restartProbeAuditLimit); latest.Before(deadline) {
		deadline = latest
	}
	probeCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	*report = restartProbeReport{Started: time.Now().UTC(), Deadline: deadline.UTC(),
		BatchSize: restartProbeBatchSize, MaxBatches: restartProbeBatchLimit,
		MaxSeconds: int(restartProbeTimeLimit.Seconds()), CorrectCompleted: make(map[string]int, len(queues))}
	events.record(event{At: report.Started, Kind: "restart_probe_phase_started", Worker: -1})
	attempted := 0
	defer func() {
		// 预算到期仍可证明队列恢复。其他网络错误或无效记录必须保留。
		var timeout net.Error
		expired := !time.Now().Before(deadline)
		if errors.Is(err, context.DeadlineExceeded) || expired && errors.As(err, &timeout) && timeout.Timeout() {
			err = nil
		}
		// 采集请求的时间和数量有上限。退出后只读导出最后一批证据。
		readCtx, cancel := context.WithTimeout(ctx, restartProbeAuditLimit)
		defer cancel()
		state, readErr := readSnapshot(readCtx, rdb, probes, queues...)
		public := observeRestartTasks(readCtx, client, probes)
		err = errors.Join(err, saveJSON(filepath.Join(directory, "probe-get-task.json"), public))
		err = errors.Join(err, readErr)
		if readErr == nil {
			err = errors.Join(err, saveJSON(filepath.Join(directory, "probe-final-state.json"), state),
				report.audit(probes[:attempted], baseline, queues, public, state, expired))
		}
		var routeErr error
		report.Workers, routeErr = restartProbeStarts(probes[:attempted], processes, events.all(), report.Started, deadline)
		err = errors.Join(err, routeErr)
	}()

	for range restartProbeBatchLimit {
		if err := probeCtx.Err(); err != nil {
			return probes, err
		}
		offset := len(probes)
		for i := range restartProbeBatchSize {
			number := offset + i + 1
			probes = append(probes, expectedTask{
				ID: fmt.Sprintf("%s-redis-restart-probe-%04d", runID, number), Queue: queues[i%len(queues)],
				Value: number, Result: fmt.Sprintf(`{"square":%d}`, number*number),
			})
		}
		if err := saveJSON(filepath.Join(directory, "probe-manifest.json"), probes); err != nil {
			return probes, err
		}
		for _, probe := range probes[offset:] {
			if err := probeCtx.Err(); err != nil {
				return probes, err
			}
			attempted++
			if err := submitNewRestartTask(probeCtx, client, probe); err != nil {
				return probes, err
			}
			report.Submitted++
			events.record(event{Kind: "probe_submit_confirmed", Worker: -1, TaskID: probe.ID, Detail: probe.Queue})
		}
		if err := waitRestartCompletion(probeCtx, rdb, probes[offset:], queues, events); err != nil {
			return probes, err
		}
		workers, err := restartProbeStarts(probes, processes, events.all(), report.Started, deadline)
		if err != nil {
			return probes, err
		}
		if !slices.ContainsFunc(workers, func(worker restartProbeWorker) bool { return worker.Start == nil }) {
			break
		}
	}
	return probes, nil
}

func (report *restartProbeReport) audit(probes, baseline []expectedTask, queues []string,
	public map[string]restartPublicRead, state snapshot, allowIncomplete bool,
) error {
	memberships := restartMemberships(state)
	for _, task := range baseline {
		delete(memberships, task.ID)
	}
	var problems []error
	for i, probe := range probes {
		fields := state.Tasks[probe.ID]
		got := public[probe.ID]
		row := restartStateRow{Present: len(fields) != 0, Status: fields["status"]}
		row.check(fields, memberships[probe.ID], got, probe, !allowIncomplete)
		delete(memberships, probe.ID)
		if !row.Present && i < report.Submitted {
			row.Problems = append(row.Problems, "confirmed probe missing")
		}
		if row.Status == "failed" || row.Status == "canceled" ||
			got.Task != nil && (got.Task.Status == "failed" || got.Task.Status == "canceled") {
			row.Problems = append(row.Problems, "probe failed or was canceled")
		}
		if row.Status == "completed" {
			attempts, err := strconv.Atoi(fields["attempts"])
			if err != nil || attempts < 1 || attempts > drillMaxRetry+1 {
				row.Problems = append(row.Problems, fmt.Sprintf("snapshot attempts=%q outside [1,%d]", fields["attempts"], drillMaxRetry+1))
			}
			if got.Task != nil && (got.Task.Status != "completed" || got.Task.Attempts != attempts) {
				row.Problems = append(row.Problems, "GetTask and completed snapshot disagree on status or attempts")
			}
		}
		if len(row.Problems) != 0 {
			problems = append(problems, fmt.Errorf("probe %s: %v", probe.ID, row.Problems))
		} else if row.Status == "completed" {
			report.CorrectCompleted[probe.Queue]++
		}
	}
	for id, locations := range memberships {
		for where := range locations {
			problems = append(problems, fmt.Errorf("probe audit: %s %s contains unrelated ID %q", where.queue, where.index, id))
		}
	}
	for _, queue := range queues {
		if report.CorrectCompleted[queue] == 0 {
			problems = append(problems, fmt.Errorf("queue %s did not correctly complete a numbered probe", queue))
		}
	}
	return errors.Join(problems...)
}

func restartProbeStarts(probes []expectedTask, processes []workerProcess, history []event,
	started, deadline time.Time,
) ([]restartProbeWorker, error) {
	queueOf := make(map[string]string, len(probes))
	for _, probe := range probes {
		queueOf[probe.ID] = probe.Queue
	}
	result := make([]restartProbeWorker, 0, len(processes))
	var problems []error
	for _, worker := range processes {
		proof := restartProbeWorker{Worker: worker.Number, PID: worker.PID, Status: "unproven"}
		allowed := worker.Queues
		if len(allowed) == 0 {
			allowed = []string{"default"}
		}
		for _, e := range history {
			queue := queueOf[e.TaskID]
			if e.Kind != "handler_start" || e.Worker != worker.Number || queue == "" ||
				e.At.Before(started) || e.At.After(deadline) {
				continue
			}
			if e.PID != worker.PID || !slices.Contains(allowed, queue) || e.Attempt < 1 {
				problems = append(problems, fmt.Errorf("invalid probe start for worker %d PID %d queue %s: %+v",
					worker.Number, worker.PID, queue, e))
				continue
			}
			if proof.Start == nil || e.At.Before(proof.Start.At) {
				proof.Start = &e
				proof.Status = "recovered"
			}
		}
		result = append(result, proof)
	}
	return result, errors.Join(problems...)
}
