//go:build recovery

package recovery

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"time"

	"github.com/redis/go-redis/v9"
	taskq "github.com/wang-kang-tuoinai/TaskHarbor"
)

const restartProbeBatchSize = 36
const restartProbeBatchLimit = 4
const restartProbeTimeLimit = 30 * time.Second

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

func runRestartProbes(ctx context.Context, runID, directory string, queues []string, processes []workerProcess,
	rdb *redis.Client, client *taskq.Client, events *journal, report *restartProbeReport,
) (probes []expectedTask, err error) {
	probeCtx, cancel := context.WithTimeout(ctx, restartProbeTimeLimit)
	defer cancel()
	deadline, _ := probeCtx.Deadline()
	*report = restartProbeReport{Started: time.Now().UTC(), Deadline: deadline.UTC(),
		BatchSize: restartProbeBatchSize, MaxBatches: restartProbeBatchLimit,
		MaxSeconds: int(restartProbeTimeLimit.Seconds()), CorrectCompleted: make(map[string]int, len(queues))}
	events.record(event{At: report.Started, Kind: "restart_probe_phase_started", Worker: -1})
	defer func() {
		var routeErr error
		report.Workers, routeErr = restartProbeStarts(probes, processes, events.all(), report.Started, deadline)
		err = errors.Join(err, routeErr)
		// 采集请求的时间和数量有上限。退出后只读导出最后一批证据。
		readCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		public := observeRestartTasks(readCtx, client, probes)
		err = errors.Join(err, saveJSON(filepath.Join(directory, "probe-get-task.json"), public))
		for _, probe := range probes[:report.Submitted] {
			got := public[probe.ID]
			if got.Task == nil {
				err = errors.Join(err, fmt.Errorf("probe %s GetTask did not return a task: %+v", probe.ID, got))
				continue
			}
			if check := verifyPublicTasks([]expectedTask{probe}, map[string]taskObservation{probe.ID: *got.Task}); check != nil {
				err = errors.Join(err, check)
				continue
			}
			report.CorrectCompleted[probe.Queue]++
		}
		for _, queue := range queues {
			if report.CorrectCompleted[queue] == 0 {
				err = errors.Join(err, fmt.Errorf("queue %s did not correctly complete a numbered probe", queue))
			}
		}
		state, readErr := readSnapshot(readCtx, rdb, probes, queues...)
		err = errors.Join(err, readErr)
		if readErr == nil {
			err = errors.Join(err, saveJSON(filepath.Join(directory, "probe-final-state.json"), state),
				verifyCleanQueues(probes, queues, state))
		}
	}()

	for range restartProbeBatchLimit {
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
