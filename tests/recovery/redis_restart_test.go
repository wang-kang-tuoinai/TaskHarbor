//go:build recovery

package recovery

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	taskq "github.com/wang-kang-tuoinai/TaskHarbor"
)

const redisRestartScenario = "redis-restart"
const restartBaselineCount = 900
const restartFinalObservationLimit = 30 * time.Second

func TestMultiQueueRedisRestart(t *testing.T) {
	runDrill(t, []string{redisRestartScenario}, threeQueueTopology)
}

type restartOutage struct {
	InitialContainer    restartContainerState `json:"initial_container"`
	KilledContainer     restartContainerState `json:"killed_container"`
	RestartedContainer  restartContainerState `json:"restarted_container"`
	InitialRedis        restartRedisInfo      `json:"initial_redis"`
	RestartedRedis      restartRedisInfo      `json:"restarted_redis"`
	InFlightSubmit      restartWindowHit      `json:"in_flight_submit"`
	LongHandler         event                 `json:"long_handler_at_kill"`
	OldPingOKAt         time.Time             `json:"old_connection_ping_ok_at"`
	OldPingError        string                `json:"old_connection_error"`
	FreshPingError      string                `json:"fresh_connection_error"`
	KillRequestedAt     time.Time             `json:"kill_requested_at"`
	KillConfirmedAt     time.Time             `json:"kill_confirmed_at"`
	StartRequestedAt    time.Time             `json:"start_requested_at"`
	RecoveredAt         time.Time             `json:"first_recovered_ping_at"`
	StoppedMillis       int64                 `json:"kill_confirmed_to_start_requested_ms"`
	OutageMillis        int64                 `json:"kill_confirmed_to_first_recovered_ping_ms"`
	DockerStoppedMillis *int64                `json:"container_finished_to_start_requested_ms,omitempty"`
}

type redisRestartReport struct {
	Scenario      string                                  `json:"scenario"`
	BaselineCount int                                     `json:"baseline_count"`
	WindowCount   int                                     `json:"window_count"`
	Started       time.Time                               `json:"started_at"`
	Finished      time.Time                               `json:"finished_at"`
	AOF           restartAOFBarrier                       `json:"aof_barrier"`
	MarkerFound   bool                                    `json:"aof_marker_recovered"`
	Outage        restartOutage                           `json:"outage"`
	FirstCounts   map[restartSubmission]restartClassCount `json:"first_observation_counts"`
	FinalCounts   map[restartSubmission]restartClassCount `json:"final_observation_counts"`
	Attempts      map[restartSubmission]map[int]int       `json:"attempts_by_submission_class"`
	HandlerStarts map[int]map[string]int                  `json:"handler_starts_by_worker_and_queue"`
	Probes        restartProbeReport                      `json:"probes"`
	Fatal         []event                                 `json:"fatal_events"`
	Problems      []string                                `json:"problems"`
	Passed        bool                                    `json:"passed"`
}

func (report *redisRestartReport) addProblem(err error) {
	if err != nil {
		report.Problems = append(report.Problems, err.Error())
	}
}

func (report *redisRestartReport) checkWorkerJournal(manifest []expectedTask, processes []workerProcess, history []event) {
	for _, e := range history {
		if e.Kind == "fatal" || e.Kind == "unexpected_worker_exit" {
			report.Fatal = append(report.Fatal, e)
		}
	}
	if len(report.Fatal) > 0 {
		report.addProblem(errors.New("unexpected worker fatal error or process exit"))
	}
	if !report.Outage.KillConfirmedAt.IsZero() &&
		!restartHandlerStillRunning(history, report.Outage.LongHandler, report.Outage.KillConfirmedAt) {
		report.addProblem(fmt.Errorf("long task %s was not observed in flight through SIGKILL", report.Outage.LongHandler.TaskID))
	}
	if !report.Outage.RecoveredAt.IsZero() {
		routes, err := verifyWorkerRoutes(manifest, processes, history)
		report.HandlerStarts = routes
		report.addProblem(err)
	}
}

func runRedisRestart(t *testing.T, network, runID, root string, topology drillTopology) {
	t.Helper()
	directory := filepath.Join(root, redisRestartScenario)
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	manifest := buildManifest(runID, redisRestartScenario, topology.TaskQueues)
	if err := saveJSON(filepath.Join(directory, "manifest.json"), manifest); err != nil {
		t.Fatal(err)
	}
	file, err := os.Create(filepath.Join(directory, "events.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	events := &journal{file: file}
	report := redisRestartReport{Scenario: redisRestartScenario, BaselineCount: restartBaselineCount,
		WindowCount: len(manifest) - restartBaselineCount, Started: time.Now().UTC()}
	var workers []*childWorker
	var processes []workerProcess
	var probes []expectedTask
	// Redis 容器和卷稍后注册清理，按逆序执行后才能确定报告结论。
	t.Cleanup(func() {
		report.addProblem(verifyWorkerDiagnostics(directory, len(workers)))
		report.addProblem(saveJSON(filepath.Join(directory, "processes.json"), processes))
		report.checkWorkerJournal(append(manifest, probes...), processes, events.all())
		events.mu.Lock()
		report.addProblem(events.err)
		report.addProblem(file.Close())
		events.mu.Unlock()
		report.Finished = time.Now().UTC()
		report.Passed = !t.Failed() && len(report.Problems) == 0
		if err := saveJSON(filepath.Join(directory, "report.json"), report); err != nil {
			t.Error(err)
		}
		if !report.Passed {
			t.Errorf("Redis restart drill failed, see %s/report.json", directory)
		} else {
			t.Logf("Redis restart outage=%dms first=%v probes=%d, see %s/report.json",
				report.Outage.OutageMillis, report.FirstCounts, report.Probes.Submitted, directory)
		}
	})
	instance := prepareRestartRedis(t, network, "taskharbor-"+runID+"-"+redisRestartScenario, directory, report.addProblem)
	processContext, stopProcesses := context.WithCancel(context.Background())
	defer stopProcesses()
	defer func() {
		for _, worker := range workers {
			select {
			case <-worker.done:
			default:
				report.addProblem(worker.kill(false))
			}
		}
		for _, worker := range workers {
			select {
			case <-worker.done:
			case <-time.After(5 * time.Second):
				report.addProblem(errors.New("worker cleanup did not finish"))
			}
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), scenarioDeadline)
	defer cancel()
	if _, err := waitRestartRedis(ctx, instance.address); err != nil {
		report.addProblem(err)
		return
	}
	if err := saveJSON(filepath.Join(directory, "redis.json"), map[string]any{
		"container_id": instance.id, "address": instance.address, "network": instance.network,
		"volume": instance.volume, "image": redisImage, "arguments": restartRedisArgs,
		"signal": "SIGKILL", "restart_delay_ms": restartDownDelay.Milliseconds(),
		"unknown_reply": "test transport withholds the read after writing a complete Submit request, then closes the connection after SIGKILL",
	}); err != nil {
		report.addProblem(err)
		return
	}
	for number, queues := range topology.WorkerQueues {
		config := workerConfig{Address: instance.address, Number: number, Queues: queues}
		child, err := launchWorker(processContext, config, directory, events)
		if err != nil {
			report.addProblem(err)
			return
		}
		workers = append(workers, child)
		processes = append(processes, workerProcess{workerConfig: config, PID: child.command.Process.Pid})
		select {
		case <-child.ready:
		case <-child.done:
			report.addProblem(fmt.Errorf("worker %d exited before ready", number))
			return
		case <-time.After(15 * time.Second):
			report.addProblem(fmt.Errorf("worker %d did not become ready", number))
			return
		}
	}
	var exerciseErr error
	probes, exerciseErr = exerciseRedisRestart(ctx, runID, directory, topology, instance, manifest, processes, events, &report)
	report.addProblem(exerciseErr)
}

func exerciseRedisRestart(ctx context.Context, runID, directory string, topology drillTopology, instance *restartContainer,
	manifest []expectedTask, processes []workerProcess, events *journal, report *redisRestartReport,
) ([]expectedTask, error) {
	rdb := redis.NewClient(drillRedisOptions(instance.address))
	defer rdb.Close()
	client, err := taskq.NewClient(rdb)
	if err != nil {
		return nil, err
	}
	report.Outage.InitialContainer, err = instance.inspect()
	if err != nil {
		return nil, err
	}
	report.Outage.InitialRedis, err = readRestartRedisInfo(ctx, rdb)
	if err != nil {
		return nil, err
	}
	for name, want := range map[string]string{"appendonly": "yes", "appendfsync": "everysec", "dir": "/data", "save": ""} {
		values, err := rdb.ConfigGet(ctx, name).Result()
		if err != nil {
			return nil, err
		}
		if got, ok := values[name]; !ok || got != want {
			return nil, fmt.Errorf("Redis config %s=%q, want %q", name, got, want)
		}
	}
	for _, task := range manifest[:restartBaselineCount] {
		if err := submitNewRestartTask(ctx, client, task); err != nil {
			return nil, fmt.Errorf("baseline: %w", err)
		}
		events.record(event{Kind: "baseline_submit_confirmed", Worker: -1, TaskID: task.ID})
	}
	report.AOF, err = syncRestartBaseline(ctx, instance.address, runID, restartBaselineCount)
	if err != nil {
		return nil, err
	}
	events.record(event{At: report.AOF.SyncConfirmedAt, Kind: "baseline_aof_synced", Worker: -1, Detail: "WAITAOF returned [1 0]"})

	old, err := dialRestartRedis(ctx, instance.address)
	if err != nil {
		return nil, err
	}
	defer old.Close()
	if err := rawRedisPing(old); err != nil {
		return nil, fmt.Errorf("pre-kill connection: %w", err)
	}
	report.Outage.OldPingOKAt = time.Now().UTC()
	windowCtx, cancelWindow := context.WithTimeout(ctx, 25*time.Second)
	classes, err := submitRestartWindow(windowCtx, instance.address, manifest[restartBaselineCount:], events,
		func(request restartWindowHit) error {
			report.Outage.InFlightSubmit = request
			long, err := waitRestartLongHandler(windowCtx, client, manifest[:restartBaselineCount], processes, events)
			if err != nil {
				return err
			}
			report.Outage.LongHandler = long
			requested := time.Now()
			report.Outage.KillRequestedAt = requested.UTC()
			events.record(event{At: requested.UTC(), Kind: "redis_sigkill_requested", Worker: long.Worker, PID: long.PID, TaskID: long.TaskID})
			if _, err := dockerCommandContext(windowCtx, "kill", "--signal=KILL", instance.id); err != nil {
				return err
			}
			finished := time.Now()
			report.Outage.KillConfirmedAt = finished
			events.record(event{At: finished.UTC(), Kind: "redis_sigkill_confirmed", Worker: -1, TaskID: request.TaskID})
			return nil
		})
	cancelWindow()
	if saveErr := saveJSON(filepath.Join(directory, "window-submissions.json"), classes); saveErr != nil {
		report.addProblem(saveErr)
	}
	if report.Outage.KillConfirmedAt.IsZero() {
		return nil, errors.Join(err, errors.New("Redis SIGKILL was not confirmed"))
	}
	report.addProblem(err)
	if err := recoverKilledRedis(ctx, instance, old, events, report); err != nil {
		return nil, err
	}

	// 另建只读客户端连接池，避免首次核对复用故障前的失效连接。
	recovered := redis.NewClient(drillRedisOptions(instance.address))
	defer recovered.Close()
	reader, err := taskq.NewClient(recovered)
	if err != nil {
		return nil, err
	}
	report.Outage.RestartedRedis, err = readRestartRedisInfo(ctx, recovered)
	if err != nil {
		return nil, err
	}
	if report.Outage.InitialRedis.RunID == report.Outage.RestartedRedis.RunID ||
		report.Outage.InitialRedis.Version != report.Outage.RestartedRedis.Version {
		report.addProblem(errors.New("Redis identity did not show a new process of the same version"))
	}
	marker, markerErr := recovered.Get(ctx, report.AOF.Marker).Result()
	report.MarkerFound = markerErr == nil && marker == runID
	if !report.MarkerFound {
		report.addProblem(fmt.Errorf("WAITAOF marker did not survive restart: value=%q error=%v", marker, markerErr))
	}

	first, _, err := saveRestartObservation(ctx, directory, "first", recovered, reader, manifest, topology.TaskQueues, classes)
	if err != nil {
		return nil, err
	}
	report.FirstCounts = first.Counts
	report.Problems = append(report.Problems, first.Problems...)
	events.record(event{Kind: "first_recovery_observation_saved", Worker: -1})
	var present []expectedTask
	for i, row := range first.Rows {
		if row.Present {
			present = append(present, manifest[i])
		}
	}
	// 首次证据已保存，整个演练仍不会补交这 1000 个 ID。
	// 留出终态导出和探针预算，避免积压任务阻止独立测量队列恢复。
	deadline, _ := ctx.Deadline()
	convergeCtx, cancel := context.WithDeadline(ctx, deadline.Add(-restartFinalObservationLimit-restartProbeTimeLimit-restartProbeAuditLimit))
	convergeErr := waitRestartCompletion(convergeCtx, recovered, present, topology.TaskQueues, events)
	cancel()
	finalCtx, cancel := context.WithTimeout(ctx, restartFinalObservationLimit)
	final, state, finalErr := saveRestartObservation(finalCtx, directory, "final", recovered, reader, manifest, topology.TaskQueues, classes)
	cancel()
	if finalErr == nil {
		report.FinalCounts = final.Counts
		report.Problems = append(report.Problems, final.Problems...)
		report.Attempts = make(map[restartSubmission]map[int]int)
		for i, row := range final.Rows {
			if first.Rows[i].Present != row.Present {
				report.addProblem(fmt.Errorf("%s changed existence after the first observation", row.ID))
			}
			if attempts, err := strconv.Atoi(state.Tasks[row.ID]["attempts"]); err == nil {
				if report.Attempts[row.Submission] == nil {
					report.Attempts[row.Submission] = make(map[int]int)
				}
				report.Attempts[row.Submission][attempts]++
			}
		}
	}
	var unfinishedBaseline []expectedTask
	if convergeErr != nil || finalErr != nil {
		unfinishedBaseline = manifest
	}
	probes, probeErr := runRestartProbes(ctx, runID, directory, topology.TaskQueues, processes, unfinishedBaseline, recovered, reader, events, &report.Probes)
	return probes, errors.Join(convergeErr, finalErr, probeErr)
}

func submitNewRestartTask(ctx context.Context, client *taskq.Client, task expectedTask) error {
	result, err := submitDrillTask(ctx, client, task)
	if err != nil {
		return fmt.Errorf("%s: %w", task.ID, err)
	}
	if result.TaskID != task.ID || !result.Created {
		return fmt.Errorf("%s: expected a new task, got %+v", task.ID, result)
	}
	return nil
}

func waitRestartLongHandler(ctx context.Context, client *taskq.Client, baseline []expectedTask,
	processes []workerProcess, events *journal,
) (event, error) {
	longIDs := make(map[string]bool)
	for _, task := range baseline {
		if task.Long {
			longIDs[task.ID] = true
		}
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		history := events.all()
		now := time.Now()
		for i := len(history) - 1; i >= 0; i-- {
			e := history[i]
			// 为实际 docker kill 留出余量，待 Worker 日志排空后再核对结束事件。
			if e.Kind != "handler_start" || !e.Long || !longIDs[e.TaskID] || now.Sub(e.At) > 10*time.Second ||
				e.Worker < 0 || e.Worker >= len(processes) || e.PID != processes[e.Worker].PID ||
				!restartHandlerStillRunning(history[i:], e, now) {
				continue
			}
			info, err := client.GetTask(ctx, e.TaskID)
			if err != nil {
				return event{}, err
			}
			if info.Status == "running" && info.Attempts == e.Attempt {
				return e, nil
			}
		}
		select {
		case <-ctx.Done():
			return event{}, fmt.Errorf("no running baseline long task at in-flight Submit: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

func restartHandlerStillRunning(history []event, start event, now time.Time) bool {
	if now.Before(start.At) || now.Sub(start.At) >= drillLongHandlerDuration {
		return false
	}
	for _, e := range history {
		if e.PID == start.PID && !e.At.Before(start.At) && !e.At.After(now) &&
			e.TaskID == start.TaskID && e.Attempt == start.Attempt &&
			(e.Kind == "handler_return" || e.Kind == "handler_canceled") {
			return false
		}
	}
	return true
}

func recoverKilledRedis(ctx context.Context, instance *restartContainer, old net.Conn,
	events *journal, report *redisRestartReport,
) error {
	outage := &report.Outage
	if err := rawRedisPing(old); err != nil {
		outage.OldPingError = err.Error()
		events.record(event{Kind: "redis_old_connection_failed", Worker: -1, Detail: err.Error()})
	} else {
		report.addProblem(errors.New("pre-kill socket still received PONG after SIGKILL"))
	}
	if err := pingRestartRedis(ctx, instance.address); err != nil {
		outage.FreshPingError = err.Error()
		events.record(event{Kind: "redis_fresh_connection_failed", Worker: -1, Detail: err.Error()})
	} else {
		report.addProblem(errors.New("independent probe received PONG during outage"))
	}
	var err error
	outage.KilledContainer, err = instance.inspect()
	report.addProblem(err)
	if err == nil {
		state := outage.KilledContainer.State
		if state.Running || state.ExitCode != 137 || state.FinishedAt.IsZero() {
			report.addProblem(fmt.Errorf("container after SIGKILL: %+v", state))
		}
	}
	delay := time.NewTimer(time.Until(outage.KillConfirmedAt.Add(restartDownDelay)))
	defer delay.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-delay.C:
	}
	requested := time.Now()
	outage.StartRequestedAt, outage.StoppedMillis = requested.UTC(), requested.Sub(outage.KillConfirmedAt).Milliseconds()
	if err == nil && !outage.KilledContainer.State.FinishedAt.IsZero() {
		stopped := requested.Sub(outage.KilledContainer.State.FinishedAt).Milliseconds()
		outage.DockerStoppedMillis = &stopped
	}
	events.record(event{At: requested.UTC(), Kind: "redis_same_container_restart_requested", Worker: -1})
	if _, err := dockerCommand("start", instance.id); err != nil {
		return err
	}
	available, err := waitRestartRedis(ctx, instance.address)
	if err != nil {
		return err
	}
	outage.RecoveredAt, outage.OutageMillis = available.UTC(), available.Sub(outage.KillConfirmedAt).Milliseconds()
	events.record(event{At: available.UTC(), Kind: "redis_recovered_ping", Worker: -1})
	outage.RestartedContainer, err = instance.inspect()
	if err == nil && (!outage.RestartedContainer.State.Running ||
		!outage.RestartedContainer.State.StartedAt.After(outage.InitialContainer.State.StartedAt)) {
		err = fmt.Errorf("container did not show a new running instance after restart: %+v", outage.RestartedContainer.State)
	}
	return err
}

func saveRestartObservation(ctx context.Context, directory, phase string, rdb *redis.Client, client *taskq.Client,
	manifest []expectedTask, queues []string, classes map[string]restartSubmission,
) (restartStateReport, snapshot, error) {
	state, err := readSnapshot(ctx, rdb, manifest, queues...)
	if err != nil {
		return restartStateReport{}, state, fmt.Errorf("%s read-only snapshot: %w", phase, err)
	}
	if err := saveJSON(filepath.Join(directory, phase+"-state.json"), state); err != nil {
		return restartStateReport{}, state, err
	}
	public := observeRestartTasks(ctx, client, manifest)
	if err := saveJSON(filepath.Join(directory, phase+"-get-task.json"), public); err != nil {
		return restartStateReport{}, state, err
	}
	result := analyzeRestartState(manifest, restartBaselineCount, classes, state, public, phase == "final")
	return result, state, saveJSON(filepath.Join(directory, phase+"-classification.json"), result)
}

func waitRestartCompletion(ctx context.Context, rdb *redis.Client, tasks []expectedTask, queues []string, events *journal) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		for _, e := range events.all() {
			if e.Kind == "fatal" || e.Kind == "unexpected_worker_exit" {
				return fmt.Errorf("worker %d: %s", e.Worker, e.Detail)
			}
		}
		state, err := readSnapshot(ctx, rdb, tasks, queues...)
		if err != nil {
			return err
		}
		completed := 0
		for _, task := range tasks {
			switch status := state.Tasks[task.ID]["status"]; status {
			case "completed":
				completed++
			case "failed", "canceled", "":
				return fmt.Errorf("%s unusable while waiting for completion: status=%q", task.ID, status)
			}
		}
		if completed == len(tasks) {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for completion (%d/%d): %w", completed, len(tasks), ctx.Err())
		case <-ticker.C:
		}
	}
}
