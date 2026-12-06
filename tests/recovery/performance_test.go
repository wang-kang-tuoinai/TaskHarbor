//go:build recovery

package recovery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	taskq "github.com/wang-kang-tuoinai/TaskHarbor"
)

const performanceWarmup = 300
const performanceCalibration = 1000
const performanceRounds = 5
const performanceTarget = 4 * time.Second
const performanceMaxTasks = 16000
const performanceAuditConcurrency = 16
const performanceWorkerGrace = 15 * time.Second
const performanceWorkerDrain = 5 * time.Second

type performanceNetwork struct {
	name string
	id   string
}

type performanceRetainedResources struct {
	ContainerID string `json:"container_id"`
	NetworkID   string `json:"network_id"`
	Reason      string `json:"reason"`
}

type performanceRound struct {
	Name               string                        `json:"name"`
	Group              string                        `json:"group"`
	Tasks              int                           `json:"tasks"`
	CorrectCompletions int                           `json:"correct_completions"`
	HandlerBeforeAck   int                           `json:"handler_starts_before_submit_ack"`
	HandlerRoutes      map[int]map[string]int        `json:"measured_starts_by_worker_and_queue"`
	Metrics            *performanceMetrics           `json:"metrics,omitempty"`
	Problems           []string                      `json:"problems,omitempty"`
	RetainedResources  *performanceRetainedResources `json:"retained_resources,omitempty"`
}

func (r *performanceRound) addProblem(err error) {
	if err != nil {
		r.Problems = append(r.Problems, err.Error())
	}
}

type performanceSummary struct {
	Calibration   []performanceRound            `json:"calibration"`
	TasksPerRound int                           `json:"tasks_per_measured_round"`
	Rounds        []performanceRound            `json:"rounds"`
	InvalidRounds []string                      `json:"invalid_measured_rounds"`
	Medians       map[string]performanceMetrics `json:"medians_of_valid_rounds"`
}

func TestQueueTopologyPerformance(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", "..", ".scratch", "recovery"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		t.Fatal(err)
	}
	directory, err := os.MkdirTemp(root, "performance-"+time.Now().UTC().Format("20060102t150405")+"-")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("evidence directory %s", directory)
	networkName := "taskharbor-" + filepath.Base(directory)
	networkID, err := dockerCommand("network", "create", "--label", "taskharbor.recovery="+filepath.Base(directory), networkName)
	if err != nil {
		t.Fatal(err)
	}
	network := performanceNetwork{name: networkName, id: networkID}
	keepNetwork := false
	t.Cleanup(func() {
		if keepNetwork {
			t.Logf("retained diagnostic Docker network %s (%s)", network.name, network.id)
			return
		}
		if _, err := dockerCommand("network", "rm", network.id); err != nil {
			t.Error(err)
		}
	})
	groups := []string{"A", "B"}
	topologies := map[string]drillTopology{
		"A": {TaskQueues: []string{taskq.DefaultQueue}, WorkerQueues: make([][]string, 4)},
		"B": threeQueueTopology,
	}
	version, err := exec.Command("git", "rev-parse", "HEAD").Output()
	if err != nil {
		t.Fatal(err)
	}
	status, err := exec.Command("git", "status", "--porcelain").Output()
	if err != nil {
		t.Fatal(err)
	}
	docker, err := dockerCommand("version", "--format", "{{json .}}")
	if err != nil {
		t.Fatal(err)
	}
	if err := saveJSON(filepath.Join(directory, "environment.json"), map[string]any{
		"code_version": strings.TrimSpace(string(version)), "workspace_status": string(status),
		"go": runtime.Version(), "platform": runtime.GOOS + "/" + runtime.GOARCH, "logical_cpus": runtime.NumCPU(),
		"docker": json.RawMessage(docker), "redis_image": redisImage, "redis_arguments": restartRedisArgs,
		"topologies": topologies, "concurrency_per_worker": concurrencyPerWorker, "submit_concurrency": performanceSubmitters,
		"worker_pool_size": drillWorkerPoolSize, "submit_pool_size": performanceSubmitters, "observer_pool_size": 1, "audit_concurrency": performanceAuditConcurrency,
		"lease_ms": drillLeaseDuration.Milliseconds(), "renew_ms": drillRenewInterval.Milliseconds(), "reclaim_ms": drillReclaimInterval.Milliseconds(),
		"payload": json.RawMessage(performancePayload), "task_type": performanceTaskType,
		"warmup_tasks_per_round": performanceWarmup, "calibration_tasks_per_group": performanceCalibration,
		"measured_rounds_per_group": performanceRounds, "target_ms": performanceTarget.Milliseconds(), "max_tasks_per_round": performanceMaxTasks,
		"poll_interval_ms": performancePollInterval.Milliseconds(), "poll_batch_keys": performancePollBatch,
	}); err != nil {
		t.Fatal(err)
	}

	summary := performanceSummary{InvalidRounds: []string{}, Medians: make(map[string]performanceMetrics)}
	t.Cleanup(func() {
		if err := saveJSON(filepath.Join(directory, "summary.json"), summary); err != nil {
			t.Error(err)
		}
	})
	var fastest float64
	for _, group := range groups {
		row, ran := runPerformanceRound(t, directory, network, "calibration-"+group, group, performanceCalibration, topologies[group])
		if !ran {
			continue
		}
		summary.Calibration = append(summary.Calibration, row)
		keepNetwork = keepNetwork || row.RetainedResources != nil
		if row.Metrics != nil && len(row.Problems) == 0 {
			if fastest == 0 || row.Metrics.ElapsedMS < fastest {
				fastest = row.Metrics.ElapsedMS
			}
		}
	}
	for _, row := range summary.Calibration {
		if len(row.Problems) != 0 || row.Metrics == nil {
			t.Fatal("invalid calibration; see the per-round reports")
		}
	}
	if len(summary.Calibration) < len(groups) {
		return // 支持 -run 单独验证一组校准，不用单组结果确定正式任务量。
	}
	// 以较快的一组估算，向上取整到 1000，并在所有正式轮次中固定任务量。
	multiplier := int(math.Ceil(durationMS(performanceTarget) / fastest))
	summary.TasksPerRound = min(multiplier*performanceCalibration, performanceMaxTasks)
	t.Logf("measured tasks per round: %d", summary.TasksPerRound)
	valid := make(map[string][]*performanceMetrics)
	for round := 1; round <= performanceRounds; round++ {
		for _, group := range groups {
			name := fmt.Sprintf("round-%02d-%s", round, group)
			result, ran := runPerformanceRound(t, directory, network, name, group, summary.TasksPerRound, topologies[group])
			if !ran {
				continue
			}
			summary.Rounds = append(summary.Rounds, result)
			keepNetwork = keepNetwork || result.RetainedResources != nil
			if len(result.Problems) != 0 || result.Metrics == nil {
				summary.InvalidRounds = append(summary.InvalidRounds, name)
				continue
			}
			valid[group] = append(valid[group], result.Metrics)
		}
	}
	for _, group := range groups {
		if rows := valid[group]; len(rows) > 0 {
			summary.Medians[group] = medianPerformanceMetrics(rows)
		}
	}
}

func runPerformanceRound(t *testing.T, root string, network performanceNetwork, name, group string, count int, topology drillTopology) (performanceRound, bool) {
	report := performanceRound{Name: name, Group: group, Tasks: count}
	var ran bool
	t.Run(name, func(t *testing.T) {
		ran = true
		directory := filepath.Join(root, name)
		if err := os.Mkdir(directory, 0700); err != nil {
			report.addProblem(err)
			t.Fatal(err)
		}
		if err := exercisePerformanceRound(directory, network, count, topology, &report); err != nil {
			report.Problems = append([]string{err.Error()}, report.Problems...)
		}
		if kept := report.RetainedResources; kept != nil {
			t.Logf("retained diagnostic Redis %s on network %s: %s", kept.ContainerID, kept.NetworkID, kept.Reason)
		}
		if err := saveJSON(filepath.Join(directory, "report.json"), report); err != nil {
			report.addProblem(err)
		}
		if len(report.Problems) != 0 {
			first, _, _ := strings.Cut(report.Problems[0], "\n")
			t.Errorf("invalid round: %s (see %s)", first, directory)
		} else {
			t.Logf("correctly completed %d in %.1fms (%.1f tasks/s), Redis detection lag %.2fms",
				report.CorrectCompletions, report.Metrics.ElapsedMS, report.Metrics.CompletionPerSecond, report.Metrics.RedisDetectionLagMS)
		}
	})
	return report, ran
}

func performanceManifest(prefix string, count int, queues []string) []expectedTask {
	manifest := make([]expectedTask, count)
	for i := range manifest {
		manifest[i] = expectedTask{ID: fmt.Sprintf("%s-%05d", prefix, i), Queue: queues[i%len(queues)]}
	}
	return manifest
}

func exercisePerformanceRound(directory string, network performanceNetwork, count int, topology drillTopology, report *performanceRound) error {
	warmup := performanceManifest("warmup", performanceWarmup, topology.TaskQueues)
	manifest := performanceManifest("timed", count, topology.TaskQueues)
	if err := saveJSON(filepath.Join(directory, "manifest.json"), map[string][]expectedTask{"warmup": warmup, "timed": manifest}); err != nil {
		return err
	}
	instance, err := startDockerRedis(network.name, network.name+"-"+strings.ToLower(report.Name), restartRedisArgs)
	if instance != nil {
		defer func() {
			log, err := dockerCommand("logs", "--timestamps", instance.id)
			report.addProblem(err)
			report.addProblem(os.WriteFile(filepath.Join(directory, "redis.log"), []byte(log), 0600))
			if instance.client != nil {
				report.addProblem(instance.client.Close())
			}
			if report.RetainedResources == nil {
				_, err = dockerCommand("rm", "--force", "--volumes", instance.id)
				report.addProblem(err)
			}
		}()
	}
	if err != nil {
		return err
	}
	retainRedis := func(reason string) {
		report.RetainedResources = &performanceRetainedResources{ContainerID: instance.id, NetworkID: network.id, Reason: reason}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	config := make(map[string]string)
	for name, want := range map[string]string{"appendonly": "yes", "appendfsync": "everysec", "dir": "/data", "save": ""} {
		values, err := instance.client.ConfigGet(ctx, name).Result()
		if err != nil {
			return err
		}
		if got, ok := values[name]; !ok || got != want {
			return fmt.Errorf("Redis config %s=%q want=%q", name, got, want)
		}
		config[name] = values[name]
	}
	if err := saveJSON(filepath.Join(directory, "redis.json"), map[string]any{
		"container_id": instance.id, "address": instance.address, "network": network.name, "version": instance.version, "config": config,
	}); err != nil {
		return err
	}

	file, err := os.Create(filepath.Join(directory, "events.jsonl"))
	if err != nil {
		return err
	}
	events := &journal{file: file}
	var workers []*childWorker
	var processes []workerProcess
	var warmTrace, measuredTrace performanceTrace
	defer func() {
		drained := stopPerformanceWorkers(workers, report)
		if drained {
			report.addProblem(events.err)
		}
		report.addProblem(file.Close())
		report.addProblem(saveJSON(filepath.Join(directory, "processes.json"), processes))
		report.addProblem(saveJSON(filepath.Join(directory, "warmup-timing.json"), warmTrace))
		report.addProblem(saveJSON(filepath.Join(directory, "timing.json"), measuredTrace))
		// 未排空时可能还有 Worker 写日志或 Redis，不能把这些数据作为最终状态验收。
		if !drained {
			retainRedis("worker cleanup did not finish before the final audit")
			return
		}
		report.addProblem(verifyWorkerDiagnostics(directory, len(workers)))
		if len(measuredTrace.Submissions) == 0 {
			manifest = nil
		}
		if len(warmTrace.Submissions) == 0 {
			warmup = nil
		}
		if err := auditPerformanceRound(ctx, directory, instance.client, warmup, manifest, warmTrace, measuredTrace, processes, events.all(), report); err != nil {
			report.addProblem(err)
			retainRedis(err.Error())
		}
	}()
	for number, queues := range topology.WorkerQueues {
		config := workerConfig{Address: instance.address, Number: number, Queues: queues, StartBufferLimit: len(warmup) + len(manifest)}
		worker, err := launchWorker(ctx, config, directory, events)
		if err != nil {
			return err
		}
		workers = append(workers, worker)
		processes = append(processes, workerProcess{workerConfig: config, PID: worker.command.Process.Pid})
		select {
		case <-worker.ready:
		case <-worker.done:
			return fmt.Errorf("worker %d exited before becoming ready", number)
		case <-time.After(15 * time.Second):
			return fmt.Errorf("worker %d did not become ready", number)
		}
	}
	submitOptions := drillRedisOptions(instance.address)
	submitOptions.PoolSize, submitOptions.MinIdleConns = performanceSubmitters, performanceSubmitters
	submitter := redis.NewClient(submitOptions)
	defer func() { report.addProblem(submitter.Close()) }()
	client, err := taskq.NewClient(submitter)
	if err != nil {
		return err
	}
	observerOptions := drillRedisOptions(instance.address)
	observerOptions.PoolSize = 1
	observer := redis.NewClient(observerOptions)
	defer func() { report.addProblem(observer.Close()) }()
	warmTrace, err = runPerformanceBatch(ctx, client, observer, warmup)
	if err != nil {
		return fmt.Errorf("warmup: %w", err)
	}
	// 完成观察后核对所有已知队列。正式计时前只做这一次索引检查。
	warmState, err := readSnapshot(ctx, instance.client, nil, threeQueueTopology.TaskQueues...)
	if err != nil {
		return err
	}
	if err := verifyCleanQueues(nil, threeQueueTopology.TaskQueues, warmState); err != nil {
		return fmt.Errorf("warmup indexes: %w", err)
	}
	measuredTrace, err = runPerformanceBatch(ctx, client, observer, manifest)
	return err
}

func stopPerformanceWorkers(workers []*childWorker, report *performanceRound) bool {
	for i, worker := range workers {
		worker.stopping.Store(true)
		if err := worker.stdin.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
			report.addProblem(fmt.Errorf("worker %d close stdin: %w", i, err))
		}
	}
	// 所有 Worker 共享正常退出和强杀后排空的时限，避免逐个累加等待。
	grace, cancelGrace := context.WithTimeout(context.Background(), performanceWorkerGrace)
	defer cancelGrace()
	var forced []int
	for i, worker := range workers {
		if waitPerformanceWorker(grace, worker) {
			if worker.waitErr != nil {
				report.addProblem(fmt.Errorf("worker %d exit: %w", i, worker.waitErr))
			}
			continue
		}
		report.addProblem(fmt.Errorf("worker %d did not flush and exit in %s", i, performanceWorkerGrace))
		if err := worker.command.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
			report.addProblem(fmt.Errorf("worker %d kill: %w", i, err))
		}
		forced = append(forced, i)
	}
	drain, cancelDrain := context.WithTimeout(context.Background(), performanceWorkerDrain)
	defer cancelDrain()
	drained := true
	for _, i := range forced {
		if !waitPerformanceWorker(drain, workers[i]) {
			report.addProblem(fmt.Errorf("worker %d cleanup and log drain did not finish in %s", i, performanceWorkerDrain))
			drained = false
		}
	}
	return drained
}

func waitPerformanceWorker(ctx context.Context, worker *childWorker) bool {
	select {
	case <-worker.done:
		return true
	case <-ctx.Done():
		// 排空与到期同时发生时仍接受已结束的 Worker。
		select {
		case <-worker.done:
			return true
		default:
			return false
		}
	}
}

func auditPerformanceRound(ctx context.Context, directory string, rdb *redis.Client, warmup, manifest []expectedTask,
	warmTrace, measuredTrace performanceTrace, processes []workerProcess, history []event, report *performanceRound,
) error {
	allTasks := append(warmup, manifest...)
	// 正式批次即使超时，也另留时间导出最终快照。
	snapshotCtx, cancelSnapshot := context.WithTimeout(context.Background(), 5*time.Second)
	state, readErr := readSnapshot(snapshotCtx, rdb, allTasks, threeQueueTopology.TaskQueues...)
	cancelSnapshot()
	var exportErr error
	if readErr != nil {
		exportErr = fmt.Errorf("read final Redis snapshot: %w", readErr)
	} else {
		if err := saveJSON(filepath.Join(directory, "final-state.json"), state); err != nil {
			exportErr = fmt.Errorf("write final Redis snapshot: %w", err)
		}
		report.addProblem(verifyCleanQueues(allTasks, threeQueueTopology.TaskQueues, state))
	}
	observed, err := readPerformancePublicTasks(ctx, rdb, allTasks)
	report.addProblem(err)
	report.addProblem(saveJSON(filepath.Join(directory, "get-task.json"), observed))
	report.addProblem(verifyPublicTasks(warmup, observed))
	for _, task := range manifest {
		got, ok := observed[task.ID]
		if !ok {
			report.addProblem(fmt.Errorf("GetTask %s missing", task.ID))
			continue
		}
		if err := verifyTaskResult(task, got, false); err != nil {
			report.addProblem(err)
			continue
		}
		if readErr != nil {
			continue
		}
		if result, exists := state.Tasks[task.ID]["result"]; !exists || result != "" {
			report.addProblem(fmt.Errorf("completed task %s lacks a stored zero-length result", task.ID))
			continue
		}
		report.CorrectCompletions++
	}

	var warmStarts, measuredStarts []event
	for _, e := range history {
		switch e.Kind {
		case "fatal", "unexpected_worker_exit":
			report.addProblem(fmt.Errorf("worker %d %s: %s", e.Worker, e.Kind, e.Detail))
		case "handler_start":
			if strings.HasPrefix(e.TaskID, "warmup-") {
				warmStarts = append(warmStarts, e)
			} else {
				measuredStarts = append(measuredStarts, e)
			}
		}
	}
	if len(warmTrace.Polls) > 0 {
		_, err := verifyWorkerRoutes(warmup, processes, warmStarts)
		report.addProblem(err)
		_, _, err = performanceWaitSamples(warmup, warmTrace.Submissions, warmStarts)
		report.addProblem(err)
	}
	if len(measuredTrace.Polls) == 0 {
		return exportErr
	}
	report.HandlerRoutes, err = verifyWorkerRoutes(manifest, processes, measuredStarts)
	report.addProblem(err)
	for worker, routes := range report.HandlerRoutes {
		if len(routes) == 0 {
			report.addProblem(fmt.Errorf("worker %d started no measured tasks", worker))
		}
	}
	waitByQueue, beforeAck, err := performanceWaitSamples(manifest, measuredTrace.Submissions, measuredStarts)
	report.HandlerBeforeAck = beforeAck
	report.addProblem(err)
	if err == nil && exportErr == nil && report.CorrectCompletions == len(manifest) {
		report.Metrics, err = measurePerformance(measuredTrace, waitByQueue)
		report.addProblem(err)
	}
	return exportErr
}

func readPerformancePublicTasks(ctx context.Context, rdb *redis.Client, manifest []expectedTask) (map[string]taskObservation, error) {
	// 每个 ID 仍通过 GetTask 复核。计时结束后并行查询，让多次网络往返重叠。
	size := max(1, (len(manifest)+performanceAuditConcurrency-1)/performanceAuditConcurrency)
	chunks := slices.Collect(slices.Chunk(manifest, size))
	results := make([]map[string]taskObservation, len(chunks))
	problems := make([]error, len(chunks))
	var reads sync.WaitGroup
	for i, chunk := range chunks {
		reads.Go(func() {
			results[i], problems[i] = readPublicTasks(ctx, rdb, chunk)
		})
	}
	reads.Wait()
	observed := make(map[string]taskObservation, len(manifest))
	for _, result := range results {
		for id, task := range result {
			observed[id] = task
		}
	}
	return observed, errors.Join(problems...)
}
