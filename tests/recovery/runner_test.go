//go:build recovery

package recovery

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	taskq "github.com/wang-kang-tuoinai/TaskHarbor"
)

const tasksPerScenario = 1000
const scenarioDeadline = 10 * time.Minute

type drillTopology struct {
	TaskQueues   []string   `json:"task_queues"`
	WorkerQueues [][]string `json:"worker_queues"`
}

type journal struct {
	mu     sync.Mutex
	file   *os.File
	events []event
	err    error
}

func (j *journal) record(e event) {
	if e.At.IsZero() {
		e.At = time.Now().UTC()
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	j.events = append(j.events, e)
	if err := json.NewEncoder(j.file).Encode(e); err != nil && j.err == nil {
		j.err = err
	}
}

func (j *journal) all() []event {
	j.mu.Lock()
	defer j.mu.Unlock()
	return append([]event(nil), j.events...)
}

type childWorker struct {
	command  *exec.Cmd
	done     chan struct{}
	ready    chan struct{}
	stopping atomic.Bool
	stdin    io.WriteCloser
	waitErr  error
}

func launchWorker(ctx context.Context, config workerConfig, directory string, events *journal) (*childWorker, error) {
	binary, err := os.Executable()
	if err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(config)
	if err != nil {
		return nil, err
	}
	stdout, err := os.Create(filepath.Join(directory, fmt.Sprintf("worker-%d.jsonl", config.Number)))
	if err != nil {
		return nil, err
	}
	stderr, err := os.Create(filepath.Join(directory, fmt.Sprintf("worker-%d.stderr.jsonl", config.Number)))
	if err != nil {
		stdout.Close()
		return nil, err
	}
	command := exec.CommandContext(ctx, binary, "-test.run=^TestRecoveryWorker$", "-test.timeout=12m")
	command.Env = append(os.Environ(), workerEnvironment+"="+string(encoded))
	command.Stderr = stderr
	child := &childWorker{command: command, done: make(chan struct{}), ready: make(chan struct{})}
	if config.StartBufferLimit > 0 {
		child.stdin, err = command.StdinPipe()
		if err != nil {
			stdout.Close()
			stderr.Close()
			return nil, err
		}
	}
	pipe, err := command.StdoutPipe()
	if err != nil {
		if child.stdin != nil {
			child.stdin.Close()
		}
		stdout.Close()
		stderr.Close()
		return nil, err
	}
	if err := command.Start(); err != nil {
		if child.stdin != nil {
			child.stdin.Close()
		}
		stdout.Close()
		stderr.Close()
		return nil, err
	}
	events.record(event{Kind: "worker_launched", Worker: config.Number, PID: command.Process.Pid})
	go func() {
		defer close(child.done)
		defer stdout.Close()
		defer stderr.Close()
		scanner := bufio.NewScanner(io.TeeReader(pipe, stdout))
		scanner.Buffer(make([]byte, 4096), 1<<20)
		for scanner.Scan() {
			if config.StartBufferLimit > 0 && child.stopping.Load() && scanner.Text() == "PASS" {
				continue
			}
			var e event
			if err := json.Unmarshal(scanner.Bytes(), &e); err != nil {
				events.record(event{Kind: "fatal", Worker: config.Number, Detail: "invalid worker event: " + scanner.Text()})
				continue
			}
			events.record(e)
			if e.Kind == "worker_ready" {
				close(child.ready)
			}
		}
		if err := scanner.Err(); err != nil {
			events.record(event{Kind: "fatal", Worker: config.Number, Detail: "worker log read: " + err.Error()})
		}
		err := command.Wait()
		child.waitErr = err
		kind := "worker_exit"
		if !child.stopping.Load() {
			kind = "unexpected_worker_exit"
		}
		events.record(event{Kind: kind, Worker: config.Number, PID: command.Process.Pid, Detail: fmt.Sprint(err)})
	}()
	return child, nil
}

func (w *childWorker) kill(allowExited bool) error {
	if !w.stopping.CompareAndSwap(false, true) {
		return nil
	}
	err := w.command.Process.Kill()
	if allowExited && errors.Is(err, os.ErrProcessDone) {
		return nil
	}
	return err
}

func saveJSON(path string, value any) error {
	encoded, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(encoded, '\n'), 0600)
}

type drillReport struct {
	Scenario        string                 `json:"scenario"`
	Started         time.Time              `json:"started"`
	Finished        time.Time              `json:"finished"`
	Confirmed       int                    `json:"submit_confirmed"`
	Completed       int                    `json:"completed"`
	Attempts        map[int]int            `json:"attempts_distribution"`
	MaximumAttempts int                    `json:"maximum_attempts"`
	HandlerStarts   int                    `json:"observed_handler_starts"`
	HandlerRoutes   map[int]map[string]int `json:"observed_handler_starts_by_worker_and_queue,omitempty"`
	Fatal           []event                `json:"unexpected_fatal_errors"`
	Problems        []string               `json:"problems"`
	Passed          bool                   `json:"passed"`
	Evidence        map[string]any         `json:"fault_evidence"`
	LogLimit        string                 `json:"log_limit"`
}

func runDrill(t *testing.T, scenarios []string, topology drillTopology) {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", "..", ".scratch", "recovery"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		t.Fatal(err)
	}
	prefix := time.Now().UTC().Format("20060102t150405") + "-" + strconv.Itoa(os.Getpid()) + "-"
	directory, err := os.MkdirTemp(root, prefix)
	if err != nil {
		t.Fatal(err)
	}
	runID := filepath.Base(directory)
	network := "taskharbor-drill-" + runID
	if _, err := dockerCommand("network", "create", "--label", "taskharbor.recovery="+runID, network); err != nil {
		t.Fatal(err)
	}
	retained := false
	defer func() {
		if retained {
			t.Logf("retained diagnostic Docker network %s", network)
			return
		}
		if _, err := dockerCommand("network", "rm", network); err != nil {
			t.Error(err)
		}
	}()
	code, err := exec.Command("git", "rev-parse", "HEAD").Output()
	if err != nil {
		t.Fatal(err)
	}
	status, err := exec.Command("git", "status", "--porcelain").Output()
	if err != nil {
		t.Fatal(err)
	}
	files, err := filepath.Glob("*_test.go")
	if err != nil {
		t.Fatal(err)
	}
	checksums := make(map[string]string, len(files))
	for _, name := range files {
		content, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		digest := sha256.Sum256(content)
		checksums[name] = hex.EncodeToString(digest[:])
	}
	dockerVersion, err := dockerCommand("version", "--format", "{{json .}}")
	if err != nil {
		t.Fatal(err)
	}
	metadata := map[string]any{"run_id": runID, "code_version": strings.TrimSpace(string(code)), "go": runtime.Version(),
		"workspace_status": string(status), "test_file_sha256": checksums, "docker": json.RawMessage(dockerVersion),
		"platform": runtime.GOOS + "/" + runtime.GOARCH, "redis_image": redisImage,
		"tasks_per_scenario": tasksPerScenario, "workers": len(topology.WorkerQueues),
		"concurrency_per_worker": concurrencyPerWorker, "topology": topology,
		"lease_seconds": drillLeaseDuration.Seconds(), "renew_seconds": 6, "reclaim_seconds": 10,
		"execution_timeout_seconds": 60, "retry_delay_seconds": drillRetryDelay.Seconds(), "max_retry": drillMaxRetry,
		"deadline_seconds": scenarioDeadline.Seconds(), "dial_timeout_seconds": 1, "read_timeout_seconds": 2,
		"write_timeout_seconds": 2, "pool_timeout_seconds": 2, "pool_size": 32,
		"max_retries": -1, "context_timeout_enabled": true}
	if len(scenarios) == 1 && scenarios[0] == redisRestartScenario {
		metadata["submit_window"] = "single public Submit client with a RESP2 socket write observer"
	} else if len(scenarios) != 1 || scenarios[0] != multiQueueBaseline {
		metadata["proxy"] = "test-only RESP2 TCP proxy"
	}
	if err := saveJSON(filepath.Join(directory, "environment.json"), metadata); err != nil {
		t.Fatal(err)
	}
	t.Logf("evidence directory %s", directory)
	for _, scenario := range scenarios {
		if !t.Run(scenario, func(t *testing.T) {
			if scenario == redisRestartScenario {
				runRedisRestart(t, network, runID, directory, topology)
				return
			}
			retained = runScenario(t, network, runID, directory, scenario, topology) || retained
		}) && len(topology.TaskQueues) == 1 {
			return // 失败证据独立保留，基线失败时不继续故障演练。
		}
	}
}

func runScenario(t *testing.T, network, runID, parentDirectory, scenario string, topology drillTopology) (keepContainer bool) {
	t.Helper()
	directory := filepath.Join(parentDirectory, scenario)
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	instance, err := startDockerRedis(network, "taskharbor-"+runID+"-"+scenario, redisServerArgs)
	if instance != nil {
		defer func() {
			logs, logErr := dockerCommand("logs", instance.id)
			if logErr != nil {
				t.Error(logErr)
			}
			if err := os.WriteFile(filepath.Join(directory, "redis.log"), []byte(logs), 0600); err != nil {
				t.Error(err)
			}
			if instance.client != nil {
				if err := instance.client.Close(); err != nil {
					t.Error(err)
				}
			}
			if keepContainer {
				t.Logf("state export failed; retained diagnostic Redis %s on network %s", instance.id, network)
				return
			}
			if _, err := dockerCommand("rm", "--force", "--volumes", instance.id); err != nil {
				t.Error(err)
			}
		}()
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := saveJSON(filepath.Join(directory, "redis.json"), map[string]any{
		"container_id": instance.id, "version": instance.version, "image": redisImage, "address": instance.address,
		"network": network, "arguments": redisServerArgs,
	}); err != nil {
		t.Fatal(err)
	}
	manifest := buildManifest(runID, scenario, topology.TaskQueues)
	if err := saveJSON(filepath.Join(directory, "manifest.json"), manifest); err != nil {
		t.Fatal(err)
	}
	file, err := os.Create(filepath.Join(directory, "events.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	events := &journal{file: file}
	multiQueue := len(topology.TaskQueues) > 1
	targetWorker := 0
	if multiQueue {
		targetWorker = 2
	}
	var proxy *networkProxy
	if !multiQueue || scenario == "short-network" || scenario == "long-network" {
		proxy, err = newProxy(instance.address, func(e event) {
			e.Worker = targetWorker
			events.record(e)
		})
		if err != nil {
			t.Fatal(err)
		}
		defer proxy.Close()
	}
	processContext, cancelProcesses := context.WithCancel(context.Background())
	defer cancelProcesses()
	var workers []*childWorker
	var processes []workerProcess
	// 报告先导出快照，再强制清理进程。清理后合并已经排空的日志，避免丢失致命通知。
	report := drillReport{Scenario: scenario, Attempts: make(map[int]int), Evidence: make(map[string]any),
		LogLimit: "Handler logs may be lost on forced termination; attempts in Redis are authoritative."}
	var final snapshot
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		state, err := readSnapshot(ctx, instance.client, manifest, topology.TaskQueues...)
		if err != nil {
			report.Problems = append(report.Problems, "final snapshot: "+err.Error())
			keepContainer = true
		} else {
			final = state
			if err := saveJSON(filepath.Join(directory, "final-state.json"), final); err != nil {
				report.Problems = append(report.Problems, err.Error())
				keepContainer = true
			}
		}
		if keepContainer {
			report.Evidence["retained_resources"] = map[string]string{"container": instance.id, "network": network,
				"reason": "failure-state export unsuccessful; Redis preserved for diagnosis"}
		}
		for _, child := range workers {
			if err := child.kill(true); err != nil {
				report.Problems = append(report.Problems, "process cleanup: "+err.Error())
			}
		}
		for _, child := range workers {
			select {
			case <-child.done:
			case <-time.After(5 * time.Second):
				report.Problems = append(report.Problems, "worker cleanup did not finish")
			}
		}
		if err := verifyWorkerDiagnostics(directory, len(workers)); err != nil {
			report.Problems = append(report.Problems, err.Error())
		}
		if err := saveJSON(filepath.Join(directory, "processes.json"), processes); err != nil {
			report.Problems = append(report.Problems, err.Error())
		}
		history := events.all()
		for _, e := range history {
			switch e.Kind {
			case "handler_start":
				report.HandlerStarts++
			case "submit_confirmed":
				report.Confirmed++
			case "fatal", "unexpected_worker_exit":
				report.Fatal = append(report.Fatal, e)
			}
		}
		for _, task := range manifest {
			fields := final.Tasks[task.ID]
			if fields["status"] == "completed" {
				report.Completed++
			}
			if attempts, err := strconv.Atoi(fields["attempts"]); err == nil {
				report.Attempts[attempts]++
				report.MaximumAttempts = max(report.MaximumAttempts, attempts)
			}
		}
		if report.Confirmed != len(manifest) {
			report.Problems = append(report.Problems, fmt.Sprintf("submit confirmation count=%d want=%d", report.Confirmed, len(manifest)))
		}
		if multiQueue {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			publicTasks, readErr := readPublicTasks(ctx, instance.client, manifest)
			cancel()
			publicErr := saveJSON(filepath.Join(directory, "get-task.json"), publicTasks)
			routes, routeErr := verifyWorkerRoutes(manifest, processes, history)
			report.HandlerRoutes = routes
			for _, err := range []error{readErr, publicErr, verifyTaskResults(manifest, publicTasks, scenario != multiQueueBaseline),
				verifyCleanQueues(manifest, topology.TaskQueues, final), routeErr} {
				if err != nil {
					report.Problems = append(report.Problems, err.Error())
				}
			}
		} else if err := verifyConverged(manifest, final, scenario); err != nil {
			report.Problems = append(report.Problems, err.Error())
		}
		if len(report.Fatal) != 0 {
			report.Problems = append(report.Problems, "unexpected fatal error or worker exit")
		}
		events.mu.Lock()
		if events.err != nil {
			report.Problems = append(report.Problems, "event export: "+events.err.Error())
		}
		events.mu.Unlock()
		report.Finished = time.Now().UTC()
		report.Passed = len(report.Problems) == 0
		if err := saveJSON(filepath.Join(directory, "report.json"), report); err != nil {
			t.Error(err)
		}
		if !report.Passed {
			t.Errorf("scenario failed; see %s/report.json", directory)
		} else {
			t.Logf("completed=%d confirmed=%d attempts=%v handler starts=%d", report.Completed, report.Confirmed, report.Attempts, report.HandlerStarts)
		}
	}()
	for number, queues := range topology.WorkerQueues {
		address := instance.address
		if number == targetWorker && proxy != nil {
			address = proxy.Addr()
		}
		config := workerConfig{Address: address, Number: number, Queues: queues}
		child, err := launchWorker(processContext, config, directory, events)
		if err != nil {
			report.Problems = append(report.Problems, err.Error())
			return
		}
		workers = append(workers, child)
		processes = append(processes, workerProcess{workerConfig: config, PID: child.command.Process.Pid})
		select {
		case <-child.ready:
		case <-child.done:
			report.Problems = append(report.Problems, "worker exited before ready")
			return
		case <-time.After(15 * time.Second):
			report.Problems = append(report.Problems, "worker did not become ready")
			return
		}
	}
	report.Started = time.Now().UTC()
	events.record(event{At: report.Started, Kind: "submission_started", Worker: -1})
	ctx, cancel := context.WithDeadline(context.Background(), report.Started.Add(scenarioDeadline))
	defer cancel()
	submitted := make(chan error, 1)
	go func() {
		err := submitManifest(ctx, instance.client, manifest, events)
		if err != nil {
			events.record(event{Kind: "fatal", Worker: -1, Detail: "submission failed: " + err.Error()})
		}
		submitted <- err
	}()
	defer func() {
		cancel()
		if err := <-submitted; err != nil {
			report.Problems = append(report.Problems, "submission: "+err.Error())
		}
	}()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var fault *faultControl
	if scenario != multiQueueBaseline {
		fault = &faultControl{Scenario: scenario}
		if multiQueue {
			fault.manifest = manifest
			if scenario != "failures" {
				fault.TargetQueue, fault.TargetWorker = "email", targetWorker
			}
		}
		report.Evidence["fault"] = fault
	}
	for {
		select {
		case <-ctx.Done():
			report.Problems = append(report.Problems, "10 minute deadline reached")
			return
		case <-ticker.C:
		}
		for _, e := range events.all() {
			if e.Kind == "fatal" || e.Kind == "unexpected_worker_exit" {
				report.Problems = append(report.Problems, fmt.Sprintf("worker %d: %s", e.Worker, e.Detail))
				return
			}
		}
		state, err := readSnapshot(ctx, instance.client, manifest, topology.TaskQueues...)
		if err != nil {
			report.Problems = append(report.Problems, err.Error())
			return
		}
		final = state
		if fault != nil {
			if err := fault.advance(ctx, state, events, workers, proxy, instance.client); err != nil {
				report.Problems = append(report.Problems, err.Error())
				return
			}
		}
		completed := 0
		for _, task := range manifest {
			if state.Tasks[task.ID]["status"] == "completed" {
				completed++
			}
		}
		if err := saveJSON(filepath.Join(directory, "progress.json"), map[string]any{"completed": completed, "elapsed_seconds": time.Since(report.Started).Seconds()}); err != nil {
			report.Problems = append(report.Problems, err.Error())
			return
		}
		if completed == len(manifest) {
			events.record(event{Kind: "all_completed_observed", Worker: -1})
			if fault != nil {
				if err := fault.verify(events.all()); err != nil {
					report.Problems = append(report.Problems, err.Error())
				}
			}
			return
		}
	}
}

func buildManifest(runID, scenario string, queues []string) []expectedTask {
	manifest := make([]expectedTask, tasksPerScenario)
	for i := range manifest {
		// 长任务每十项出现一次，与三队列交错周期互质，各队列均覆盖长短任务。
		value := i + 1
		manifest[i] = expectedTask{ID: fmt.Sprintf("%s-%s-%04d", runID, scenario, i), Queue: queues[i%len(queues)],
			Value: value, Long: i%10 == 0, Fail: scenario == "failures" && i%10 == 1,
			Result: fmt.Sprintf(`{"square":%d}`, value*value)}
	}
	return manifest
}

func submitManifest(ctx context.Context, rdb *redis.Client, manifest []expectedTask, events *journal) error {
	client, err := taskq.NewClient(rdb)
	if err != nil {
		return err
	}
	for _, task := range manifest {
		payload, options, err := drillSubmitParameters(task)
		if err != nil {
			return err
		}
		for {
			_, err := client.Submit(ctx, task.ID, "drill", payload, options...)
			if err == nil {
				events.record(event{Kind: "submit_confirmed", Worker: -1, TaskID: task.ID})
				break
			}
			if errors.Is(err, taskq.ErrInvalidArgument) || errors.Is(err, taskq.ErrTaskIDConflict) || errors.Is(err, taskq.ErrStorageData) {
				return err
			}
			events.record(event{Kind: "submit_unconfirmed", Worker: -1, TaskID: task.ID, Detail: err.Error()})
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	return nil
}

func drillSubmitParameters(task expectedTask) ([]byte, []taskq.SubmitOption, error) {
	payload, err := json.Marshal(workload{Value: task.Value, Long: task.Long, Fail: task.Fail})
	options := []taskq.SubmitOption{taskq.WithSubmitMaxRetry(drillMaxRetry), taskq.WithSubmitExecutionTimeout(60 * time.Second),
		taskq.WithSubmitRetryDelay(drillRetryDelay)}
	if task.Queue != taskq.DefaultQueue {
		options = append(options, taskq.WithSubmitQueue(task.Queue))
	}
	return payload, options, err
}

func submitDrillTask(ctx context.Context, client *taskq.Client, task expectedTask) (*taskq.SubmitResult, error) {
	payload, options, err := drillSubmitParameters(task)
	if err != nil {
		return nil, err
	}
	return client.Submit(ctx, task.ID, "drill", payload, options...)
}

func readPublicTasks(ctx context.Context, rdb *redis.Client, manifest []expectedTask) (map[string]taskObservation, error) {
	client, err := taskq.NewClient(rdb)
	if err != nil {
		return nil, err
	}
	observed := make(map[string]taskObservation, len(manifest))
	var problems []error
	for _, task := range manifest {
		info, err := client.GetTask(ctx, task.ID)
		if err != nil {
			problems = append(problems, err)
			if ctx.Err() != nil {
				break
			}
			continue
		}
		observed[task.ID] = taskObservation{ID: info.TaskID, Queue: info.Queue, Status: info.Status,
			Attempts: info.Attempts, MaxRetry: info.MaxRetry, Result: string(info.Result)}
	}
	return observed, errors.Join(problems...)
}
