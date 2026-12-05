package recovery

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"time"
)

const drillMaxRetry = 10
const drillRetryDelay = 15 * time.Second

type expectedTask struct {
	ID     string `json:"id"`
	Queue  string `json:"queue"`
	Value  int    `json:"value"`
	Long   bool   `json:"long"`
	Fail   bool   `json:"fail_first_two_attempts"`
	Result string `json:"expected_result"`
}

type taskObservation struct {
	ID       string `json:"id"`
	Queue    string `json:"queue"`
	Status   string `json:"status"`
	Attempts int    `json:"attempts"`
	MaxRetry int    `json:"max_retry"`
	Result   string `json:"result"`
}

func verifyPublicTasks(manifest []expectedTask, observed map[string]taskObservation) error {
	return verifyTaskResults(manifest, observed, false)
}

func verifyTaskResults(manifest []expectedTask, observed map[string]taskObservation, faultScenario bool) error {
	var problems []error
	for _, want := range manifest {
		got, ok := observed[want.ID]
		if !ok {
			problems = append(problems, fmt.Errorf("GetTask %s missing", want.ID))
			continue
		}
		problems = append(problems, verifyTaskResult(want, got, faultScenario))
	}
	return errors.Join(problems...)
}

func verifyTaskIdentity(want expectedTask, got taskObservation) error {
	var problems []error
	if got.ID != want.ID {
		problems = append(problems, fmt.Errorf("GetTask %s returned ID %q", want.ID, got.ID))
	}
	if got.Queue != want.Queue {
		problems = append(problems, fmt.Errorf("GetTask %s queue=%q want=%q", want.ID, got.Queue, want.Queue))
	}
	return errors.Join(problems...)
}

func verifyTaskResult(want expectedTask, got taskObservation, faultScenario bool) error {
	maxAttempts := 1
	if faultScenario {
		maxAttempts = drillMaxRetry + 1
	}
	problems := []error{verifyTaskIdentity(want, got)}
	if got.Status != "completed" || got.Attempts < 1 || got.Attempts > maxAttempts {
		problems = append(problems, fmt.Errorf("GetTask %s status=%q attempts=%d want completed with attempts in [1,%d]", want.ID, got.Status, got.Attempts, maxAttempts))
	}
	if faultScenario && got.MaxRetry != drillMaxRetry {
		problems = append(problems, fmt.Errorf("GetTask %s max_retry=%d want=%d", want.ID, got.MaxRetry, drillMaxRetry))
	}
	if got.Result != want.Result {
		problems = append(problems, fmt.Errorf("GetTask %s result=%q want=%q", want.ID, got.Result, want.Result))
	}
	return errors.Join(problems...)
}

type snapshot struct {
	RedisTimeMS int64                        `json:"redis_time_ms"`
	Tasks       map[string]map[string]string `json:"tasks"`
	Queues      map[string]queueIndexes      `json:"queues"`
}

type queueIndexes struct {
	Pending []string `json:"pending"`
	Active  []string `json:"active"`
	Lease   []string `json:"lease_with_scores"`
	Retry   []string `json:"retry_with_scores"`
}

func verifyCleanQueues(manifest []expectedTask, queues []string, state snapshot) error {
	var problems []error
	for _, queue := range queues {
		indexes, ok := state.Queues[queue]
		if !ok {
			problems = append(problems, fmt.Errorf("%s indexes missing from snapshot", queue))
			continue
		}
		for _, index := range []struct {
			name    string
			members []string
		}{
			{"pending", indexes.Pending}, {"active", indexes.Active},
			{"lease", indexes.Lease}, {"retry", indexes.Retry},
		} {
			// 专用数据集的索引应完全清空，包括不在提交清单中的成员。
			if len(index.members) != 0 {
				problems = append(problems, fmt.Errorf("%s %s still contains %q", queue, index.name, index.members[0]))
			}
		}
	}
	for _, task := range manifest {
		for _, key := range []string{"owner_id", "attempt_token"} {
			if _, exists := state.Tasks[task.ID][key]; exists {
				problems = append(problems, fmt.Errorf("%s identity field remains: %s", task.ID, key))
			}
		}
	}
	return errors.Join(problems...)
}

// 同一格式贯穿 Worker、代理和父进程，原始日志另外逐进程保留。
type event struct {
	At      time.Time `json:"at"`
	Kind    string    `json:"kind"`
	Worker  int       `json:"worker"`
	PID     int       `json:"pid,omitempty"`
	TaskID  string    `json:"task_id,omitempty"`
	Attempt int       `json:"attempt,omitempty"`
	Long    bool      `json:"long,omitempty"`
	Detail  string    `json:"detail,omitempty"`
	Timeout bool      `json:"timeout,omitempty"`
}

type workerConfig struct {
	Address          string   `json:"address"`
	Number           int      `json:"number"`
	Queues           []string `json:"queues,omitempty"`
	StartBufferLimit int      `json:"start_buffer_limit,omitempty"`
}

type workerProcess struct {
	workerConfig
	PID int `json:"pid"`
}

func verifyWorkerRoutes(manifest []expectedTask, workers []workerProcess, events []event) (map[int]map[string]int, error) {
	queuesByTask := make(map[string]string, len(manifest))
	for _, task := range manifest {
		queuesByTask[task.ID] = task.Queue
	}
	byNumber := make(map[int]workerProcess, len(workers))
	starts := make(map[int]map[string]int, len(workers))
	for _, worker := range workers {
		byNumber[worker.Number] = worker
		starts[worker.Number] = make(map[string]int)
	}
	var problems []error
	for _, e := range events {
		if e.Kind != "handler_start" {
			continue
		}
		worker, exists := byNumber[e.Worker]
		if !exists || e.PID != worker.PID {
			problems = append(problems, fmt.Errorf("no process matches worker %d PID %d for task %s", e.Worker, e.PID, e.TaskID))
			continue
		}
		queue, ok := queuesByTask[e.TaskID]
		if !ok {
			problems = append(problems, fmt.Errorf("worker %d started task %s outside manifest", e.Worker, e.TaskID))
			continue
		}
		// Handler 只暴露任务 ID；按清单关联所属队列，并由公开 GetTask 独立核对。
		starts[e.Worker][queue]++
		allowed := worker.Queues
		if len(allowed) == 0 {
			allowed = []string{"default"}
		}
		if !slices.Contains(allowed, queue) {
			problems = append(problems, fmt.Errorf("worker %d not configured for %s started %s", e.Worker, queue, e.TaskID))
		}
	}
	if starts[0]["default"] == 0 {
		problems = append(problems, errors.New("worker 0 never started a default task"))
	}
	return starts, errors.Join(problems...)
}

func verifyConverged(manifest []expectedTask, state snapshot, scenario string) error {
	var problems []error
	ids := make(map[string]bool, len(manifest))
	for _, task := range manifest {
		ids[task.ID] = true
		fields, exists := state.Tasks[task.ID]
		if !exists || len(fields) == 0 {
			problems = append(problems, fmt.Errorf("%s missing", task.ID))
			continue
		}
		if fields["task_id"] != task.ID || fields["status"] != "completed" {
			problems = append(problems, fmt.Errorf("%s identity or status invalid: %q", task.ID, fields["status"]))
		}
		if result, exists := fields["result"]; !exists || result != task.Result {
			problems = append(problems, fmt.Errorf("%s result mismatch: %q", task.ID, result))
		}
		for _, key := range []string{"owner_id", "attempt_token"} {
			if _, exists := fields[key]; exists {
				problems = append(problems, fmt.Errorf("%s identity field remains: %s", task.ID, key))
			}
		}
		attempts, err := strconv.Atoi(fields["attempts"])
		if err != nil || attempts < 1 || attempts > drillMaxRetry+1 {
			problems = append(problems, fmt.Errorf("%s attempts invalid: %q", task.ID, fields["attempts"]))
		} else if scenario == "baseline" && attempts != 1 {
			problems = append(problems, fmt.Errorf("%s baseline unexpectedly used %d attempts", task.ID, attempts))
		} else if scenario == "failures" && task.Fail && attempts < 3 {
			problems = append(problems, fmt.Errorf("%s failure rule skipped attempts: %d", task.ID, attempts))
		}
	}
	indexes := state.Queues["default"]
	for _, index := range []struct {
		name    string
		members []string
		stride  int
	}{{"pending", indexes.Pending, 1}, {"active", indexes.Active, 1}, {"lease", indexes.Lease, 2}, {"retry", indexes.Retry, 2}} {
		for i := 0; i < len(index.members); i += index.stride {
			if ids[index.members[i]] {
				problems = append(problems, fmt.Errorf("%s remains in %s", index.members[i], index.name))
			}
		}
	}
	return errors.Join(problems...)
}

func verifyWorkerDiagnostics(directory string, workers int) error {
	for number := range workers {
		path := filepath.Join(directory, fmt.Sprintf("worker-%d.stderr.jsonl", number))
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		// 子进程由父进程强制清理，不能只依赖 race 检测器的最终退出码。
		if bytes.Contains(data, []byte("WARNING: DATA RACE")) {
			return fmt.Errorf("worker %d reported a data race; see %s", number, path)
		}
	}
	return nil
}
