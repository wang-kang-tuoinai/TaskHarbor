//go:build recovery

package recovery

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	taskq "github.com/wang-kang-tuoinai/TaskHarbor"
)

const performanceSubmitters = 16
const performancePollInterval = 50 * time.Millisecond
const performancePollBatch = 512
const performanceBatchTimeout = time.Minute
const performancePayload = `{"benchmark":true}`

type performanceSubmission struct {
	TaskID      string    `json:"task_id"`
	InitiatedAt time.Time `json:"initiated_at"`
	ReturnedAt  time.Time `json:"returned_at"`
	Created     bool      `json:"created"`
	Error       string    `json:"error,omitempty"`
}

type performancePoll struct {
	DueAt          time.Time `json:"due_at"`
	SentAt         time.Time `json:"sent_at"`
	ReceivedAt     time.Time `json:"received_at"`
	RedisMicros    int64     `json:"redis_time_us"`
	LastFinishedMS int64     `json:"latest_finished_at_ms"`
	Completed      int       `json:"confirmed_completed_prefix"`
	Requests       int       `json:"requests"`
}

type performanceTrace struct {
	Submissions []performanceSubmission `json:"submissions"`
	Polls       []performancePoll       `json:"polls"`
}

// completed 是终态。后续只读观察从首个未完成的 ID 继续，每条指令最多扫描一批。
// Redis TIME 与 finished_at 来自同一时钟，宿主机时钟仅用于记录请求和响应时刻。
var performancePollScript = redis.NewScript(`
local completed = 0
local latest = 0
for _, key in ipairs(KEYS) do
    if redis.call('HGET', key, 'status') ~= 'completed' then break end
    local finished = tonumber(redis.call('HGET', key, 'finished_at'))
    if not finished or finished <= 0 then return redis.error_reply('invalid finished_at: ' .. key) end
    completed = completed + 1
    latest = math.max(latest, finished)
end
local now = redis.call('TIME')
return {completed, latest, tonumber(now[1]) * 1000000 + tonumber(now[2])}
`)

func runPerformanceBatch(parent context.Context, client *taskq.Client, observer *redis.Client, manifest []expectedTask) (performanceTrace, error) {
	ctx, cancel := context.WithTimeout(parent, performanceBatchTimeout)
	defer cancel()
	trace := performanceTrace{Submissions: make([]performanceSubmission, len(manifest))}
	keys := make([]string, len(manifest))
	options := make([][]taskq.SubmitOption, len(manifest))
	for i, task := range manifest {
		keys[i] = "taskq:meta:" + task.ID
		options[i] = []taskq.SubmitOption{taskq.WithSubmitQueue(task.Queue)}
		trace.Submissions[i].TaskID = task.ID
	}
	// 连接及只读脚本在计时前准备好。测量期间不做 GetTask 审计或日志写入。
	if err := performancePollScript.Load(ctx, observer).Err(); err != nil {
		return trace, err
	}
	payload := []byte(performancePayload)
	begin := make(chan struct{})
	var submitters sync.WaitGroup
	for worker := range performanceSubmitters {
		submitters.Go(func() {
			<-begin
			for i := worker; i < len(manifest) && ctx.Err() == nil; i += performanceSubmitters {
				sample := &trace.Submissions[i]
				sample.InitiatedAt = time.Now()
				result, err := client.Submit(ctx, sample.TaskID, performanceTaskType, payload, options[i]...)
				sample.ReturnedAt = time.Now()
				if err != nil {
					sample.Error = err.Error()
					cancel()
					break
				}
				sample.Created = result.Created && result.TaskID == sample.TaskID
				if !sample.Created {
					sample.Error = fmt.Sprintf("expected a newly created ID, received %+v", result)
					cancel()
					break
				}
			}
		})
	}
	ticker := time.NewTicker(performancePollInterval)
	defer ticker.Stop()
	close(begin)
	polls, pollErr := observePerformanceCompletion(ctx, observer, keys, ticker.C)
	trace.Polls = polls
	if pollErr != nil {
		cancel()
	}
	submitters.Wait()
	for _, submit := range trace.Submissions {
		if submit.Error != "" {
			return trace, fmt.Errorf("Submit %s: %s (completion observer: %v)", submit.TaskID, submit.Error, pollErr)
		}
	}
	return trace, pollErr
}

func observePerformanceCompletion(ctx context.Context, rdb *redis.Client, keys []string, ticks <-chan time.Time) ([]performancePoll, error) {
	var polls []performancePoll
	var prefix int
	var latest int64
	for prefix < len(keys) {
		var due time.Time
		select {
		case <-ctx.Done():
			return polls, ctx.Err()
		case due = <-ticks:
		}
		poll := performancePoll{DueAt: due, SentAt: time.Now()}
		for prefix < len(keys) {
			batch := keys[prefix:min(prefix+performancePollBatch, len(keys))]
			rows, err := performancePollScript.RunRO(ctx, rdb, batch).Int64Slice()
			poll.ReceivedAt = time.Now()
			poll.Requests++
			if err != nil {
				return append(polls, poll), err
			}
			if len(rows) != 3 || rows[0] < 0 || rows[0] > int64(len(batch)) {
				return append(polls, poll), fmt.Errorf("invalid completion response %v", rows)
			}
			completed := int(rows[0])
			prefix += completed
			latest = max(latest, rows[1])
			poll.Completed, poll.LastFinishedMS, poll.RedisMicros = prefix, latest, rows[2]
			if completed < len(batch) {
				break
			}
		}
		polls = append(polls, poll)
	}
	return polls, nil
}

func performanceWaitSamples(manifest []expectedTask, submissions []performanceSubmission, starts []event) (map[string][]time.Duration, int, error) {
	byID := make(map[string]event, len(starts))
	for _, start := range starts {
		if start.Kind != "handler_start" {
			continue
		}
		if _, duplicate := byID[start.TaskID]; duplicate {
			return nil, 0, fmt.Errorf("multiple Handler starts for %s", start.TaskID)
		}
		byID[start.TaskID] = start
	}
	byQueue := make(map[string][]time.Duration)
	var beforeAck int
	for i, task := range manifest {
		submit := submissions[i]
		start, ok := byID[task.ID]
		if !ok {
			return nil, 0, fmt.Errorf("no Handler start for %s", task.ID)
		}
		if start.Attempt != 1 {
			return nil, 0, fmt.Errorf("Handler start %s attempt=%d want=1", task.ID, start.Attempt)
		}
		wait := start.At.Sub(submit.InitiatedAt)
		if submit.TaskID != task.ID || !submit.Created || submit.InitiatedAt.IsZero() || submit.ReturnedAt.Before(submit.InitiatedAt) || wait < 0 {
			return nil, 0, fmt.Errorf("inconsistent Submit/Handler timing for %s", task.ID)
		}
		if start.At.Before(submit.ReturnedAt) {
			beforeAck++
		}
		byQueue[task.Queue] = append(byQueue[task.Queue], wait)
		delete(byID, task.ID)
	}
	if len(byID) != 0 {
		return nil, 0, errors.New("Handler start outside batch manifest")
	}
	return byQueue, beforeAck, nil
}

type performancePercentiles struct {
	P50 float64 `json:"p50_ms"`
	P95 float64 `json:"p95_ms"`
	P99 float64 `json:"p99_ms"`
}

func performancePercentileMS(samples []time.Duration) performancePercentiles {
	slices.Sort(samples)
	rank := func(percentile float64) float64 {
		return durationMS(samples[int(math.Ceil(percentile*float64(len(samples))))-1])
	}
	return performancePercentiles{P50: rank(.50), P95: rank(.95), P99: rank(.99)}
}

func durationMS(value time.Duration) float64 {
	return float64(value) / float64(time.Millisecond)
}

type performanceMetrics struct {
	ElapsedMS           float64                           `json:"elapsed_ms"`
	CompletionPerSecond float64                           `json:"correct_completions_per_second"`
	SubmitElapsedMS     float64                           `json:"submit_elapsed_ms"`
	SubmitPerSecond     float64                           `json:"submits_per_second"`
	SubmitLatency       performancePercentiles            `json:"submit_latency"`
	WaitByQueue         map[string]performancePercentiles `json:"submit_to_handler_start_by_queue"`
	RedisDetectionLagMS float64                           `json:"redis_detection_lag_ms"`
	FinalPollDurationMS float64                           `json:"final_poll_duration_ms"`
	MaxPollStartDelayMS float64                           `json:"max_poll_start_after_due_ms"`
	MaxPollIntervalMS   float64                           `json:"max_gap_between_poll_ticks_ms"`
}

func measurePerformance(trace performanceTrace, waitByQueue map[string][]time.Duration) (*performanceMetrics, error) {
	count := len(trace.Submissions)
	first := trace.Submissions[0].InitiatedAt
	var last time.Time
	submitLatency := make([]time.Duration, 0, count)
	for _, submit := range trace.Submissions {
		if submit.InitiatedAt.Before(first) {
			first = submit.InitiatedAt
		}
		if submit.ReturnedAt.After(last) {
			last = submit.ReturnedAt
		}
		submitLatency = append(submitLatency, submit.ReturnedAt.Sub(submit.InitiatedAt))
	}
	final := trace.Polls[len(trace.Polls)-1]
	elapsed, submitElapsed := final.ReceivedAt.Sub(first), last.Sub(first)
	lag := final.RedisMicros - final.LastFinishedMS*1000
	if final.Completed != count || elapsed <= 0 || submitElapsed <= 0 || lag < 0 {
		return nil, fmt.Errorf("inconsistent completion timing (completed=%d/%d, elapsed=%v, submit=%v, Redis lag=%dµs)",
			final.Completed, count, elapsed, submitElapsed, lag)
	}
	var maxDelay, maxInterval time.Duration
	for i, poll := range trace.Polls {
		maxDelay = max(maxDelay, poll.SentAt.Sub(poll.DueAt))
		if i > 0 {
			maxInterval = max(maxInterval, poll.DueAt.Sub(trace.Polls[i-1].DueAt))
		}
	}
	result := &performanceMetrics{
		ElapsedMS: durationMS(elapsed), CompletionPerSecond: float64(count) / elapsed.Seconds(),
		SubmitElapsedMS: durationMS(submitElapsed), SubmitPerSecond: float64(count) / submitElapsed.Seconds(),
		SubmitLatency: performancePercentileMS(submitLatency), WaitByQueue: make(map[string]performancePercentiles),
		RedisDetectionLagMS: float64(lag) / 1000, FinalPollDurationMS: durationMS(final.ReceivedAt.Sub(final.SentAt)),
		MaxPollStartDelayMS: durationMS(maxDelay), MaxPollIntervalMS: durationMS(maxInterval),
	}
	for queue, samples := range waitByQueue {
		result.WaitByQueue[queue] = performancePercentileMS(samples)
	}
	return result, nil
}

func medianPerformanceMetrics(rows []*performanceMetrics) performanceMetrics {
	median := func(value func(*performanceMetrics) float64) float64 {
		values := make([]float64, len(rows))
		for i, row := range rows {
			values[i] = value(row)
		}
		slices.Sort(values)
		return (values[(len(values)-1)/2] + values[len(values)/2]) / 2
	}
	percentiles := func(value func(*performanceMetrics) performancePercentiles) performancePercentiles {
		return performancePercentiles{
			P50: median(func(r *performanceMetrics) float64 { return value(r).P50 }),
			P95: median(func(r *performanceMetrics) float64 { return value(r).P95 }),
			P99: median(func(r *performanceMetrics) float64 { return value(r).P99 }),
		}
	}
	result := performanceMetrics{
		ElapsedMS:           median(func(r *performanceMetrics) float64 { return r.ElapsedMS }),
		CompletionPerSecond: median(func(r *performanceMetrics) float64 { return r.CompletionPerSecond }),
		SubmitElapsedMS:     median(func(r *performanceMetrics) float64 { return r.SubmitElapsedMS }),
		SubmitPerSecond:     median(func(r *performanceMetrics) float64 { return r.SubmitPerSecond }),
		SubmitLatency:       percentiles(func(r *performanceMetrics) performancePercentiles { return r.SubmitLatency }),
		RedisDetectionLagMS: median(func(r *performanceMetrics) float64 { return r.RedisDetectionLagMS }),
		FinalPollDurationMS: median(func(r *performanceMetrics) float64 { return r.FinalPollDurationMS }),
		MaxPollStartDelayMS: median(func(r *performanceMetrics) float64 { return r.MaxPollStartDelayMS }),
		MaxPollIntervalMS:   median(func(r *performanceMetrics) float64 { return r.MaxPollIntervalMS }),
		WaitByQueue:         make(map[string]performancePercentiles),
	}
	for queue := range rows[0].WaitByQueue {
		result.WaitByQueue[queue] = percentiles(func(r *performanceMetrics) performancePercentiles { return r.WaitByQueue[queue] })
	}
	return result
}
