//go:build recovery

package recovery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	taskq "github.com/wang-kang-tuoinai/TaskHarbor"
)

const workerEnvironment = "TASKHARBOR_DRILL_WORKER"
const concurrencyPerWorker = 10
const drillWorkerPoolSize = 32
const drillLeaseDuration = 30 * time.Second
const drillRenewInterval = 6 * time.Second
const drillReclaimInterval = 10 * time.Second
const drillLongHandlerDuration = 20 * time.Second
const performanceTaskType = "drill-empty"

type workload struct {
	Value int  `json:"value"`
	Long  bool `json:"long"`
	Fail  bool `json:"fail"`
}

type observedConnection struct {
	net.Conn
	emit func(event)
}

func (c *observedConnection) Read(data []byte) (int, error) {
	n, err := c.Conn.Read(data)
	if err != nil {
		var timeout net.Error
		c.emit(event{Kind: "redis_network_error", Detail: err.Error(), Timeout: errors.As(err, &timeout) && timeout.Timeout()})
	}
	return n, err
}

// 同一个测试二进制作为子进程运行；所有平台交互仅使用公开入口。
func TestRecoveryWorker(t *testing.T) {
	encoded := os.Getenv(workerEnvironment)
	if encoded == "" {
		t.Skip("worker helper runs only in child processes")
	}
	var config workerConfig
	if err := json.Unmarshal([]byte(encoded), &config); err != nil {
		t.Fatal(err)
	}
	var output sync.Mutex
	emit := func(e event) {
		if e.At.IsZero() {
			e.At = time.Now()
		}
		e.At, e.Worker, e.PID = e.At.UTC(), config.Number, os.Getpid()
		output.Lock()
		defer output.Unlock()
		if err := json.NewEncoder(os.Stdout).Encode(e); err != nil {
			fmt.Fprintln(os.Stderr, "worker event output failed", err)
			os.Exit(2)
		}
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug})))
	rdb := redis.NewClient(&redis.Options{
		Addr: config.Address, MaxRetries: -1, ContextTimeoutEnabled: true, Protocol: 2, DisableIdentity: true,
		DialTimeout: time.Second, ReadTimeout: 2 * time.Second, WriteTimeout: 2 * time.Second,
		PoolTimeout: 2 * time.Second, PoolSize: drillWorkerPoolSize,
		Dialer: func(ctx context.Context, network, address string) (net.Conn, error) {
			conn, err := (&net.Dialer{Timeout: time.Second}).DialContext(ctx, network, address)
			if err != nil {
				emit(event{Kind: "redis_network_error", Detail: err.Error()})
				return nil, err
			}
			return &observedConnection{Conn: conn, emit: emit}, nil
		},
	})
	options := []taskq.Option{taskq.WithConcurrency(concurrencyPerWorker), taskq.WithLeaseDuration(drillLeaseDuration),
		taskq.WithRenewInterval(drillRenewInterval), taskq.WithReclaimInterval(drillReclaimInterval)}
	if len(config.Queues) != 0 {
		options = append(options, taskq.WithQueues(config.Queues...))
	}
	server, err := taskq.NewServer(rdb, options...)
	if err != nil {
		emit(event{Kind: "fatal", Detail: err.Error()})
		t.Fatal(err)
	}
	if config.StartBufferLimit > 0 {
		runPerformanceWorker(t, server, config.StartBufferLimit, emit)
		return
	}
	if err := server.HandleFunc("drill", func(ctx context.Context, task *taskq.Task) error {
		var work workload
		if err := json.Unmarshal(task.Payload, &work); err != nil {
			return err
		}
		emit(event{Kind: "handler_start", TaskID: task.ID, Attempt: task.Attempts, Long: work.Long})
		duration := time.Second
		if work.Long {
			duration = drillLongHandlerDuration
		}
		timer := time.NewTimer(duration)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			emit(event{Kind: "handler_canceled", TaskID: task.ID, Attempt: task.Attempts, Detail: ctx.Err().Error()})
			return ctx.Err()
		case <-timer.C:
		}
		if work.Fail && task.Attempts <= 2 {
			emit(event{Kind: "handler_return", TaskID: task.ID, Attempt: task.Attempts, Detail: "planned failure"})
			return errors.New("drill planned failure in attempt <=2")
		}
		if err := task.SetResult(struct {
			Square int `json:"square"`
		}{Square: work.Value * work.Value}); err != nil {
			return err
		}
		emit(event{Kind: "handler_return", TaskID: task.ID, Attempt: task.Attempts, Detail: "success"})
		return nil
	}); err != nil {
		emit(event{Kind: "fatal", Detail: err.Error()})
		t.Fatal(err)
	}
	if err := server.Start(); err != nil {
		emit(event{Kind: "fatal", Detail: err.Error()})
		t.Fatal(err)
	}
	emit(event{Kind: "worker_ready"})
	for err := range server.Errors() {
		// Errors 仅通知首个故障；保持进程存活以保留健康续租和上报机会。
		emit(event{Kind: "fatal", Detail: err.Error()})
	}
}

func runPerformanceWorker(t *testing.T, server taskq.Server, limit int, emit func(event)) {
	// 每次启动只写自己的内存槽位。父进程结束计时后才停止 Worker，等所有写入完成再导出。
	starts := make([]event, limit)
	var next atomic.Int64
	if err := server.HandleFunc(performanceTaskType, func(_ context.Context, task *taskq.Task) error {
		at := time.Now()
		slot := next.Add(1) - 1
		if slot < int64(len(starts)) {
			starts[slot] = event{At: at, Kind: "handler_start", TaskID: task.ID, Attempt: task.Attempts}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	emit(event{Kind: "worker_ready"})
	stop := make(chan error, 1)
	go func() {
		_, err := io.Copy(io.Discard, os.Stdin)
		stop <- err
	}()
	select {
	case err, ok := <-server.Errors():
		if ok {
			emit(event{Kind: "fatal", Detail: err.Error()})
		}
		<-stop
	case err := <-stop:
		if err != nil {
			emit(event{Kind: "fatal", Detail: err.Error()})
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if err := server.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err, ok := <-server.Errors():
		if ok {
			emit(event{Kind: "fatal", Detail: err.Error()})
		}
	default:
	}
	n := next.Load()
	for _, start := range starts[:min(n, int64(len(starts)))] {
		emit(start)
	}
	if n > int64(len(starts)) {
		emit(event{Kind: "fatal", Detail: fmt.Sprintf("Handler start buffer overflow (%d > %d)", n, len(starts))})
	}
}
