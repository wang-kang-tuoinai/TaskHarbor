//go:build recovery

package recovery

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	taskq "github.com/wang-kang-tuoinai/TaskHarbor"
)

const restartWindowGateIndex = 20

type restartWindowHit struct {
	TaskID string    `json:"task_id"`
	Bytes  int       `json:"request_bytes_written"`
	At     time.Time `json:"at"`
	conn   *restartWindowConn
}

type restartWindowConn struct {
	net.Conn
	pending []byte
	observe func(restartWindowHit)
}

func (c *restartWindowConn) Write(data []byte) (int, error) {
	n, err := c.Conn.Write(data)
	c.pending = append(c.pending, data[:n]...)
	for len(c.pending) > 0 {
		command, readErr := readFrame(bufio.NewReader(bytes.NewReader(c.pending)))
		if readErr != nil {
			break // 一条命令可能跨多个 socket write，收到完整帧后才计为已发出。
		}
		c.pending = c.pending[len(command.raw):]
		args := command.parts
		if len(args) == 12 && (strings.EqualFold(args[0].text, "EVALSHA") || strings.EqualFold(args[0].text, "EVAL")) &&
			args[2].text == "2" && args[3].text == "taskq:meta:"+args[5].text {
			c.observe(restartWindowHit{TaskID: args[5].text, At: time.Now().UTC(), Bytes: len(command.raw), conn: c})
		}
	}
	return n, err
}

type restartWindowResult struct {
	classes map[string]restartSubmission
	err     error
}

func submitRestartWindow(ctx context.Context, address string, manifest []expectedTask, events *journal,
	kill func(restartWindowHit) error,
) (map[string]restartSubmission, error) {
	target := manifest[restartWindowGateIndex].ID
	hit := make(chan restartWindowHit, 1)
	release := make(chan struct{})
	sent := make(map[string]int)
	clientOptions := drillRedisOptions(address)
	clientOptions.Dialer = func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := (&net.Dialer{Timeout: time.Second}).DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return &restartWindowConn{Conn: conn, observe: func(request restartWindowHit) {
			sent[request.TaskID]++
			events.record(event{At: request.At, Kind: "submit_sent", Worker: -1, TaskID: request.TaskID,
				Detail: fmt.Sprintf("%d complete request bytes written to Redis socket", request.Bytes)})
			if request.TaskID == target {
				hit <- request
				// 在完整请求写到 Redis 后扣留响应机会。控制端强杀 Redis 后关闭此连接，
				// 即使 Redis 已发送响应，Submit 也不会从内核缓冲区读到该响应。
				<-release
			}
		}}, nil
	}
	rdb := redis.NewClient(clientOptions)
	defer rdb.Close()
	client, err := taskq.NewClient(rdb)
	if err != nil {
		return nil, err
	}

	result := make(chan restartWindowResult, 1)
	go func() {
		classes := make(map[string]restartSubmission, len(manifest))
		var problem error
		for i, task := range manifest {
			class := restartNotSent
			if i <= restartWindowGateIndex && problem == nil {
				events.record(event{Kind: "submit_call_started", Worker: -1, TaskID: task.ID})
				err := submitNewRestartTask(ctx, client, task)
				switch {
				case err == nil && sent[task.ID] == 1 && task.ID != target:
					class = restartConfirmed
				case sent[task.ID] > 0:
					class = restartUnknown
					if task.ID != target || err == nil || sent[task.ID] != 1 {
						problem = fmt.Errorf("unexpected window Submit result for %s (writes=%d): %v", task.ID, sent[task.ID], err)
					}
				default:
					problem = fmt.Errorf("window Submit %s did not write a Redis request: %v", task.ID, err)
				}
				if err != nil {
					events.record(event{Kind: "submit_call_failed", Worker: -1, TaskID: task.ID, Detail: err.Error()})
				}
			}
			classes[task.ID] = class
			events.record(event{Kind: "submit_" + string(class), Worker: -1, TaskID: task.ID})
		}
		result <- restartWindowResult{classes: classes, err: problem}
	}()

	select {
	case request := <-hit:
		err := kill(request)
		closeErr := request.conn.Close()
		close(release)
		done := <-result
		if done.classes[target] != restartUnknown {
			err = errors.Join(err, fmt.Errorf("in-flight Submit %s did not have unknown result", target))
		}
		return done.classes, errors.Join(err, closeErr, done.err)
	case done := <-result:
		close(release)
		return done.classes, errors.Join(done.err, errors.New("window submitter exited before a request was in flight"))
	case <-ctx.Done():
		close(release)
		done := <-result
		return done.classes, errors.Join(ctx.Err(), done.err)
	}
}
