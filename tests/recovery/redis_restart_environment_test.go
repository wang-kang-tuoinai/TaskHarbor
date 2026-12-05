//go:build recovery

package recovery

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

const restartAOFTimeout = 5 * time.Second
const restartAOFReadTimeout = 7 * time.Second
const restartDownDelay = 5 * time.Second

var restartRedisArgs = []string{"redis-server", "--dir", "/data", "--save", "", "--appendonly", "yes", "--appendfsync", "everysec"}

type restartContainer struct {
	id      string
	volume  string
	address string
	network string
}

type restartContainerState struct {
	ID    string
	State struct {
		Pid        int
		ExitCode   int
		Running    bool
		StartedAt  time.Time
		FinishedAt time.Time
	}
	Mounts          []struct{ Type, Name, Destination string }
	NetworkSettings struct {
		Ports map[string][]struct{ HostIP, HostPort string }
	}
}

func prepareRestartRedis(t *testing.T, network, name, directory string) *restartContainer {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	volume, err := dockerCommand("volume", "create", "--label", "taskharbor.recovery="+name, name)
	if err != nil {
		_ = listener.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := dockerCommand("volume", "rm", volume); err != nil {
			t.Error(err)
		}
	})
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	// 显式端口绑定才能跨同一容器的两次启动。由 Docker 检测端口分配冲突。
	args := []string{"create", "--pull=never", "--name", name, "--label", "taskharbor.recovery=" + name,
		"--network", network, "--publish", address + ":6379", "--mount", "type=volume,source=" + volume + ",target=/data", redisImage}
	id, err := dockerCommand(append(args, restartRedisArgs...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		logs, err := dockerCommand("logs", "--timestamps", id)
		if err != nil {
			t.Error(err)
		}
		if err := os.WriteFile(filepath.Join(directory, "redis.log"), []byte(logs), 0600); err != nil {
			t.Error(err)
		}
		if _, err := dockerCommand("rm", "--force", id); err != nil {
			t.Error(err)
		}
	})
	if _, err := dockerCommand("start", id); err != nil {
		t.Fatal(err)
	}
	return &restartContainer{id: id, volume: volume, address: address, network: network}
}

func (c *restartContainer) inspect() (restartContainerState, error) {
	var state restartContainerState
	raw, err := dockerCommand("inspect", "--type", "container", "--format", "{{json .}}", c.id)
	if err != nil {
		return state, err
	}
	if err := json.Unmarshal([]byte(raw), &state); err != nil {
		return state, err
	}
	if state.ID != c.id {
		return state, fmt.Errorf("container ID=%q want=%q", state.ID, c.id)
	}
	foundVolume := false
	for _, mount := range state.Mounts {
		if mount.Destination == "/data" && mount.Type == "volume" && mount.Name == c.volume {
			foundVolume = true
		}
	}
	if !foundVolume {
		return state, fmt.Errorf("container %s is missing named data volume %s", c.id, c.volume)
	}
	if state.State.Running {
		ports := state.NetworkSettings.Ports["6379/tcp"]
		if len(ports) != 1 || net.JoinHostPort(ports[0].HostIP, ports[0].HostPort) != c.address {
			return state, fmt.Errorf("published ports=%+v want=%s", ports, c.address)
		}
	}
	return state, nil
}

type restartRedisInfo struct {
	Version string `json:"version"`
	RunID   string `json:"run_id"`
}

func readRestartRedisInfo(ctx context.Context, client *redis.Client) (restartRedisInfo, error) {
	var info restartRedisInfo
	raw, err := client.Info(ctx, "server").Result()
	if err != nil {
		return info, err
	}
	for _, line := range strings.Split(raw, "\n") {
		key, value, _ := strings.Cut(strings.TrimSpace(line), ":")
		switch key {
		case "redis_version":
			info.Version = value
		case "run_id":
			info.RunID = value
		}
	}
	if info.RunID == "" || info.Version == "" {
		return info, errors.New("Redis INFO omitted version or server run_id")
	}
	return info, nil
}

type restartAOFBarrier struct {
	Marker          string    `json:"marker_key"`
	ConnectionID    int64     `json:"redis_client_id"`
	TimeoutMillis   int64     `json:"waitaof_timeout_ms"`
	ReadTimeoutMS   int64     `json:"client_read_timeout_ms"`
	Protected       int       `json:"protected_submits"`
	Result          []int64   `json:"local_and_replica_sync_counts"`
	MarkerWritten   time.Time `json:"marker_written_at"`
	SyncConfirmedAt time.Time `json:"sync_confirmed_at"`
}

func syncRestartBaseline(ctx context.Context, address, runID string, count int) (restartAOFBarrier, error) {
	evidence := restartAOFBarrier{Marker: "taskharbor:drill:waitaof:" + runID, Protected: count,
		TimeoutMillis: restartAOFTimeout.Milliseconds(), ReadTimeoutMS: restartAOFReadTimeout.Milliseconds()}
	opts := drillRedisOptions(address)
	opts.ReadTimeout = restartAOFReadTimeout
	rdb := redis.NewClient(opts)
	defer rdb.Close()
	conn := rdb.Conn()
	defer conn.Close()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	var err error
	evidence.ConnectionID, err = conn.ClientID(ctx).Result()
	if err != nil {
		return evidence, err
	}
	if err := conn.Set(ctx, evidence.Marker, runID, 0).Err(); err != nil {
		return evidence, err
	}
	evidence.MarkerWritten = time.Now().UTC()
	// 标记在全部受保护提交确认后写入；同一固定连接的写偏移覆盖此前的写入。
	evidence.Result, err = conn.WaitAOF(ctx, 1, 0, restartAOFTimeout).Result()
	if err != nil {
		return evidence, err
	}
	if len(evidence.Result) != 2 || evidence.Result[0] != 1 || evidence.Result[1] != 0 {
		return evidence, fmt.Errorf("WAITAOF returned %v, want [1 0]", evidence.Result)
	}
	id, err := conn.ClientID(ctx).Result()
	if err != nil {
		return evidence, err
	}
	if id != evidence.ConnectionID {
		return evidence, fmt.Errorf("Redis connection changed during WAITAOF: %d to %d", evidence.ConnectionID, id)
	}
	evidence.SyncConfirmedAt = time.Now().UTC()
	return evidence, nil
}

func rawRedisPing(conn net.Conn) error {
	if err := conn.SetDeadline(time.Now().Add(600 * time.Millisecond)); err != nil {
		return err
	}
	const ping = "*1\r\n$4\r\nPING\r\n"
	if n, err := io.WriteString(conn, ping); err != nil {
		return fmt.Errorf("write PING (%d bytes): %w", n, err)
	} else if n != len(ping) {
		return io.ErrShortWrite
	}
	reply, err := readFrame(bufio.NewReader(conn))
	if err != nil {
		return fmt.Errorf("read PING: %w", err)
	}
	if string(reply.raw) != "+PONG\r\n" {
		return fmt.Errorf("PING reply=%q", reply.raw)
	}
	return nil
}

func dialRestartRedis(ctx context.Context, address string) (net.Conn, error) {
	return (&net.Dialer{Timeout: 600 * time.Millisecond}).DialContext(ctx, "tcp4", address)
}

func pingRestartRedis(ctx context.Context, address string) error {
	conn, err := dialRestartRedis(ctx, address)
	if err != nil {
		return err
	}
	defer conn.Close()
	return rawRedisPing(conn)
}

func waitRestartRedis(ctx context.Context, address string) (time.Time, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		err := pingRestartRedis(ctx, address)
		if err == nil {
			return time.Now(), nil
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return time.Time{}, errors.Join(ctx.Err(), err)
		}
	}
}
