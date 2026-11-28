//go:build integration

package taskq

import (
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wang-kang-tuoinai/TaskHarbor/internal/redisstore"
)

func TestReclaimTCPTransientFailureAdvancesToNextQueue(t *testing.T) {
	const interval = 2 * time.Second
	const minDelay = interval * 4 / 5
	const maxDelay = interval * 6 / 5
	type scan struct {
		source string
		at     time.Time
	}
	scans := make(chan scan, 10)
	var calls atomic.Int32
	addr := serveClaimTCP(t, func(_ int, args []string) string {
		if isClaimTCPCommand(args) {
			return "*0\r\n"
		}
		if !strings.EqualFold(args[0], "evalsha") && !strings.EqualFold(args[0], "eval") {
			return claimTCPDefaultReply(args)
		}
		call := calls.Add(1)
		if call <= int32(cap(scans)) {
			scans <- scan{args[3], time.Now()}
		}
		if call == 1 {
			return "" // TCP 连接保持打开，让真实 socket 读超时。
		}
		if call == 5 {
			return "-TASKQ_RECLAIM_INCONSISTENT test candidate\r\n"
		}
		return ":100\r\n"
	})
	rdb := claimTCPClient(t, addr, 200*time.Millisecond, time.Second)
	s := startClaimServer(t, rdb, unexpectedClaimHandler(t), WithQueues("mail", "sms"), WithReclaimInterval(interval))
	wantSources := []string{"taskq:mail:lease", "taskq:sms:lease", "taskq:sms:retry", "taskq:mail:lease", "taskq:mail:retry"}
	var prior time.Time
	for i, source := range wantSources {
		got := awaitClaimSignal(t, scans, 3*time.Second)
		if got.source != source {
			t.Fatalf("Reclaim request %d reached %q, want %q", i, got.source, source)
		}
		delay := got.at.Sub(prior)
		switch i {
		case 1:
			if delay >= minDelay {
				t.Fatalf("next queue reached after %v, want it in the same round after the timeout", delay)
			}
		case 3:
			if delay < minDelay {
				t.Fatalf("next reclaim round started after only %v", delay)
			}
		}
		prior = got.at
	}
	err := awaitClaimSignal(t, s.Errors(), time.Second)
	if !errors.Is(err, redisstore.ErrReclaimInconsistent) || !strings.Contains(err.Error(), "schedule retries") || !strings.Contains(err.Error(), `queue "mail"`) {
		t.Fatalf("unexpected fatal error: %v", err)
	}
	// 保持实例在线，观察本轮剩余队列和下一轮都没有 Reclaim 请求。
	select {
	case got := <-scans:
		t.Fatalf("Reclaim scanned %q after the fatal response", got.source)
	case <-time.After(maxDelay + time.Second):
	}
	shutdownClaimServer(t, s)
	if got := calls.Load(); got != int32(len(wantSources)) {
		t.Fatalf("Reclaim sent %d requests, want %d through the fatal response", got, len(wantSources))
	}
}
