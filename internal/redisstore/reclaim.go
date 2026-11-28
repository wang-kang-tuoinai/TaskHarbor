package redisstore

import (
	"context"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"
)

const reclaimBatchLimit = 100

var (
	// ErrReclaimInconsistent 表示当前批次写前校验失败，脚本未写入。
	ErrReclaimInconsistent = errors.New("inconsistent reclaim batch")
	// ErrReclaimResponse 表示响应非法，本次迁移结果未知。
	ErrReclaimResponse = errors.New("invalid reclaim response")
)

// ReclaimLeases 原子回收指定队列的一批到期租约；nil 也可能表示空批次。
// 调用方禁用透明重试；仅明确 NOSCRIPT 允许脚本缓存回退。
func ReclaimLeases(ctx context.Context, rdb *redis.Client, queue string) error {
	prefix := "taskq:" + queue + ":"
	return runReclaim(ctx, rdb, reclaimLeasesScript, "reclaim leases", queue,
		[]string{prefix + "lease", prefix + "active", prefix + "retry"})
}

// ScheduleRetries 原子调度指定队列的一批到期重试；nil 也可能表示空批次。
// 调用方禁用透明重试；仅明确 NOSCRIPT 允许脚本缓存回退。
func ScheduleRetries(ctx context.Context, rdb *redis.Client, queue string) error {
	prefix := "taskq:" + queue + ":"
	return runReclaim(ctx, rdb, scheduleRetriesScript, "schedule retries", queue,
		[]string{prefix + "retry", prefix + "active", prefix + "lease", prefix + "pending"})
}

func runReclaim(ctx context.Context, rdb *redis.Client, script *redis.Script, phase, queue string, keys []string) error {
	if rdb == nil {
		return fmt.Errorf("%s for queue %q: Redis client is required", phase, queue)
	}
	if err := ValidateQueueName(queue); err != nil {
		return fmt.Errorf("%s for queue %q: %w", phase, queue, err)
	}
	response, err := script.Run(ctx, rdb, keys, reclaimBatchLimit, queue).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			err = fmt.Errorf("%w: %w", ErrReclaimResponse, err)
		} else if redis.HasErrorPrefix(err, "TASKQ_RECLAIM_INCONSISTENT") {
			err = fmt.Errorf("%w: %w", ErrReclaimInconsistent, err)
		}
		return fmt.Errorf("%s for queue %q: %w", phase, queue, err)
	}
	count, ok := response.(int64)
	if !ok || count < 0 || count > reclaimBatchLimit {
		return fmt.Errorf("%s for queue %q: %w: expected integer 0..%d", phase, queue, ErrReclaimResponse, reclaimBatchLimit)
	}
	return nil
}
