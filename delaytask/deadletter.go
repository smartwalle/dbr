package delaytask

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/smartwalle/dbr/delaytask/internal"
)

// DeadMessages 返回死信队列中的消息，按失败时间从早到晚排列，最多 limit 条
// （limit 不大于 0 时取 100 条）。
//
// 死信消息的消息内容与投递次数都会保留，因此可以直接看到失败消息的内容；
// 但消息内容可能已被 PurgeDead 清理，此时该条消息的内容为空。
func (scheduler *Scheduler) DeadMessages(ctx context.Context, limit int) ([]*Message, error) {
	if err := scheduler.check(); err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 100
	}

	ctx, cancel := scheduler.commandContext(ctx)
	defer cancel()

	ids, err := scheduler.client.ZRange(ctx, scheduler.deadKey, 0, int64(limit-1)).Result()
	if err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return nil, nil
	}

	// 每条消息的内容和投递次数都在它自己的 key 上，一次 pipeline 取回所有消息的。
	pipe := scheduler.client.Pipeline()
	cmds := make([]*redis.SliceCmd, 0, len(ids))
	for _, id := range ids {
		cmds = append(cmds, pipe.HMGet(ctx, internal.MessageKey(scheduler.queue, id), "body", "attempts"))
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}

	messages := make([]*Message, 0, len(ids))
	for i, id := range ids {
		message := &Message{
			id:    id,
			queue: scheduler.queue,
		}
		// 消息可能已经被清理掉，这时取不到内容，按空内容展示。
		if values, err := cmds[i].Result(); err == nil && len(values) == 2 {
			message.body = stringValue(values[0])
			message.attempts = int(int64Value(values[1]))
		}
		messages = append(messages, message)
	}
	return messages, nil
}

// RetryDead 把死信消息重新放回待触发队列，投递次数重新计数。
// 返回 true 表示消息原本在死信队列中并已被重新投递；
// 返回 false 表示消息不在死信队列中。
//
// 重放的消息会立即重新参与投递，如果它再次失败会重新回到死信队列。
func (scheduler *Scheduler) RetryDead(ctx context.Context, id string) (bool, error) {
	if id == "" {
		return false, ErrInvalidMessage
	}
	if err := scheduler.check(); err != nil {
		return false, err
	}

	keys := []string{
		scheduler.deadKey,
		scheduler.scheduledKey,
	}

	ctx, cancel := scheduler.commandContext(ctx)
	defer cancel()

	value, err := internal.RetryDeadScript.Run(ctx, scheduler.client, keys, id, scheduler.msgKeyPrefix).Int()
	if err != nil {
		return false, err
	}
	return value == 1, nil
}

// PurgeDead 清理 before 之前进入死信队列的消息（连同消息内容与投递次数），返回清理的数量。
// limit 不大于 0 时最多清理 1000 条。
//
// 死信消息会一直占用 Redis 空间，生产环境应当定期调用它清理历史死信。
func (scheduler *Scheduler) PurgeDead(ctx context.Context, before time.Time, limit int) (int, error) {
	if err := scheduler.check(); err != nil {
		return 0, err
	}
	if limit <= 0 {
		limit = 1000
	}

	keys := []string{
		scheduler.deadKey,
	}

	ctx, cancel := scheduler.commandContext(ctx)
	defer cancel()

	return internal.PurgeDeadScript.Run(ctx, scheduler.client, keys, before.UnixMilli(), limit, scheduler.msgKeyPrefix).Int()
}
