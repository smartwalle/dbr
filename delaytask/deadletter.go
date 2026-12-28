package delaytask

import (
	"context"
	"time"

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

	raw, err := scheduler.client.RunScript(ctx, internal.DeadMessagesScript,
		[]string{scheduler.deadKey}, limit, scheduler.msgKeyPrefix).Slice()
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 {
		return nil, nil
	}

	messages := make([]*Message, 0, len(raw)/3)
	for i := 0; i+2 < len(raw); i += 3 {
		messages = append(messages, &Message{
			id:       stringValue(raw[i]),
			queue:    scheduler.queue,
			body:     stringValue(raw[i+1]),
			attempts: int(int64Value(raw[i+2])),
		})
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

	value, err := scheduler.client.RunScript(ctx, internal.RetryDeadScript, keys, id, scheduler.msgKeyPrefix).Int()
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

	return scheduler.client.RunScript(ctx, internal.PurgeDeadScript, keys, before.UnixMilli(), limit, scheduler.msgKeyPrefix).Int()
}
