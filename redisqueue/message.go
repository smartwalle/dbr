package redisqueue

import (
	"context"

	"github.com/smartwalle/dbr/redisqueue/internal"
)

// Message 是从 Stream 收到的一条消息。它不是并发安全的，不要多个 goroutine 共用。
type Message struct {
	// Id 是 Redis Stream 的 message id，格式是 <毫秒时间>-<序号>。
	Id string

	// Body 是 Publish 时传入的消息内容。
	Body []byte

	// Attempts 是这条消息的投递次数，从 1 开始；被 XAUTOCLAIM 认领后会递增，Ack 用它判断本次投递是否仍有效。
	Attempts int64

	// client、streamKey 是 Ack 需要的最小上下文，不持有整个 Consumer。
	client    Client
	streamKey string

	// acked 记录本地是否已经确认过，避免重复发 XACK。
	acked bool
}

// Ack 确认消息处理成功，把消息从 pending 列表移除并从 Stream 删除。
//
// 如果消息在本次投递后又被 XAUTOCLAIM 重新认领（Attempts 已变化），返回 ErrMessageStale，不删除消息。
// Ack 是幂等的：重复调用，或消息已经不在 pending 列表，都返回 nil。
// Redis 出错时结果未知，可以重试。
func (m *Message) Ack(ctx context.Context) error {
	if m.acked {
		return nil
	}
	acked, err := m.client.RunScript(ctx, internal.AckScript, []string{m.streamKey}, defaultGroup, m.Id, m.Attempts).Int()
	if err != nil {
		return err
	}
	if acked < 0 {
		return ErrMessageStale
	}
	m.acked = true
	return nil
}

// Nack 表示消息处理失败。当前它不发 Redis 命令：消息不会被 Ack，留在 pending 列表里，
// 等超过 IdleTimeout 后由 XAUTOCLAIM 重新投递。ctx 参数只是为了和其它方法签名一致。
//
// 注：Redis 8.8+ 提供 XNACK（负面确认）命令，可以主动把 PEL 里的消息退回队列重新投递；
// 当前版本暂未接入 XNACK，只有 8.8+ 才支持。
func (m *Message) Nack(ctx context.Context) error {
	return nil
}
