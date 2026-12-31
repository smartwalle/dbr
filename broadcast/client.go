package broadcast

import "context"

// Client 是 broadcast 依赖的 Redis 客户端能力。
type Client interface {
	// Publish 向 channel 发布 message，返回 Redis 报告的接收订阅者数量。
	Publish(ctx context.Context, channel string, message []byte) (int64, error)

	// Subscribe 订阅 channel，成功返回时订阅已经建立。
	// 底层客户端负责断线重连并重新订阅，断线期间的消息不补。
	Subscribe(ctx context.Context, channel string) (Subscription, error)
}

// Subscription 是 Subscribe 返回的订阅。
type Subscription interface {
	// Receive 阻塞等待下一条消息；ctx 取消返回 ctx 的错误，并关闭订阅。
	Receive(ctx context.Context) (*Message, error)

	// Close 关闭订阅；Close 之后 Receive 返回 ErrSubscriptionClosed。
	// Close 必须能打断正在阻塞的 Receive。
	Close() error
}

// Message 是收到的一条广播消息。
type Message struct {
	// Channel 是调用方传入的 channel，不含内部前缀。
	Channel string

	// Payload 是消息内容。
	Payload []byte
}
