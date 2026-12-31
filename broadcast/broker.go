// Package broadcast 提供基于 Redis Pub/Sub 的 best-effort 广播。
//
// 一条消息会发给当前所有订阅者：订阅者离线、连接断开或处理失败时消息直接丢失。
// 本包不提供持久化、确认、重试、消费组或重放，不能当可靠消息队列使用。
//
// 典型用法：
//
//	broker := broadcast.New(client, "cache-invalidate")
//
//	sub, err := broker.Subscribe(ctx, "user")
//	if err != nil {
//		return err
//	}
//	defer sub.Close()
//
//	for {
//		message, err := sub.Receive(ctx)
//		if err != nil {
//			return err
//		}
//		handle(message.Channel, message.Payload)
//	}
//
//	_, err = broker.Publish(ctx, "user", []byte("refresh"))
package broadcast

import (
	"context"
	"errors"
	"strings"
	"sync"
)

var (
	// ErrInvalidChannel 表示传入的 channel 不合法。
	// 常见原因：channel 为空，或者只有空白字符。
	ErrInvalidChannel = errors.New("broadcast: invalid channel")

	// ErrSubscriptionClosed 表示订阅已经关闭。
	ErrSubscriptionClosed = errors.New("broadcast: subscription closed")
)

// Broker 是 Redis 广播的入口。
//
// name 是业务命名空间，用于区分同名的 channel；Broker 自身不持有可变状态，可以并发使用。
type Broker struct {
	client Client
	prefix string
}

// New 创建一个广播入口。name 是业务命名空间，实际 Redis channel 名为
// dbr:broadcast:<name>:<channel>。
func New(client Client, name string) *Broker {
	return &Broker{
		client: client,
		prefix: "dbr:broadcast:" + name + ":",
	}
}

// Publish 向 channel 发布一条消息，返回 Redis 报告的接收订阅者数量。
//
// 返回 0, nil 表示当前没有订阅者，消息已被丢弃，不是错误。
// 数量只表示 Redis 投递时的订阅者数，不表示订阅者已经处理。
func (b *Broker) Publish(ctx context.Context, channel string, message []byte) (int64, error) {
	var name, err = b.channelName(channel)
	if err != nil {
		return 0, err
	}
	return b.client.Publish(ctx, name, message)
}

// Subscribe 订阅 channel，等待 Redis 确认订阅成功后返回。
//
// 同一个 channel 的每个订阅者都会收到一份消息，不是竞争消费。
// 订阅的生命周期由返回的 Subscription.Close 控制，ctx 只用于建立订阅。
func (b *Broker) Subscribe(ctx context.Context, channel string) (Subscription, error) {
	var name, err = b.channelName(channel)
	if err != nil {
		return nil, err
	}

	var sub, subErr = b.client.Subscribe(ctx, name)
	if subErr != nil {
		return nil, subErr
	}
	return &boundSubscription{Subscription: sub, channel: strings.TrimPrefix(name, b.prefix)}, nil
}

// channelName 校验 channel 并返回它在 Redis 里的完整 channel 名。
func (b *Broker) channelName(channel string) (string, error) {
	channel = strings.TrimSpace(channel)
	if channel == "" {
		return "", ErrInvalidChannel
	}
	return b.prefix + channel, nil
}

// boundSubscription 包装内层订阅：把 Message.Channel 填回调用方传入的短 channel，
// 并统一 Close 后的错误。
type boundSubscription struct {
	Subscription

	channel string

	mu     sync.Mutex
	closed bool
}

// Receive 等到一条消息，并填上调用方传入的短 channel。
//
// ctx 取消时关闭当前订阅并返回 ctx 的错误。
func (s *boundSubscription) Receive(ctx context.Context) (*Message, error) {
	if s.Closed() {
		return nil, ErrSubscriptionClosed
	}
	if err := ctx.Err(); err != nil {
		_ = s.Close()
		return nil, err
	}

	// 底层 Receive 可能不响应 ctx 取消，用 Close 打断它的阻塞读。
	stop := context.AfterFunc(ctx, func() { _ = s.Close() })
	defer stop()

	var message, err = s.Subscription.Receive(ctx)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if s.Closed() {
			return nil, ErrSubscriptionClosed
		}
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}

	return &Message{
		Channel: s.channel,
		Payload: message.Payload,
	}, nil
}

// Close 关闭订阅，可以重复调用。
func (s *boundSubscription) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()

	return s.Subscription.Close()
}

// Closed 返回订阅是否已经关闭。
func (s *boundSubscription) Closed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}
