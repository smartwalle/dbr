// Package redisqueue 提供基于 Redis Streams 的消息队列。
//
// Producer 是无状态的发布入口，Publish 时传入队列名；Consumer 绑定一个队列：
//   - 多个消费者竞争消费，每条消息只投递给其中一个；
//   - 一个 Stream 只能由 redisqueue 的这一个消费组消费；不要给同一个 Stream 再建其它消费组，
//     也不要直接用 XREADGROUP 读取：Ack 会 XDEL，其它消费者还没读的消息会被删掉；
//   - Publish 用 XADD 写入；Receive 用 XREADGROUP BLOCK 读新消息；
//   - 处理成功后必须调用 Message.Ack。Ack 在一个 Lua 里校验 XPENDING 的 delivery count 与
//     Message.Attempts 一致后执行 XACK 和 XDEL：把消息从 pending 列表（PEL）移除并从 Stream 删除。
//     未 Ack 的消息留在 PEL，空闲超过 IdleTimeout 后会被 XAUTOCLAIM 转给其它消费者重新投递，
//     超过 MaxAttempts 进死信 Stream。
//
// 投递语义是 at-least-once：消费者崩溃、处理超时、Ack 失败都可能让同一条消息被重复投递，
// 处理方必须幂等。
//
// 典型用法：
//
//	producer := redisqueue.NewProducer(client)
//	id, err := producer.Publish(ctx, "order", body)
//
//	consumer := redisqueue.NewConsumer(client, "order")
//	msg, err := consumer.Receive(ctx)
//	if err != nil {
//		return err
//	}
//	if err = handle(ctx, msg); err != nil {
//		_ = msg.Nack(ctx)
//		return err
//	}
//	return msg.Ack(ctx)
package redisqueue

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/smartwalle/dbr/redisqueue/internal"
)

var (
	// ErrInvalidQueue 表示队列名为空。
	ErrInvalidQueue = errors.New("redisqueue: invalid queue")

	// ErrInvalidConsumer 表示消费者名称为空。
	ErrInvalidConsumer = errors.New("redisqueue: invalid consumer")

	// ErrMessageStale 表示消息已被 XAUTOCLAIM 重新认领，本次 Ack 的投递已过期。
	ErrMessageStale = errors.New("redisqueue: message stale")
)

const (
	// defaultGroup 是 Consumer 内部使用的消费组名。
	defaultGroup = "default"

	// defaultConsumer 是 Consumer 的默认消费者名称。
	defaultConsumer = "default"

	// defaultIdleTimeout 是 pending 消息被重新认领前的空闲时间阈值。
	// 它必须大于业务处理的最长耗时：消息还在处理但空闲超过 IdleTimeout 时，别的消费者会把它领走重投。
	defaultIdleTimeout = 30 * time.Second

	// defaultMaxAttempts 是消息的最大投递次数，包含首次投递，超过后进入死信 Stream。
	defaultMaxAttempts = 3

	// defaultBlockTimeout 是每轮 XREADGROUP BLOCK 的默认最长等待时间。
	// 到时间没有消息就返回，Receive 会先重新 XAUTOCLAIM 再继续等。
	defaultBlockTimeout = 5 * time.Second
)

// Options 定义 Consumer 的等待和重投策略。
type Options struct {
	// Consumer 是队列内的消费者名称，默认 default。
	Consumer string

	// IdleTimeout 是 pending 消息可以被 XAUTOCLAIM 重新认领前的空闲时间阈值，默认 30 秒，下限 5 秒。
	// 必须大于业务处理的最长耗时，否则还在处理的消息会被别的消费者领走重复处理。
	IdleTimeout time.Duration

	// MaxAttempts 是消息的最大投递次数，默认 3，包含首次投递。
	// 投递次数超过它的消息写入死信 Stream。小于等于 0 表示不限制。
	MaxAttempts int

	// BlockTimeout 是每轮 XREADGROUP BLOCK 的最长等待时间，默认 5 秒。
	BlockTimeout time.Duration
}

// Option 修改 Consumer 的配置。
type Option func(*Options)

// WithConsumer 设置队列内的消费者名称。
func WithConsumer(consumer string) Option {
	return func(opts *Options) {
		opts.Consumer = consumer
	}
}

// WithIdleTimeout 设置 pending 消息被重新认领前的空闲时间阈值，默认 30 秒，下限 5 秒。
// 必须大于业务处理的最长耗时，否则还在处理的消息会被别的消费者领走重复处理。
func WithIdleTimeout(idleTimeout time.Duration) Option {
	return func(opts *Options) {
		if idleTimeout > 0 {
			if idleTimeout < 5*time.Second {
				idleTimeout = 5 * time.Second
			}
			opts.IdleTimeout = idleTimeout
		}
	}
}

// WithMaxAttempts 设置消息的最大投递次数，默认 3。
// 小于等于 0 表示不限制。
func WithMaxAttempts(attempts int) Option {
	return func(opts *Options) {
		opts.MaxAttempts = attempts
	}
}

// WithBlockTimeout 设置阻塞读的最长等待时间，默认 5 秒。
func WithBlockTimeout(timeout time.Duration) Option {
	return func(opts *Options) {
		if timeout > 0 {
			opts.BlockTimeout = timeout
		}
	}
}

// Consumer 是一个 Stream 队列的消费入口，绑定一个队列。
//
// 同一个 name 的多个 Consumer 共享同一个 Stream。consumer 默认是 default，所有实例共用一个 consumer 记录；
// 需要区分实例时用 WithConsumer 设置不同的消费者名称。
type Consumer struct {
	client Client

	// name 是队列名，streamKey 是它在 Redis 里的 Stream key，
	// deadKey 是超过 MaxAttempts 的消息写入的死信 Stream key。
	name      string
	streamKey string
	deadKey   string

	consumer string

	// idleTimeout 是 pending 消息可被 XAUTOCLAIM 重新认领的空闲时间阈值。
	// maxAttempts 是最大投递次数（含首次投递），<=0 不限制。
	// blockTimeout 是每轮 XREADGROUP BLOCK 的最长等待时间。
	idleTimeout  time.Duration
	maxAttempts  int
	blockTimeout time.Duration

	// mu 保护 groupReady 的初始化：并发 Receive 时只让一个调用执行 XGROUP CREATE。
	// groupReady 的读走 atomic.Bool 快路径，避免每次 Receive 都抢锁。
	mu         sync.Mutex
	groupReady atomic.Bool

	// claimMu 保护 claimCursor：XAUTOCLAIM 返回的 cursor 保存在 Consumer 上，下一次 claimPending
	// 接着上次的位置扫，不从头重扫整个 PEL。
	claimMu     sync.Mutex
	claimCursor string
}

// NewConsumer 创建队列消费入口。name 是队列名。
//
// name 为空时 Receive 返回 ErrInvalidQueue。
// consumer 默认是 default；需要区分实例时用 WithConsumer 设置不同的消费者名称。
func NewConsumer(client Client, name string, opts ...Option) *Consumer {
	name = strings.TrimSpace(name)

	var options = Options{
		Consumer:     defaultConsumer,
		IdleTimeout:  defaultIdleTimeout,
		MaxAttempts:  defaultMaxAttempts,
		BlockTimeout: defaultBlockTimeout,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&options)
		}
	}

	return &Consumer{
		client:       client,
		name:         name,
		streamKey:    internal.StreamKey(name),
		deadKey:      internal.DeadKey(name),
		consumer:     strings.TrimSpace(options.Consumer),
		idleTimeout:  options.IdleTimeout,
		maxAttempts:  options.MaxAttempts,
		blockTimeout: options.BlockTimeout,
	}
}

// Receive 等待并领取一条消息。
//
// 每轮顺序：
//  1. 先 claimPending：XAUTOCLAIM 领取空闲超过 IdleTimeout 的 pending 消息；没有可领的继续；
//  2. 再 XREADGROUP BLOCK 读一条新消息（最多等 BlockTimeout）；
//  3. 都没有就回到第 1 步，直到 ctx 结束。
//
// 返回的消息必须调用 Ack（成功）或 Nack（失败）；不 Ack 的话消息留在 PEL，
// 过了 IdleTimeout 会被 XAUTOCLAIM 重新投递。ctx 取消返回 ctx 的错误。
func (q *Consumer) Receive(ctx context.Context) (*Message, error) {
	if err := q.validate(); err != nil {
		return nil, err
	}
	if err := q.ensureGroup(ctx); err != nil {
		return nil, err
	}

	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		message, err := q.claimPending(ctx)
		if err != nil {
			return nil, err
		}
		if message != nil {
			// 等待 Redis 返回期间 ctx 可能已取消，此时不要把消息交给调用方。
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			return message, nil
		}

		messages, err := q.client.XReadGroup(ctx, q.streamKey, defaultGroup, q.consumer, q.blockTimeout)
		if err != nil {
			return nil, err
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		for i := range messages {
			message = &messages[i]
			message.client = q.client
			message.streamKey = q.streamKey
			if message.Attempts == 0 {
				message.Attempts = 1
			}
			return message, nil
		}
	}
}

// claimPending 尝试领一条空闲超过 IdleTimeout 的 pending 消息。
//
// 消费者崩溃或处理失败（没 Ack）的消息会留在 pending 列表（PEL）里。XAUTOCLAIM 会把
// 空闲超过 IdleTimeout 的消息转给当前消费者重新处理。XPENDING 的 delivery count
// 从 1 开始，每次重新认领会 +1，这就是 Message.Attempts：允许投递到 MaxAttempts，
// 超过（第 MaxAttempts+1 次）的转死信，然后继续找下一条；没有可领的返回 nil, nil。
// XAUTOCLAIM 的 cursor 保存在 Consumer 上，下一次调用接着上次的位置扫，不从头重扫 PEL。
func (q *Consumer) claimPending(ctx context.Context) (*Message, error) {
	q.claimMu.Lock()
	defer q.claimMu.Unlock()

	for {
		var cursor = q.claimCursor
		if cursor == "" {
			cursor = "0-0"
		}
		values, err := q.client.RunScript(ctx, internal.AutoClaimScript,
			[]string{q.streamKey}, defaultGroup, q.consumer, q.idleTimeout.Milliseconds(), cursor).Slice()
		if err != nil {
			return nil, err
		}
		if len(values) == 0 {
			return nil, fmt.Errorf("redisqueue: invalid claim result")
		}
		var nextCursor = scriptString(values[0])
		if nextCursor == "" {
			return nil, fmt.Errorf("redisqueue: invalid claim cursor")
		}
		messages, err := q.parseMessages(values[1:])
		if err != nil {
			return nil, err
		}
		q.claimCursor = nextCursor
		if len(messages) == 0 {
			if nextCursor == "0-0" {
				return nil, nil
			}
			continue
		}
		for _, message := range messages {
			if q.maxAttempts > 0 && message.Attempts > int64(q.maxAttempts) {
				if err = q.deadLetter(ctx, message); err != nil {
					return nil, err
				}
				continue
			}
			return message, nil
		}
	}
}

// ensureGroup 幂等创建内部使用的消费组，消费起点是 0（新组会读到 Stream 里已有的全部消息）。
//
// XGROUP CREATE ... MKSTREAM 会在 Stream 不存在时一起创建；group 已存在时的 BUSYGROUP
// 错误由 CreateGroupScript 吞掉返回 0。成功后在进程内缓存 groupReady，之后 Receive
// 走 atomic.Bool 快路径，不再访问 Redis。
func (q *Consumer) ensureGroup(ctx context.Context) error {
	if q.groupReady.Load() {
		return nil
	}

	q.mu.Lock()
	defer q.mu.Unlock()
	if q.groupReady.Load() {
		return nil
	}

	if _, err := q.client.RunScript(ctx, internal.CreateGroupScript, []string{q.streamKey}, defaultGroup).Int(); err != nil {
		return err
	}

	q.groupReady.Store(true)
	return nil
}

// deadLetter 把消息写入死信 Stream，并从 pending 列表和主 Stream 中移除。
//
// 死信条目带 body、original_id、attempts 三个字段。写入死信和 XACK 在同一个 Lua 里完成：
// 不会出现死信写了但主 Stream 还留 pending，或者反过来消息丢了的中间状态。
func (q *Consumer) deadLetter(ctx context.Context, message *Message) error {
	_, err := q.client.RunScript(ctx, internal.DeadLetterScript,
		[]string{q.streamKey, q.deadKey}, defaultGroup, message.Id, string(message.Body), message.Attempts).Int()
	return err
}

// validate 校验队列配置；name/consumer 为空都直接返回对应的 Err。
func (q *Consumer) validate() error {
	if q.name == "" {
		return ErrInvalidQueue
	}
	if strings.TrimSpace(q.consumer) == "" {
		return ErrInvalidConsumer
	}
	return nil
}

// parseMessages 解析脚本返回的扁平数组：每条消息 id、body、attempts 三个元素。
// 解析出来的 Message 会带上 Ack 需要的 client/streamKey，调用方不用自己构造。
func (q *Consumer) parseMessages(values []any) ([]*Message, error) {
	if len(values)%3 != 0 {
		return nil, fmt.Errorf("redisqueue: invalid message result length %d", len(values))
	}
	var messages = make([]*Message, 0, len(values)/3)
	for i := 0; i < len(values); i += 3 {
		attempts, ok := scriptInt64(values[i+2])
		if !ok {
			return nil, fmt.Errorf("redisqueue: invalid attempts value %v", values[i+2])
		}
		messages = append(messages, &Message{
			Id:        scriptString(values[i]),
			Body:      []byte(scriptString(values[i+1])),
			Attempts:  attempts,
			client:    q.client,
			streamKey: q.streamKey,
		})
	}
	return messages, nil
}

func scriptString(value any) string {
	switch raw := value.(type) {
	case string:
		return raw
	case []byte:
		return string(raw)
	case nil:
		return ""
	default:
		return fmt.Sprint(raw)
	}
}

func scriptInt64(value any) (int64, bool) {
	switch raw := value.(type) {
	case int64:
		return raw, true
	case int:
		return int64(raw), true
	case string:
		n, err := strconv.ParseInt(raw, 10, 64)
		return n, err == nil
	default:
		return 0, false
	}
}
