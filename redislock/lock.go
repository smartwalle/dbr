// Package redislock 提供基于 Redis 的分布式锁。
//
// 锁把只允许一个实例同时执行的临界区串行化：抢不到锁的实例要么等待，要么直接失败，
// 业务代码里不再需要自己判断"这一步是不是我做的"。
//
// 典型用法：
//
//	mutex, err := locker.Lock(ctx, "project:teacher:13800138000")
//	if err != nil {
//		return err
//	}
//	defer mutex.Unlock(ctx)
//
//	// 临界区
//
// 锁的特性：
//
//  1. 锁是租约：获取后最多持有 Lease 时长（默认 10 秒），到期后锁自动释放，
//     持有者崩溃不会永久占锁。业务执行时间超过租约而没有续期时，锁会失效，
//     别的实例会进临界区，长任务必须续期。
//     后台续期要求租约不小于 5 秒：续期是一次网络往返，租约太短的话，
//     续期还在路上锁就已经过期了。
//  2. 锁只保证互斥，不是事务：它不能替代数据库的事务和锁序治理。
//  3. 锁不是强一致的：Redis 的主从复制是异步的，主节点故障切换时可能丢锁，
//     关键业务仍然要靠幂等和唯一性约束兜底。
//  4. 锁不可重入：同一把锁不能重复获取，重复获取会一直等到超时。
//  5. 拿不到就是拿不到：Redis 不可用时加锁直接失败，不会返回一把"假锁"。
//
// 长任务的做法：
//
//	mutex, err := locker.Lock(ctx, key, redislock.WithLease(30*time.Second))
//	if err != nil {
//		return err
//	}
//	defer mutex.Unlock(ctx)
//
//	// 后台续期，锁到期前会自动延长；返回的 channel 在后台续租停止时关闭。
//	done, err := mutex.KeepAlive(ctx)
//	if err != nil {
//		return err
//	}
//
//	// 关键步骤之间用 Renew 做心跳：Renew 报错说明锁已经不属于自己了，必须放弃临界区。
//	if err = mutex.Renew(ctx); err != nil {
//		return err
//	}
//
//	// 还要监听 done：没有主动停止续租而 done 被关闭，说明续租失败，必须立即停止临界区。
//	select {
//	case <-done:
//		return
//	default:
//	}
//
// 部署注意事项：
//
//   - 锁的 key 不能被 Redis 的内存淘汰策略淘汰：带 TTL 的 key 会被 volatile-* 和 allkeys-*
//     策略淘汰，锁被淘汰就等于凭空消失，互斥失效。存锁的实例要用 noeviction。
//   - 租约要明显大于 Redis 的往返时间，否则一次续期还没回来，锁就已经过期了。
//     Redis 跨机房时往返通常在几十毫秒以上，同机房也可能到几毫秒到几十毫秒。
//   - 加锁的响应丢失时，Redis 里可能留下一把没人持有的锁，它会占用锁直到租约到期。
//   - 本包依赖 EVAL / EVALSHA 命令，实例上禁用这两个命令时本包无法工作。
package redislock

import (
	"context"
	"errors"
	"math/rand/v2"
	"strings"
	"time"

	"uuid"

	"github.com/smartwalle/dbr"

	"github.com/smartwalle/dbr/redislock/internal"
)

var (
	// ErrLockFailed 表示获取锁失败。
	// 常见原因：锁已被其它持有者持有，或者在超时时间内一直没有获取成功。
	ErrLockFailed = errors.New("redislock: failed to acquire lock")

	// ErrLockNotHeld 表示当前没有持有锁，无法释放或续约。
	// 常见原因：锁的租约已经过期，或者已经释放过。
	ErrLockNotHeld = errors.New("redislock: lock not held")

	// ErrLockLeaseTooShort 表示锁的租约时长太短，不满足后台续期的最小要求。
	// 后台续期要求租约时长大于等于 5 秒。
	ErrLockLeaseTooShort = errors.New("redislock: lock lease too short")

	// ErrKeepAliveStarted 表示后台续租已经成功启动过，不能重复启动。
	ErrKeepAliveStarted = errors.New("redislock: keepalive already started")

	// ErrInvalidKey 表示传入的锁名字不合法。
	// 常见原因：锁名字为空，或者只有空白字符。
	ErrInvalidKey = errors.New("redislock: invalid key")
)

const (
	// defaultLease 是锁的默认租约时长。
	// 默认值满足后台续期的时长要求，可以直接调用 KeepAlive。
	// 租约要明显大于 Redis 的往返时间，否则一次续期还没回来锁就已经过期了。
	defaultLease = 10 * time.Second

	// defaultTimeout 是获取锁的默认最长等待时间。
	// 超过这个时间还没有拿到锁就返回 ErrLockFailed。
	defaultTimeout = 5 * time.Second

	// defaultRetryDelay 是获取锁失败后的默认重试间隔。
	// 实际间隔会在它的一半到它之间抖动。
	defaultRetryDelay = 50 * time.Millisecond

	// defaultKeepAliveMinLease 是启用后台续租要求的最小租约时长。
	// 租约小于它时调用 KeepAlive 返回 ErrLockLeaseTooShort。
	// 这个下限不是随便定的：续期是一次网络往返，租约必须明显长于一次往返，
	// 否则续期还在路上锁就已经过期，后台续租反而制造了一种"我以为还持有"的假象。
	defaultKeepAliveMinLease = 5 * time.Second

	// defaultKeepAliveMinDelay 是后台续租的最小间隔，
	// 实际间隔取租约时长的三分之一和它的较大值。
	defaultKeepAliveMinDelay = defaultKeepAliveMinLease / 3
)

// Options 定义一次加锁的租约时长和等待策略。
type Options struct {
	// Lease 锁的租约时长，也就是获取后最多能持有的时间，默认 10 秒。
	// 租约到期锁会自动释放，持有者崩溃时不会永久占锁。
	// 租约要明显大于 Redis 的往返时间，否则一次续期还没回来锁就已经过期了。
	// 租约小于 5 秒时不能开启后台续期，调用 KeepAlive 返回 ErrLockLeaseTooShort。
	Lease time.Duration

	// Timeout 获取锁的最长等待时间，默认 5 秒。
	// 超过这个时间还没有拿到锁就返回 ErrLockFailed，
	// 小于等于 0 表示只尝试一次，不等待。
	// TryLock 不等待，这个选项对它没有意义。
	Timeout time.Duration

	// RetryDelay 获取锁失败后的重试间隔，默认 20 毫秒。
	// 实际间隔会在它的一半到它之间抖动，
	// 避免等待同一把锁的实例整齐地同时打 Redis。
	RetryDelay time.Duration
}

// Option 修改一次加锁的配置。
type Option func(*Options)

// WithLease 设置锁的租约时长，默认 10 秒。
// 小于 1 毫秒的值按默认租约处理。
// 租约小于 5 秒时不能开启后台续期。
func WithLease(lease time.Duration) Option {
	return func(opts *Options) {
		if lease < time.Millisecond {
			lease = defaultLease
		}
		opts.Lease = lease
	}
}

// WithRetryDelay 设置获取锁失败后的重试间隔，默认 20 毫秒。
// 小于 1 毫秒的值按默认间隔处理。
// 实际间隔会在它的一半到它之间抖动。
func WithRetryDelay(delay time.Duration) Option {
	return func(opts *Options) {
		if delay < time.Millisecond {
			delay = defaultRetryDelay
		}
		opts.RetryDelay = delay
	}
}

// WithTimeout 设置获取锁的最长等待时间，也就是 Lock 方法的最大等待时间。
// 小于等于 0 时获取锁只尝试一次，不会等待。
// TryLock 不等待，这个选项对它没有意义。
func WithTimeout(timeout time.Duration) Option {
	return func(opts *Options) {
		opts.Timeout = timeout
	}
}

// defaultOptions 返回默认选项。
func defaultOptions() *Options {
	return &Options{
		Lease:      defaultLease,
		Timeout:    defaultTimeout,
		RetryDelay: defaultRetryDelay,
	}
}

// Locker 是分布式锁的入口，负责发起加锁。
//
// 一个 Locker 可以管理多个锁，每个锁用各自的锁名字获取。
// Locker 自身不持有任何状态，可以并发使用。
type Locker struct {
	client dbr.Client
}

// New 创建分布式锁。
//
// 锁的配置属于每一次加锁，调用 Lock 和 TryLock 时按需传入。
func New(client dbr.Client) *Locker {
	return &Locker{
		client: client,
	}
}

// Lock 获取锁，最多等待 Timeout。
//
// 等待期间轮询重试。抢到锁返回锁的持有者，调用方必须调用 Unlock 释放。
//
// 等不到锁返回 ErrLockFailed，调用方 context 取消或超时返回 context 的错误，
// Redis 出错返回 Redis 的错误。
func (l *Locker) Lock(ctx context.Context, key string, opts ...Option) (*Mutex, error) {
	var lockKey, err = newLockKey(key)
	if err != nil {
		return nil, err
	}
	var options = mergeOptions(opts...)

	// 没有设置"获取锁超时时间"，则只尝试一次。
	if options.Timeout <= 0 {
		return l.tryLock(ctx, lockKey, options)
	}

	var acquireCtx, acquireCancel = context.WithTimeout(ctx, options.Timeout)
	defer acquireCancel()

	var timer = time.NewTimer(options.RetryDelay)
	defer timer.Stop()

	var mutex *Mutex
	for {
		// 先看还能不能继续等：调用方取消了，或者等待预算到点了，
		// 都不用再发一次注定失败的请求。
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if errors.Is(acquireCtx.Err(), context.DeadlineExceeded) {
			return nil, ErrLockFailed
		}

		mutex, err = l.tryLock(acquireCtx, lockKey, options)
		if err == nil {
			// 申请期间调用方取消了：Redis 里可能已经把锁发出来了，
			// 而调用方已经不要这把锁了。直接丢掉的话，它会一直占着锁
			// 直到租约到期，先还回去再报错。
			if ctxErr := ctx.Err(); ctxErr != nil {
				_ = mutex.Unlock(ctx)
				return nil, ctxErr
			}
			return mutex, nil
		}
		if !errors.Is(err, ErrLockFailed) {
			// 调用方取消等待：返回 context 的错误。
			// 这里必须用独立的变量：直接写进 err 会把下面的 Redis 错误覆盖掉，
			// Redis 故障时就会返回"没拿到锁，也没出错误"，调用方拿到一把空锁。
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			// 等待时间到了：返回 ErrLockFailed。
			if errors.Is(acquireCtx.Err(), context.DeadlineExceeded) {
				return nil, ErrLockFailed
			}
			// Redis 出错：原样返回给调用方。
			return nil, err
		}

		select {
		case <-timer.C:
			// 重试间隔带抖动：等待同一把锁的实例不会整齐地同时打 Redis。
			timer.Reset(nextWait(options.RetryDelay))
		case <-acquireCtx.Done():
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			return nil, ErrLockFailed
		}
	}
}

// TryLock 尝试获取锁，拿不到立刻返回，不做任何等待。
//
// 锁已被别人持有时返回 ErrLockFailed。
// Timeout 对它没有意义：TryLock 永远只尝试一次。
func (l *Locker) TryLock(ctx context.Context, key string, opts ...Option) (*Mutex, error) {
	var lockKey, err = newLockKey(key)
	if err != nil {
		return nil, err
	}

	return l.tryLock(ctx, lockKey, mergeOptions(opts...))
}

// tryLock 用 token 尝试获取锁。
//
// 拿到锁返回锁的持有者，锁已被别人持有返回 ErrLockFailed。
func (l *Locker) tryLock(ctx context.Context, lockKey string, options *Options) (*Mutex, error) {
	var token = uuid.New().String()

	acquired, err := l.client.RunScript(ctx, internal.AcquireScript,
		[]string{lockKey}, token, options.Lease.Milliseconds()).Int()
	if err != nil {
		return nil, err
	}
	if acquired != 1 {
		return nil, ErrLockFailed
	}

	return &Mutex{
		client: l.client,
		key:    lockKey,
		token:  token,
		lease:  options.Lease,
		locked: true,
	}, nil
}

// nextWait 返回下一次尝试之前的等待时长，在轮询间隔的一半到间隔本身之间抖动。
func nextWait(delay time.Duration) time.Duration {
	var half = delay / 2
	if half <= 0 {
		return delay
	}
	return half + time.Duration(rand.Int64N(int64(half)))
}

// mergeOptions 合并选项：在默认值的基础上应用调用时传入的选项。
func mergeOptions(opts ...Option) *Options {
	var options = defaultOptions()
	for _, opt := range opts {
		if opt != nil {
			opt(options)
		}
	}
	return options
}

// newLockKey 校验锁名字，返回这把锁在 Redis 里的 key。
//
// 锁名字为空或者只有空白字符时返回 ErrInvalidKey。
func newLockKey(name string) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return "", ErrInvalidKey
	}
	return internal.LockKey(name), nil
}
