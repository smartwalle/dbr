// Package semaphore 提供基于 Redis 的分布式信号量，用于限制跨实例的并发数量。
//
// 信号量限制的是同一时刻最多有多少个任务在执行，也就是并发深度，不是单位时间内的调用次数。
// 典型用法是保护一个下游资源：比如同时最多允许 20 个实例在调用某个第三方接口。
//
// 所有实例按信号量名字共用同一个许可集合，容量对所有实例生效。
// 容量只保存在 Redis 里一份：构造时传入的是初始容量，Redis 里还没有记录容量时写入一次，
// 之后只有 UpdateLimit 能改，所有实例看到的都是同一个容量。
// 共用同一个信号量的实例应该配相同的初始容量，先写入的实例决定实际生效的值。
// 记录的容量被绕过接口改坏时，申请许可会兜底成初始容量并写回 Redis，不会因此失败。
// 调小容量不会踢掉已经在跑的许可，这些许可跑完之后新的申请才会被放行。
//
// 典型用法：
//
//	permit, err := sem.Acquire(ctx, 5*time.Second)
//	if err != nil {
//		return err
//	}
//	defer permit.Release(ctx)
//
//	// 占用资源的临界区
//
// 许可带租约，用法上有两点：
//
//  1. 持有者正常结束时调用 Release，许可立即归还；
//  2. 持有者崩溃或任务卡死时不用处理，租约到期后许可被自动回收。
//
// 持有者还活着但租约过期时，许可会被别人拿走，并发数会短暂超过上限。
// 任务执行时间不确定时，要么把租约设得比任务最长执行时间更宽，
// 要么在执行期间定期调用 Renew 续租，
// 要么调用 KeepAlive 让它在后台自动续租。
//
// 租约到期时间用 Redis 服务端时间计算，不受实例之间时钟偏差影响。
//
// 注意：本包依赖 EVAL / EVALSHA 命令，实例上禁用这两个命令时本包无法工作。
package semaphore

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/smartwalle/dbr/semaphore/internal"
)

var (
	// ErrPermitUnavailable 表示当前拿不到许可，通常是容量已经被占满。
	ErrPermitUnavailable = errors.New("semaphore: permit unavailable")

	// ErrAcquireTimeout 表示在超时时间内没有等到许可。
	ErrAcquireTimeout = errors.New("semaphore: acquire timeout")

	// ErrPermitNotHeld 表示这份许可已经不属于当前持有者了。
	// 常见原因：租约已经过期，或者许可已经被释放过。
	ErrPermitNotHeld = errors.New("semaphore: permit not held")

	// ErrInvalidLimit 表示传入的容量不合法，容量必须大于 0。
	ErrInvalidLimit = errors.New("semaphore: limit must be positive")

	// ErrLeaseTooShort 表示租约时长太短，不满足后台续租的最小要求。
	// 后台续租要求 Lease 大于等于 5 秒。
	ErrLeaseTooShort = errors.New("semaphore: lease too short")
)

const (
	// defaultName 是信号量名字为空时使用的名字。
	defaultName = "default"

	// defaultLimit 是容量小于等于 0 时使用的容量。
	defaultLimit = 1

	// defaultLease 是许可的默认租约时长。
	defaultLease = 10 * time.Second

	// defaultRetryDelay 是等待许可时的默认轮询间隔。
	// 实际间隔会在它的一半到它之间抖动。
	defaultRetryDelay = 50 * time.Millisecond

	// defaultAcquireTimeout 是 Acquire 的默认最长等待时间，timeout 小于等于 0 时使用。
	defaultAcquireTimeout = 5 * time.Second

	// defaultKeepAliveMinLease 是启用后台续租要求的最小租约时长。
	// 租约小于它时调用 KeepAlive 返回 ErrLeaseTooShort。
	// 这个下限不是随便定的：续租是一次网络往返，租约必须明显长于一次往返，
	// 否则续租还在路上许可就已经过期，后台续租反而制造了一种"我以为还持有"的假象。
	defaultKeepAliveMinLease = 5 * time.Second

	// defaultKeepAliveMinDelay 是后台续租的最小间隔，
	// 实际间隔取租约时长的三分之一和它的较大值。
	defaultKeepAliveMinDelay = defaultKeepAliveMinLease / 3
)

// Options 定义信号量的容量、租约和等待策略。
type Options struct {
	// Limit 初始容量，也就是同一时刻最多允许多少个持有者，默认 1。
	// Redis 里还没有记录容量时它会被写入一次，之后只有 UpdateLimit 能改。
	Limit int

	// Lease 许可的租约时长。零值表示使用默认租约（10 秒）。
	// 租约要明显大于 Redis 的往返时间，否则一次续租还没回来许可就已经过期。
	// 租约小于 5 秒时不能开启后台续期，调用 KeepAlive 返回 ErrLeaseTooShort。
	Lease time.Duration

	// RetryDelay 等待许可时的轮询间隔，实际间隔会抖动。零值表示使用默认值（50 毫秒）。
	RetryDelay time.Duration
}

// Option 修改信号量的配置。
type Option func(*Options)

// WithLimit 设置初始容量，也就是同一时刻最多允许多少个持有者，默认 1。
// 小于 1 的值按 1 处理。
func WithLimit(limit int) Option {
	return func(opts *Options) {
		if limit < 1 {
			limit = 1
		}
		opts.Limit = limit
	}
}

// WithLease 设置许可的租约时长，默认 10 秒。
// 租约小于 5 秒时不能开启后台续租。
// 小于 1 毫秒的值按默认租约处理。
func WithLease(lease time.Duration) Option {
	return func(opts *Options) {
		if lease < time.Millisecond {
			lease = defaultLease
		}
		opts.Lease = lease
	}
}

// WithRetryDelay 设置等待许可时的轮询间隔，默认 50 毫秒。
// 小于 1 毫秒的值按默认间隔处理。
func WithRetryDelay(delay time.Duration) Option {
	return func(opts *Options) {
		if delay < time.Millisecond {
			delay = defaultRetryDelay
		}
		opts.RetryDelay = delay
	}
}

func defaultOptions() *Options {
	return &Options{
		Limit:      defaultLimit,
		Lease:      defaultLease,
		RetryDelay: defaultRetryDelay,
	}
}

// Semaphore 是分布式信号量。
type Semaphore struct {
	client   redis.UniversalClient
	key      string
	limitKey string
	opts     *Options
}

// New 创建一个分布式信号量。
//
// name 是信号量的名字，共用同一个信号量的实例必须传一样的名字，为空时使用默认名字。
// 初始容量用 WithLimit 设置，也就是同一时刻最多允许多少个持有者，默认是 1。
//
// 容量只保存在 Redis 里一份：Redis 里还没有记录容量时，初始容量会被写入一次并固定下来，
// 之后只有 UpdateLimit 能改，所有实例看到的都是同一个容量。
// 共用同一个信号量的实例应该配相同的初始容量，先写入的实例决定实际生效的值。
func New(client redis.UniversalClient, name string, opts ...Option) *Semaphore {
	options := defaultOptions()
	for _, opt := range opts {
		if opt != nil {
			opt(options)
		}
	}

	if name == "" {
		name = defaultName
	}

	return &Semaphore{
		client:   client,
		key:      internal.PermitsKey(name),
		limitKey: internal.LimitKey(name),
		opts:     options,
	}
}

// Acquire 获取一份许可，最多等待 timeout；timeout 小于等于 0 时使用默认等待时间（5 秒）。
// 等待期间轮询重试，间隔带抖动。
//
// 返回的 Permit 必须调用 Release 归还，租约到期前可以调用 Renew 续租。
//
// 等不到许可返回 ErrAcquireTimeout，调用方 context 取消或超时返回 context 的错误。
func (s *Semaphore) Acquire(ctx context.Context, timeout time.Duration) (*Permit, error) {
	if timeout <= 0 {
		timeout = defaultAcquireTimeout
	}

	// 等待预算同时约束 Redis 调用：超时之后不会再有请求发出去。
	var acquireCtx, acquireCancel = context.WithTimeout(ctx, timeout)
	defer acquireCancel()

	// 轮询期间复用同一个 timer。
	var timer = time.NewTimer(nextWait(s.opts.RetryDelay))
	defer timer.Stop()

	for {
		// 先看还能不能继续等：调用方取消了，或者等待预算到点了，
		// 都不用再发一次注定失败的请求。
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if errors.Is(acquireCtx.Err(), context.DeadlineExceeded) {
			return nil, ErrAcquireTimeout
		}

		permit, err := s.tryAcquire(acquireCtx)
		if err == nil {
			// 申请期间调用方取消了：Redis 里可能已经把许可发出来了，
			// 而调用方已经不要这份许可了。直接丢掉的话，它会一直占着名额
			// 直到租约到期，先还回去再报错。
			if ctxErr := ctx.Err(); ctxErr != nil {
				_ = permit.Release(ctx)
				return nil, ctxErr
			}
			return permit, nil
		}
		if !errors.Is(err, ErrPermitUnavailable) {
			// 调用方取消等待：返回 context 的错误。
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			// 等待时间到了：返回 ErrAcquireTimeout。
			if errors.Is(acquireCtx.Err(), context.DeadlineExceeded) {
				return nil, ErrAcquireTimeout
			}
			// Redis 出错：原样返回给调用方。
			return nil, err
		}

		select {
		case <-timer.C:
			// 重试间隔带抖动：等待同一份许可的实例不会整齐地同时打 Redis。
			timer.Reset(nextWait(s.opts.RetryDelay))
		case <-acquireCtx.Done():
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			return nil, ErrAcquireTimeout
		}
	}
}

// TryAcquire 尝试获取一份许可，拿不到立刻返回。
//
// 容量不足时返回 ErrPermitUnavailable，不做任何等待。
func (s *Semaphore) TryAcquire(ctx context.Context) (*Permit, error) {
	return s.tryAcquire(ctx)
}

// UpdateLimit 修改信号量的容量。
//
// 容量保存在 Redis 里，所有共用同一个信号量的实例立刻看到新值，不需要重启。
// 容量必须大于 0，小于等于 0 返回 ErrInvalidLimit。
//
// 调大容量立刻生效，下一次申请就能拿到许可。
// 调小容量不会踢掉已经在跑的许可：这些许可继续跑完，新的申请被挡到当前占用低于新容量为止。
func (s *Semaphore) UpdateLimit(ctx context.Context, limit int) error {
	if limit <= 0 {
		return ErrInvalidLimit
	}

	return s.client.Set(ctx, s.limitKey, limit, 0).Err()
}

// Limit 返回当前生效的容量。
//
// 容量只保存在 Redis 里一份，所有实例读到的都是同一个值。
// Redis 里还没有记录容量时，这里会把初始容量写入一次，返回的就是写入后的值。
// 记录的容量被绕过接口改坏时，兜底成初始容量并写回 Redis。
func (s *Semaphore) Limit(ctx context.Context) (int, error) {
	value, err := internal.LimitScript.Run(ctx, s.client,
		[]string{s.limitKey}, s.opts.Limit).Text()
	if err != nil {
		return 0, err
	}

	limit, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("semaphore: invalid limit value %q: %w", value, err)
	}
	if limit <= 0 {
		return 0, fmt.Errorf("semaphore: invalid limit value %q", value)
	}

	return limit, nil
}

// Count 返回当前还在有效期内的许可数量，也就是此刻的实际占用数，用于监控和降级判断。
func (s *Semaphore) Count(ctx context.Context) (int, error) {
	return internal.CountScript.Run(ctx, s.client,
		[]string{s.key}).Int()
}

// tryAcquire 尝试获取一份许可。
//
// 每次尝试都用新的 token：拿到许可返回 permit，容量已满返回 ErrPermitUnavailable。
func (s *Semaphore) tryAcquire(ctx context.Context) (*Permit, error) {
	var token = uuid.NewString()

	result, err := internal.AcquireScript.Run(ctx, s.client,
		[]string{s.key, s.limitKey},
		s.opts.Limit, s.opts.Lease.Milliseconds(), token).Int()
	if err != nil {
		// 请求可能已经被 Redis 执行（比如等待预算到点导致 go-redis 取消请求），
		// 这时 token 已经占了名额，但调用方没有拿到 Permit，只能干等到租约到期。
		// 用独立 context 尽力清掉，避免白占一个名额。
		if ctx.Err() != nil {
			go s.releaseUnknownToken(token)
		}
		return nil, err
	}
	if result != 1 {
		return nil, ErrPermitUnavailable
	}
	return &Permit{
		client: s.client,
		key:    s.key,
		lease:  s.opts.Lease,
		token:  token,
		held:   true,
	}, nil
}

// releaseUnknownToken 尽力释放一个申请结果不确定的 token。
func (s *Semaphore) releaseUnknownToken(token string) {
	releaseCtx, releaseCancel := context.WithTimeout(context.Background(), releaseTimeout)
	defer releaseCancel()

	_, _ = internal.ReleaseScript.Run(releaseCtx, s.client, []string{s.key}, token).Int()
}

// nextWait 返回下一次尝试之前的等待时长，在轮询间隔的一半到间隔本身之间抖动。
func nextWait(delay time.Duration) time.Duration {
	var half = delay / 2
	if half <= 0 {
		return delay
	}
	return half + time.Duration(rand.Int64N(int64(half)))
}
