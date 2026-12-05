// Package semaphore 提供基于 Redis 的分布式信号量，用于限制跨实例的并发数量。
//
// 信号量限制的是同一时刻最多有多少个任务在执行，也就是并发深度，不是单位时间内的调用次数。
// 典型用法是保护一个下游资源：比如同时最多允许 20 个实例在调用某个第三方接口。
//
// 所有实例按信号量名字共用同一个许可集合，容量对所有实例生效。
// 容量是每个实例自己的参数，共用同一个名字的实例必须配置相同的容量。
//
// 许可带租约，用法上有两点：
//
//  1. 持有者正常结束时调用 Release，许可立即归还；
//  2. 持有者崩溃或任务卡死时不用处理，租约到期后许可被自动回收。
//
// 持有者还活着但租约过期时，许可会被别人拿走，并发数会短暂超过上限。
// 任务执行时间不确定时，要么把租约设得比任务最长执行时间更宽，
// 要么在执行期间定期调用 Renew 续租。
//
// 租约到期时间用 Redis 服务端时间计算，不受实例之间时钟偏差影响。
//
// 注意：本包依赖 EVAL / EVALSHA 命令，实例上禁用这两个命令时本包无法工作。
package semaphore

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/smartwalle/dbr/semaphore/internal"
)

var (
	// ErrNoPermit 表示当前没有空闲许可。
	ErrNoPermit = errors.New("semaphore: no permit available")

	// ErrAcquireTimeout 表示在超时时间内没有等到许可。
	ErrAcquireTimeout = errors.New("semaphore: acquire timeout")

	// ErrPermitNotHeld 表示这份许可已经不属于当前持有者了。
	// 常见原因：租约已经过期，或者许可已经被释放过。
	ErrPermitNotHeld = errors.New("semaphore: permit not held")
)

const (
	// defaultName 是信号量名字为空时使用的名字。
	defaultName = "default"

	// defaultLimit 是容量小于等于 0 时使用的容量。
	defaultLimit = 1

	// defaultLease 是许可的默认租约时长。
	defaultLease = 30 * time.Second

	// defaultRetryDelay 是等待许可时的默认轮询间隔。
	defaultRetryDelay = 50 * time.Millisecond

	// defaultAcquireTimeout 是 Acquire 的默认最长等待时间，timeout 小于等于 0 时使用。
	defaultAcquireTimeout = 5 * time.Second

	// releaseTimeout 是 Release 的最长等待时间。Release 用独立的 context，
	// 不受调用方 context 取消影响。
	releaseTimeout = 2 * time.Second
)

// Options 定义信号量的租约和等待策略。
type Options struct {
	// Lease 许可的租约时长，按毫秒计算。零值表示使用默认租约（30 秒）。
	Lease time.Duration

	// RetryDelay 等待许可时的轮询间隔，实际间隔会抖动。零值表示使用默认值（50 毫秒）。
	RetryDelay time.Duration
}

// Option 修改信号量的配置。
type Option func(*Options)

// WithLease 设置许可的租约时长，小于等于 0 的值不生效。
func WithLease(lease time.Duration) Option {
	return func(opts *Options) {
		if lease <= 0 {
			return
		}
		opts.Lease = lease
	}
}

// WithRetryDelay 设置等待许可时的轮询间隔，小于等于 0 的值不生效。
func WithRetryDelay(delay time.Duration) Option {
	return func(opts *Options) {
		if delay <= 0 {
			return
		}
		opts.RetryDelay = delay
	}
}

func defaultOptions() *Options {
	return &Options{
		Lease:      defaultLease,
		RetryDelay: defaultRetryDelay,
	}
}

// Semaphore 是分布式信号量。
type Semaphore struct {
	client redis.UniversalClient
	limit  int
	key    string
	opts   *Options
}

// Permit 是一份已经获取到的许可，只能释放一次。
// 释放之后再调用 Release 或 Renew 返回 ErrPermitNotHeld。
type Permit struct {
	token string
}

// New 创建一个分布式信号量。
//
// name 是信号量的名字，共用同一个信号量的实例必须传一样的名字，为空时使用默认名字。
// limit 是容量，也就是同一时刻最多允许多少个持有者，小于等于 0 时使用默认容量。
func New(client redis.UniversalClient, name string, limit int, opts ...Option) *Semaphore {
	options := defaultOptions()
	for _, opt := range opts {
		if opt != nil {
			opt(options)
		}
	}

	if name == "" {
		name = defaultName
	}
	if limit <= 0 {
		limit = defaultLimit
	}

	return &Semaphore{
		client: client,
		limit:  limit,
		key:    internal.PermitsKey(name),
		opts:   options,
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

	// 轮询期间复用同一个 timer 和同一个 token：
	// token 只在拿到许可时才会写进 Redis，没拿到的那次什么都没写。
	token := uuid.NewString()
	timer := time.NewTimer(s.nextDelay())
	defer timer.Stop()

	deadline := time.Now().Add(timeout)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		permit, err := s.tryAcquire(ctx, token)
		if err != nil {
			// 请求在等待过程中被取消时，优先返回 context 的错误，
			// 调用方据此区分"不等了"和"Redis 出问题了"。
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			return nil, err
		}
		if permit != nil {
			return permit, nil
		}

		if !time.Now().Before(deadline) {
			return nil, ErrAcquireTimeout
		}

		timer.Reset(s.nextDelay())
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

// TryAcquire 尝试获取一份许可，拿不到立刻返回。
//
// 容量不足时返回 ErrNoPermit，不做任何等待。
func (s *Semaphore) TryAcquire(ctx context.Context) (*Permit, error) {
	permit, err := s.tryAcquire(ctx, uuid.NewString())
	if err != nil {
		return nil, err
	}
	if permit == nil {
		return nil, ErrNoPermit
	}
	return permit, nil
}

// Release 归还一份许可。
//
// 许可已经失效（租约过期，或者已经释放过）时返回 ErrPermitNotHeld，调用方需要重新获取。
func (s *Semaphore) Release(ctx context.Context, permit *Permit) error {
	if permit == nil {
		return ErrPermitNotHeld
	}

	// 用独立的 context：调用方的 context 取消时也要把许可还回去。
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
	defer cancel()

	result, err := internal.ReleaseScript.Run(releaseCtx, s.client,
		[]string{s.key}, permit.token).Int()
	if err != nil {
		return err
	}
	if result != 1 {
		return ErrPermitNotHeld
	}
	return nil
}

// Renew 续租，把许可的到期时间延长一个租约周期。
//
// 许可已经失效（租约过期，或者已经释放过）时返回 ErrPermitNotHeld。
func (s *Semaphore) Renew(ctx context.Context, permit *Permit) error {
	if permit == nil {
		return ErrPermitNotHeld
	}

	result, err := internal.RenewScript.Run(ctx, s.client,
		[]string{s.key}, permit.token, s.opts.Lease.Milliseconds()).Int()
	if err != nil {
		return err
	}
	if result != 1 {
		return ErrPermitNotHeld
	}
	return nil
}

// Count 返回当前还在有效期内的许可数量，也就是此刻的实际占用数，用于监控和降级判断。
func (s *Semaphore) Count(ctx context.Context) (int, error) {
	return internal.CountScript.Run(ctx, s.client,
		[]string{s.key}).Int()
}

// tryAcquire 用 token 尝试获取一份许可。
//
// 拿到许可返回 permit，没有名额返回 (nil, nil)。
func (s *Semaphore) tryAcquire(ctx context.Context, token string) (*Permit, error) {
	result, err := internal.AcquireScript.Run(ctx, s.client,
		[]string{s.key},
		s.limit, s.opts.Lease.Milliseconds(), token).Int()
	if err != nil {
		return nil, err
	}
	if result != 1 {
		return nil, nil
	}
	return &Permit{token: token}, nil
}

// nextDelay 返回下一次尝试之前的等待时长，在轮询间隔的一半到间隔本身之间抖动。
func (s *Semaphore) nextDelay() time.Duration {
	delay := s.opts.RetryDelay
	half := delay / 2
	if half <= 0 {
		return delay
	}
	return half + time.Duration(rand.Int64N(int64(half)))
}
