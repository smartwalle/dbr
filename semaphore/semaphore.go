// Package semaphore 提供基于 Redis 的分布式信号量，用于限制跨实例的并发数量。
//
// 信号量限制的是同一时刻最多有多少个任务在执行，也就是并发深度，不是单位时间内的调用次数。
// 典型用法是保护一个下游资源：比如同时最多允许 20 个实例在调用某个第三方接口。
//
// 所有实例按信号量名字共用同一个许可集合，容量对所有实例生效。
// 容量只保存在 Redis 里一份：构造时传入的是初始容量，Redis 里还没有记录容量时写入一次，
// 之后只有 UpdateLimit 能改，所有实例看到的都是同一个容量。
// 共用同一个信号量的实例应该配相同的初始容量，先写入的实例决定实际生效的值。
// 记录的容量不合法时，申请许可会返回 ErrLimitNotAvailable，需要用 UpdateLimit 修正。
// 调小容量不会踢掉已经在跑的许可，这些许可跑完之后新的申请才会被放行。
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
	"sync"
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

	// ErrInvalidLimit 表示传入的容量不合法，容量必须大于 0。
	ErrInvalidLimit = errors.New("semaphore: limit must be positive")

	// ErrLimitNotAvailable 表示 Redis 里记录的容量不可用。
	// 常见原因：容量被绕过接口改成了非法的值。
	ErrLimitNotAvailable = errors.New("semaphore: limit is not available")

	// ErrLeaseTooShort 表示租约时长太短，不满足后台续租的最小要求。
	// 后台续租要求 Lease 大于等于 2 秒。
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
	defaultRetryDelay = 20 * time.Millisecond

	// defaultAcquireTimeout 是 Acquire 的默认最长等待时间，timeout 小于等于 0 时使用。
	defaultAcquireTimeout = 5 * time.Second

	// releaseTimeout 是 Release 的最长等待时间。Release 用独立的 context，
	// 不受调用方 context 取消影响。
	releaseTimeout = 5 * time.Second

	// defaultKeepAliveMinLease 是启用后台续租要求的最小租约时长。
	// 租约小于它时调用 KeepAlive 返回 ErrLeaseTooShort。
	defaultKeepAliveMinLease = 2 * time.Second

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
	Lease time.Duration

	// RetryDelay 等待许可时的轮询间隔，实际间隔会抖动。零值表示使用默认值（20 毫秒）。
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
// 小于 1 毫秒的值按默认租约处理。
func WithLease(lease time.Duration) Option {
	return func(opts *Options) {
		if lease < time.Millisecond {
			lease = defaultLease
		}
		opts.Lease = lease
	}
}

// WithRetryDelay 设置等待许可时的轮询间隔，默认 20 毫秒。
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

// Permit 是一份已经获取到的许可，只能释放一次。
// 释放之后再调用 Release 或 Renew 返回 ErrPermitNotHeld。
type Permit struct {
	token string

	// mu 保护 cancel：它由调用方和后台续租的协程共同访问。
	mu     sync.Mutex
	cancel context.CancelFunc
}

// setKeepAliveCancel 记录后台续租的取消函数。
// 重复启动后台续租时先取消上一个，避免两个协程同时续同一份许可。
func (p *Permit) setKeepAliveCancel(cancel context.CancelFunc) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cancel != nil {
		p.cancel()
	}
	p.cancel = cancel
}

// stopKeepAlive 停止这份许可的后台续租。
func (p *Permit) stopKeepAlive() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cancel != nil {
		p.cancel()
		p.cancel = nil
	}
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

	// 轮询期间复用同一个 timer 和同一个 token：
	// token 只在拿到许可时才会写进 Redis，没拿到的那次什么都没写。
	token := uuid.NewString()
	timer := time.NewTimer(s.nextWait())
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

		timer.Reset(s.nextWait())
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

	// 许可要还回去了，先停掉它的后台续租。
	permit.stopKeepAlive()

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

// KeepAlive 为许可启动后台续租，直到 ctx 取消或续租失败。
//
// 调用方需要在成功获取许可后显式调用此方法，Acquire/TryAcquire 不会自动启用后台续租。
// 启动失败会同步返回错误；启动成功后，后台续租失败会直接停止。
//
// 租约必须不小于 2 秒，否则返回 ErrLeaseTooShort。
// 后台续租只延长租约，不负责归还许可：许可用完仍然要调用 Release。
func (s *Semaphore) KeepAlive(ctx context.Context, permit *Permit) error {
	if permit == nil {
		return ErrPermitNotHeld
	}
	if s.opts.Lease < defaultKeepAliveMinLease {
		return ErrLeaseTooShort
	}

	// 先同步续租一次：续不上就当场返回错误，不启动后台协程。
	if err := s.Renew(ctx, permit); err != nil {
		return err
	}

	keepAliveCtx, keepAliveCancel := context.WithCancel(ctx)
	permit.setKeepAliveCancel(keepAliveCancel)

	go func() {
		var ticker = time.NewTicker(s.keepAliveDelay())
		defer ticker.Stop()
		defer keepAliveCancel()

		for {
			select {
			case <-keepAliveCtx.Done():
				return
			case <-ticker.C:
				if keepAliveCtx.Err() != nil {
					return
				}
				// 续租失败（Redis 出错，或者许可已经不属于当前持有者）就停止续租。
				// 许可有没有失效，调用方在 Release 或 Renew 的返回值里能看到。
				if err := s.Renew(keepAliveCtx, permit); err != nil {
					return
				}
			}
		}
	}()

	return nil
}

// keepAliveDelay 返回后台续租的间隔，取租约时长的三分之一和最小间隔的较大值。
func (s *Semaphore) keepAliveDelay() time.Duration {
	var delay = s.opts.Lease / 3
	if delay < defaultKeepAliveMinDelay {
		return defaultKeepAliveMinDelay
	}
	return delay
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
// 记录的容量不合法时返回错误，需要用 UpdateLimit 修正。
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

// tryAcquire 用 token 尝试获取一份许可。
//
// 拿到许可返回 permit，没有名额返回 (nil, nil)。
func (s *Semaphore) tryAcquire(ctx context.Context, token string) (*Permit, error) {
	result, err := internal.AcquireScript.Run(ctx, s.client,
		[]string{s.key, s.limitKey},
		s.opts.Limit, s.opts.Lease.Milliseconds(), token).Int()
	if err != nil {
		return nil, err
	}
	if result == -1 {
		return nil, ErrLimitNotAvailable
	}
	if result != 1 {
		return nil, nil
	}
	return &Permit{token: token}, nil
}

// nextWait 返回下一次尝试之前的等待时长，在轮询间隔的一半到间隔本身之间抖动。
func (s *Semaphore) nextWait() time.Duration {
	delay := s.opts.RetryDelay
	half := delay / 2
	if half <= 0 {
		return delay
	}
	return half + time.Duration(rand.Int64N(int64(half)))
}
