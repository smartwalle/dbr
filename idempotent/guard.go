// Package idempotent 提供基于 Redis 的幂等占位组件。
//
// 同一个幂等 key 在有效期内只允许一次成功执行：第一次调用 Begin 或 TryBegin 拿到
// ClaimStatusAcquired 的 Claim 并执行业务，成功后用 Complete 保存结果；
// Retention 内再用同一个 key 调用，会拿到 ClaimStatusCompleted 和上次保存的结果。
//
// 典型用法：
//
//	guard := idempotent.New(client, "create-order")
//	claim, err := guard.Begin(ctx, orderID,
//		idempotent.WithLease(30*time.Second),
//		idempotent.WithRetention(24*time.Hour),
//	)
//	if err != nil {
//		return err
//	}
//	switch claim.Status() {
//	case idempotent.ClaimStatusAcquired:
//		result, err := doWork(ctx)
//		if err != nil {
//			_ = claim.Abort(ctx)
//			return err
//		}
//		return claim.Complete(ctx, result)
//	case idempotent.ClaimStatusCompleted:
//		return claim.Result()
//	}
//
// Begin 遇到同一个 key 正在执行时，会在 Timeout（默认 5 秒）内按 RetryDelay（默认 50 毫秒）
// 轮询等待其它调用完成。不想等待时用 TryBegin，它会立刻返回 ClaimStatusInProgress。
//
// 所有状态都保存在同一个 Redis HASH 里（state、token、result），一次状态转换是一个 Lua 原子操作。
// 存幂等 key 的 Redis 实例要用 noeviction：带 TTL 的 key 被内存淘汰策略淘汰，等于幂等记录凭空消失。
//
// 占位带租约：持有者在 Complete 或 Abort 之前崩溃，Lease 到期后占位自动消失，
// 下一次 Begin 或 TryBegin 可以重新占位。执行时间可能超过 Lease 时，用 Renew 或 KeepAlive 续租。
//
// 这个组件只负责占位去重和结果保存，不能保证 exactly-once：
// 业务已经成功、Complete 还没执行时进程退出，租约到期后下一次调用会再次拿到占位。
// 业务侧必须能按最终状态重入（先查业务状态再执行）。
//
// 本包依赖 EVAL / EVALSHA 命令。
package idempotent

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"uuid"

	"github.com/smartwalle/dbr"
	"github.com/smartwalle/dbr/idempotent/internal"
)

var (
	// ErrClaimLost 表示这个 Claim 已经不再持有占位。
	// 常见原因：租约已经过期，或者已经被 Abort、Complete 过，或者别人重新占了位。
	ErrClaimLost = errors.New("idempotent: claim lost")

	// ErrWaitTimeout 表示 Begin 等待其它调用完成的时间到了。
	ErrWaitTimeout = errors.New("idempotent: wait timeout")

	// ErrInvalidKey 表示传入的幂等 key 不合法。
	// 常见原因：key 为空，或者只有空白字符。
	ErrInvalidKey = errors.New("idempotent: invalid key")

	// ErrLeaseTooShort 表示租约时长太短，不满足后台续租的最小要求。
	// 后台续租要求租约时长大于等于 5 秒。
	ErrLeaseTooShort = errors.New("idempotent: lease too short")

	// ErrKeepAliveStarted 表示后台续租已经成功启动过，不能重复启动。
	ErrKeepAliveStarted = errors.New("idempotent: keepalive already started")
)

const (
	// defaultLease 是占位的默认租约时长。
	defaultLease = 10 * time.Second

	// defaultTimeout 是 Begin 等待其它调用完成的默认最长时间。
	defaultTimeout = 5 * time.Second

	// defaultRetryDelay 是 Begin 等待期间重试的默认间隔。
	defaultRetryDelay = 50 * time.Millisecond

	// minLease 是 WithLease 的最小租约：小于它的值按默认租约处理。
	minLease = time.Second

	// minRetention 是 WithRetention 的最小保留时长：小于它的正值按它处理。
	minRetention = time.Second

	// defaultKeepAliveMinLease 是启用后台续租要求的最小租约时长。
	defaultKeepAliveMinLease = 5 * time.Second

	// defaultKeepAliveMinDelay 是后台续租的最小间隔，
	// 实际间隔取租约时长的三分之一和它的较大值。
	defaultKeepAliveMinDelay = defaultKeepAliveMinLease / 3

	// finishTimeout 是 Complete 和 Abort 的最长等待时间。
	// 这两个调用用独立的 context，不受调用方 context 取消影响：
	// 业务已经执行完了，状态必须尽量写回去，不能因为请求 context 结束而丢掉。
	finishTimeout = 5 * time.Second
)

// Options 定义一次幂等占位调用的租约、等待和成功结果保留策略。
type Options struct {
	// Lease 是 processing 状态占位的租约时长，默认 10 秒。
	// 持有者崩溃或没有 Complete/Abort 时，租约到期后占位自动消失。
	// 租约要明显大于 Redis 的往返时间，否则一次续期还没回来占位就已经过期。
	// 租约小于 5 秒时不能开启后台续期，调用 KeepAlive 返回 ErrLeaseTooShort。
	Lease time.Duration

	// Retention 是 Complete 成功后结果保留的时长，从 Complete 成功时开始计算。
	// 零值表示不过期；到期后这个 key 会被当作新的幂等 key 重新占位。
	Retention time.Duration

	// Timeout 是 Begin 等待其它调用完成的最长时间，默认 5 秒。
	// 小于等于 0 表示只尝试一次，不等待。TryBegin 不等待，这个选项对它没有意义。
	Timeout time.Duration

	// RetryDelay 是 Begin 等待期间的重试间隔，默认 50 毫秒。
	// 实际间隔会在它的一半到它之间抖动。
	RetryDelay time.Duration
}

// Option 修改一次调用的配置。
type Option func(*Options)

// WithLease 设置 processing 状态占位的租约时长，默认 10 秒。
// 小于 1 秒的值按默认租约处理。
// 租约小于 5 秒时不能开启后台续期。
func WithLease(lease time.Duration) Option {
	return func(opts *Options) {
		if lease < minLease {
			lease = defaultLease
		}
		opts.Lease = lease
	}
}

// WithRetention 设置 Complete 成功后结果的保留时长，零值表示不过期。
// 大于 0 且小于 1 秒的值按 1 秒处理，小于 0 的值按 0 处理。
func WithRetention(retention time.Duration) Option {
	return func(opts *Options) {
		if retention > 0 && retention < minRetention {
			retention = minRetention
		}
		if retention < 0 {
			retention = 0
		}
		opts.Retention = retention
	}
}

// WithTimeout 设置 Begin 等待其它调用完成的最长时间，默认 5 秒。
// 小于等于 0 表示只尝试一次，不等待。TryBegin 不等待，这个选项对它没有意义。
func WithTimeout(timeout time.Duration) Option {
	return func(opts *Options) {
		opts.Timeout = timeout
	}
}

// WithRetryDelay 设置 Begin 等待期间的重试间隔，默认 50 毫秒。
// 小于 1 毫秒的值按默认间隔处理，实际间隔会在它的一半到它之间抖动。
func WithRetryDelay(delay time.Duration) Option {
	return func(opts *Options) {
		if delay < time.Millisecond {
			delay = defaultRetryDelay
		}
		opts.RetryDelay = delay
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

// mergeOptions 合并选项：在默认值的基础上应用调用方传入的选项。
func mergeOptions(opts ...Option) *Options {
	var options = defaultOptions()
	for _, opt := range opts {
		if opt != nil {
			opt(options)
		}
	}
	return options
}

// Guard 是幂等组件的入口。
//
// name 是业务命名空间，用于区分同名的幂等 key。一个 Guard 可以管理多个 key，
// Guard 自身不持有可变状态，可以并发使用。
type Guard struct {
	client dbr.Client
	name   string
}

// New 创建幂等组件入口。
//
// name 是幂等 key 的命名空间：同一个 name 下相同的 key 是同一个幂等键。
func New(client dbr.Client, name string) *Guard {
	return &Guard{
		client: client,
		name:   name,
	}
}

// Begin 尝试为 key 占位，遇到同一个 key 正在执行时会在 Timeout 内等待。
//
// 等待期间每 RetryDelay 重试一次，每轮都重新执行 BeginScript：
//   - 其它调用 Complete 成功后，返回 ClaimStatusCompleted 和它保存的结果；
//   - 其它调用 Abort 或租约到期后，下一轮可能由本次调用占位成功，返回 ClaimStatusAcquired。
//
// 除等待外，返回值约定和 TryBegin 一样：err 为 nil 时 Claim 一定非 nil。
// 等待超过 Timeout 返回 ErrWaitTimeout；调用方 ctx 取消或超时返回 ctx 的错误。
// Timeout 小于等于 0 时只尝试一次，等同 TryBegin。
func (g *Guard) Begin(ctx context.Context, key string, opts ...Option) (*Claim, error) {
	var redisKey, err = newIdempotentKey(g.name, key)
	if err != nil {
		return nil, err
	}
	var options = mergeOptions(opts...)

	if options.Timeout <= 0 {
		return g.tryBegin(ctx, redisKey, options)
	}

	var waitCtx, waitCancel = context.WithTimeout(ctx, options.Timeout)
	defer waitCancel()

	var timer = time.NewTimer(nextWait(options.RetryDelay))
	defer timer.Stop()

	var claim *Claim
	for {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if errors.Is(waitCtx.Err(), context.DeadlineExceeded) {
			return nil, ErrWaitTimeout
		}

		claim, err = g.tryBegin(waitCtx, redisKey, options)
		if err == nil && claim.Status() != ClaimStatusInProgress {
			// 申请期间调用方取消了：Redis 里可能已经把占位发出来了，
			// 而调用方已经不要这个 Claim 了。直接丢掉的话，它会一直占着
			// 直到租约到期，先还回去再报错。
			if ctxErr := ctx.Err(); ctxErr != nil {
				if claim.Status() == ClaimStatusAcquired {
					_ = claim.Abort(ctx)
				}
				return nil, ctxErr
			}
			return claim, nil
		}
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			if errors.Is(waitCtx.Err(), context.DeadlineExceeded) {
				return nil, ErrWaitTimeout
			}
			return nil, err
		}

		select {
		case <-timer.C:
			timer.Reset(nextWait(options.RetryDelay))
		case <-waitCtx.Done():
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			return nil, ErrWaitTimeout
		}
	}
}

// TryBegin 尝试为 key 占位，不等待。
//
// err 为 nil 时 Claim 一定非 nil：
//   - ClaimStatusAcquired：本次占位成功，可以执行业务，之后调用 Claim.Complete 或 Claim.Abort；
//   - ClaimStatusInProgress：同一个 key 有别的调用正在执行，直接返回；
//   - ClaimStatusCompleted：这个 key 已经成功过，Claim.Result 返回上次保存的结果。
//
// err 只表示 Redis 调用失败、key 不合法这类异常，不代表幂等判定。
// opts 是这一次调用的配置：Lease、Retention 影响这个 key 的这一轮占位；
// Timeout、RetryDelay 只对 Begin 有意义。
func (g *Guard) TryBegin(ctx context.Context, key string, opts ...Option) (*Claim, error) {
	var redisKey, err = newIdempotentKey(g.name, key)
	if err != nil {
		return nil, err
	}
	return g.tryBegin(ctx, redisKey, mergeOptions(opts...))
}

// tryBegin 用已经合并好的 options 尝试为 redisKey 占位一次。
// redisKey 必须已经由 newIdempotentKey 校验并拼好。
func (g *Guard) tryBegin(ctx context.Context, redisKey string, options *Options) (*Claim, error) {
	var token = uuid.New().String()

	values, err := g.client.RunScript(ctx, internal.BeginScript,
		[]string{redisKey}, token, options.Lease.Milliseconds()).Slice()
	if err != nil {
		// 请求可能已经被 Redis 执行（比如 ctx 取消或等待时间到点导致客户端取消请求），
		// 这时 token 已经占了位，但调用方没有拿到 Claim，只能干等到租约到期。
		// 用独立 context 尽力清掉，避免白占一个位置。
		if ctx.Err() != nil {
			go g.releaseUnknownToken(redisKey, token)
		}
		return nil, err
	}

	code, ok := scriptInt64(values[0])
	if !ok {
		return nil, fmt.Errorf("idempotent: invalid begin result %v", values[0])
	}

	switch ClaimStatus(code) {
	case ClaimStatusAcquired:
		return &Claim{
			client:    g.client,
			key:       redisKey,
			token:     token,
			lease:     options.Lease,
			retention: options.Retention,
			status:    ClaimStatusAcquired,
			held:      true,
		}, nil
	case ClaimStatusInProgress:
		return &Claim{status: ClaimStatusInProgress}, nil
	case ClaimStatusCompleted:
		var result = scriptString(scriptValue(values, 1))
		return &Claim{status: ClaimStatusCompleted, result: []byte(result)}, nil
	default:
		return nil, fmt.Errorf("idempotent: invalid record state %q", scriptString(scriptValue(values, 1)))
	}
}

// releaseUnknownToken 尽力释放一个申请结果不确定的 token。
func (g *Guard) releaseUnknownToken(redisKey string, token string) {
	ctx, cancel := context.WithTimeout(context.Background(), finishTimeout)
	defer cancel()

	_, _ = g.client.RunScript(ctx, internal.AbortScript, []string{redisKey}, token).Int()
}

// newIdempotentKey 校验幂等 key，返回它在 Redis 里的 key。
//
// key 为空或者只有空白字符时返回 ErrInvalidKey。
func newIdempotentKey(name string, key string) (string, error) {
	key = strings.TrimSpace(key)
	if key == "" {
		return "", ErrInvalidKey
	}
	return internal.IdempotentKey(name, key), nil
}

// nextWait 返回下一次尝试之前的等待时长，在轮询间隔的一半到间隔本身之间抖动。
func nextWait(delay time.Duration) time.Duration {
	var half = delay / 2
	if half <= 0 {
		return delay
	}
	return half + time.Duration(rand.Int64N(int64(half)))
}

// scriptValue 返回 values[index]，越界时返回 nil。
func scriptValue(values []any, index int) any {
	if index < 0 || index >= len(values) {
		return nil
	}
	return values[index]
}

// scriptInt64 把 Lua 脚本返回的数字转成 int64。
func scriptInt64(value any) (int64, bool) {
	switch raw := value.(type) {
	case int64:
		return raw, true
	case int:
		return int64(raw), true
	case uint64:
		return int64(raw), true
	case float64:
		return int64(raw), true
	case string:
		n, err := strconv.ParseInt(raw, 10, 64)
		return n, err == nil
	case []byte:
		n, err := strconv.ParseInt(string(raw), 10, 64)
		return n, err == nil
	default:
		return 0, false
	}
}

// scriptString 把 Lua 脚本返回的字符串转成 string。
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
