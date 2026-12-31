// Package idempotent 提供基于 Redis 的幂等占位组件。
//
// 同一个幂等 key 在有效期内只允许一次成功执行：第一次调用 Begin 拿到
// ClaimStatusAcquired 的 Claim 并执行业务，成功后用 Complete 保存结果；
// 后面的调用 Begin 拿到 ClaimStatusCompleted，直接读取上次保存的结果。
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
//	case idempotent.ClaimStatusInProgress:
//		// 同一个 key 正在执行，直接返回
//	case idempotent.ClaimStatusCompleted:
//		return claim.Result()
//	}
//
// 占位带租约：持有者在 Complete 或 Abort 之前崩溃，Lease 到期后占位自动消失，
// 下一次 Begin 可以重新占位。执行时间可能超过 Lease 时，用 Renew 或 KeepAlive 续租。
//
// 这个组件只负责占位去重和结果保存，不能保证 exactly-once：
// 业务已经成功、Complete 还没执行时进程退出，下一次调用会再次拿到占位。
// 业务侧必须能按最终状态重入（先查业务状态再执行）。
//
// 本包依赖 EVAL / EVALSHA 命令。
package idempotent

import (
	"context"
	"errors"
	"fmt"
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

	// minLease 是 WithLease 支持的最小租约时长。
	minLease = time.Second

	// minRetention 是 WithRetention 支持的最小保留时长。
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

// Options 定义幂等占位的租约和成功结果的保留策略。
type Options struct {
	// Lease 是 processing 状态占位的租约时长，默认 10 秒。
	// 持有者崩溃或没有 Complete/Abort 时，租约到期后占位自动消失。
	// 租约要明显大于 Redis 的往返时间，否则一次续期还没回来占位就已经过期。
	// 租约小于 5 秒时不能开启后台续期，调用 KeepAlive 返回 ErrLeaseTooShort。
	Lease time.Duration

	// Retention 是 Complete 成功后结果保留的时长，从 Complete 成功时开始计算。
	// 零值表示不过期；到期后这个 key 会被当作新的幂等 key 重新占位。
	Retention time.Duration
}

// Option 修改一次 Begin 的配置。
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
// 大于 0 且小于 1 秒的值按 1 秒处理。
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

// defaultOptions 返回默认选项。
func defaultOptions() *Options {
	return &Options{
		Lease: defaultLease,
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
func New(client dbr.Client, name string) *Guard {
	return &Guard{
		client: client,
		name:   name,
	}
}

// Begin 尝试为 key 占位，并通过返回的 Claim 的 Status 告诉调用方结果。
//
// 只要 err 为 nil，返回的 Claim 一定非 nil：
//   - ClaimStatusAcquired：本次占位成功，可以执行业务，之后调用 Claim.Complete 或 Claim.Abort；
//   - ClaimStatusInProgress：同一个 key 有别的调用正在执行，直接返回，不等待；
//   - ClaimStatusCompleted：这个 key 已经成功过，Claim.Result 返回上次保存的结果。
//
// err 只表示 Redis 调用失败、key 不合法这类异常，不代表幂等判定。
// opts 是这一次 Begin 的配置：Lease 和 Retention 都只影响这个 key 的这一轮占位。
func (g *Guard) Begin(ctx context.Context, key string, opts ...Option) (*Claim, error) {
	var options = mergeOptions(opts...)

	key = strings.TrimSpace(key)
	if key == "" {
		return nil, ErrInvalidKey
	}

	var token = uuid.New().String()
	var redisKey = internal.IdempotentKey(g.name, key)

	values, err := g.client.RunScript(ctx, internal.BeginScript,
		[]string{redisKey}, token, options.Lease.Milliseconds()).Slice()
	if err != nil {
		// 请求可能已经被 Redis 执行（比如等待时间到点导致客户端取消请求），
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
