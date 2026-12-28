package fixedwindow

import (
	"context"
	"time"

	"github.com/smartwalle/dbr"
	"github.com/smartwalle/dbr/fixedwindow/internal"
)

const defaultWindow = time.Minute

// RateLimiter 是固定窗口限流器。相同 name 的 RateLimiter 共用同一个窗口。
//
// 时间按 window 对齐到固定边界切分为窗口，窗口编号和计数保存在同一个 HASH 里，
// 进入下一个窗口重新计数。窗口时间使用 Redis 服务端时间，不受实例之间的时钟偏差影响。
type RateLimiter struct {
	client dbr.Client

	name   string        // 限流器名称
	window time.Duration // 窗口时长
	max    int           // 窗口内允许的最大请求数
}

// New 创建固定窗口限流器。
//
// 相同 name 的实例共用同一个窗口。window 小于 1 毫秒时使用默认窗口（1 分钟）。
// max 小于等于 0 时不做限制，Allow 直接返回 true。
func New(client dbr.Client, name string, window time.Duration, max int) *RateLimiter {
	if window < time.Millisecond {
		window = defaultWindow
	}
	return &RateLimiter{
		client: client,
		name:   name,
		window: window,
		max:    max,
	}
}

// Allow 尝试消耗 1 次请求额度，当前窗口内请求数未达到 max 时返回 true。
//
// 不传 keys 时使用默认桶，Redis key 为 dbr:fixedwindow:{name}。
// 传了 keys 时使用独立的子桶，Redis key 为 dbr:fixedwindow:{name}:key1:key2。
// 注意：子桶不会和默认桶共享计数，各子桶之间也各自独立计数；它们只共用同一个 RateLimiter 的 window/max 配置。
// Redis 出错时返回 error。
func (limiter *RateLimiter) Allow(ctx context.Context, keys ...string) (bool, error) {
	if limiter.max <= 0 {
		return true, nil
	}

	var scriptKeys = []string{
		internal.WindowKey(limiter.name, keys...),
	}
	var scriptArgs = []any{
		limiter.window.Milliseconds(),
		limiter.max,
	}
	value, err := limiter.client.RunScript(ctx, internal.AllowScript, scriptKeys, scriptArgs...).Bool()
	if err != nil {
		return false, err
	}
	return value, nil
}
