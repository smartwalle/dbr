package tokenbucket

import (
	"context"

	"github.com/smartwalle/dbr"
	"github.com/smartwalle/dbr/tokenbucket/internal"
)

// RateLimiter 是一个分布式令牌桶。相同 name 的 RateLimiter 共用同一个桶。
//
// 采用 GCRA（Generic Cell Rate Algorithm）实现：capacity 是桶容量，表示可连续突发的请求数；
// rate 是每秒补充的令牌数量。每次请求消耗 1 个令牌，Redis 里只保存一个理论到达时间 TAT。
// 时间使用 Redis 服务端时间，不受实例之间的时钟偏差影响。
type RateLimiter struct {
	client dbr.Client

	name     string // 令牌桶名称
	capacity int    // 令牌桶容量
	rate     int    // 每秒补充的令牌数量
}

// New 创建令牌桶限流器。
//
// 相同 name 的实例共用同一个桶，必须使用相同的 capacity 和 rate。
// capacity 和 rate 必须大于 0，否则 Allow 始终返回 false。
func New(client dbr.Client, name string, capacity, rate int) *RateLimiter {
	var limiter = &RateLimiter{}
	limiter.client = client
	limiter.name = name
	limiter.capacity = capacity
	limiter.rate = rate
	return limiter
}

// Allow 尝试消耗 1 个令牌，成功返回 true。
//
// 不传 keys 时使用默认桶，Redis key 为 dbr:tokenbucket:{name}。
// 传了 keys 时使用独立的子桶，Redis key 为 dbr:tokenbucket:{name}:key1:key2...。
// 注意：子桶不会和默认桶共享计数，各子桶之间也各自独立计数；它们只共用同一个 RateLimiter 的 capacity/rate 配置。
// Redis 出错时返回 error。
func (limiter *RateLimiter) Allow(ctx context.Context, keys ...string) (bool, error) {
	if limiter.capacity <= 0 || limiter.rate <= 0 {
		return false, nil
	}

	var scriptKeys = []string{
		internal.TokenBucketKey(limiter.name, keys...),
	}
	var scriptArgs = []any{
		limiter.capacity,
		limiter.rate,
		1,
	}
	value, err := limiter.client.RunScript(ctx, internal.AllowScript, scriptKeys, scriptArgs...).Bool()
	if err != nil {
		return false, err
	}
	return value, nil
}
