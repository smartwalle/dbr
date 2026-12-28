package tokenbucket

import (
	"context"

	"github.com/smartwalle/dbr"
	"github.com/smartwalle/dbr/tokenbucket/internal"
)

// RateLimiter 是一个分布式令牌桶。相同 name 的 RateLimiter 共用同一个桶。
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
// keys 用于区分同一个 name 下的不同子桶，最终 Redis key 为 dbr:tokenbucket:{name}:key1:key2... 的形式。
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
	value, err := limiter.client.Eval(ctx, internal.AllowScript, scriptKeys, scriptArgs...).Bool()
	if err != nil {
		return false, err
	}
	return value, nil
}
