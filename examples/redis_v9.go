package examples

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/smartwalle/dbr"
)

// RedisV9Adapter 是 Client 的 go-redis v9 适配器。
type RedisV9Adapter struct {
	client redis.UniversalClient
}

// NewRedisV9Adapter 创建基于 go-redis v9 的 Client 适配器。
func NewRedisV9Adapter(client redis.UniversalClient) *RedisV9Adapter {
	return &RedisV9Adapter{client: client}
}

var _ dbr.Client = (*RedisV9Adapter)(nil)

// IsNil 判断 err 是否为 Get 的未命中错误。
func (a *RedisV9Adapter) IsNil(err error) bool {
	return errors.Is(err, redis.Nil)
}

// Ping 检查 Redis 连接是否可用。
func (a *RedisV9Adapter) Ping(ctx context.Context) dbr.StatusResult {
	return a.client.Ping(ctx)
}

// RunScript 执行 source 这段 Lua 脚本。
func (a *RedisV9Adapter) RunScript(ctx context.Context, script string, keys []string, args ...any) dbr.ScriptResult {
	return a.client.Eval(ctx, script, keys, args...)
}

// Eval 用 EVAL 命令执行 script 这段 Lua 脚本。
func (a *RedisV9Adapter) Eval(ctx context.Context, script string, keys []string, args ...any) dbr.ScriptResult {
	return a.client.Eval(ctx, script, keys, args...)
}

// EvalSha 用 EVALSHA 命令执行 sha1 对应的缓存脚本。
func (a *RedisV9Adapter) EvalSha(ctx context.Context, sha1 string, keys []string, args ...any) dbr.ScriptResult {
	return a.client.EvalSha(ctx, sha1, keys, args...)
}

// Set 设置字符串 key，expiration 为 0 表示不过期。
func (a *RedisV9Adapter) Set(ctx context.Context, key string, value string, expiration time.Duration) dbr.StatusResult {
	return a.client.Set(ctx, key, value, expiration)
}

// Get 获取字符串 key。
func (a *RedisV9Adapter) Get(ctx context.Context, key string) dbr.StringResult {
	return a.client.Get(ctx, key)
}

// SetNX 只在 key 不存在时设置字符串 key，expiration 为 0 表示不过期。
func (a *RedisV9Adapter) SetNX(ctx context.Context, key string, value string, expiration time.Duration) dbr.BoolResult {
	return a.client.SetNX(ctx, key, value, expiration)
}

// Exists 判断 key 是否存在。
func (a *RedisV9Adapter) Exists(ctx context.Context, key string) dbr.IntResult {
	return a.client.Exists(ctx, key)
}

var _ dbr.ScriptResult = (*redis.Cmd)(nil)
var _ dbr.StatusResult = (*redis.StatusCmd)(nil)
var _ dbr.StringResult = (*redis.StringCmd)(nil)
var _ dbr.BoolResult = (*redis.BoolCmd)(nil)
var _ dbr.IntResult = (*redis.IntCmd)(nil)
