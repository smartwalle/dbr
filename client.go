package dbr

import (
	"context"
	"time"
)

// Client 是 dbr 各组件依赖的 Redis 能力接口。
//
// 接口只列组件实际用到的能力，不复制某个客户端库的完整方法集。
type Client interface {
	// IsNil 判断 err 是否为 Get 的未命中错误。
	IsNil(err error) bool

	// RunScript 执行 source 这段 Lua 脚本。
	//
	// keys 是脚本的 KEYS，args 是脚本的 ARGV。
	// 返回的 ScriptResult 只能按脚本实际返回的类型读取，调用方用 Err 取执行错误。
	RunScript(ctx context.Context, source string, keys []string, args ...any) ScriptResult

	// Set 设置字符串 key，expiration 为 0 表示不过期。
	//
	// 返回命令结果对象，调用方用 Err 取执行错误，与 redis 的 *StatusCmd 用法一致。
	Set(ctx context.Context, key string, value string, expiration time.Duration) StatusResult

	// Get 获取字符串 key。
	Get(ctx context.Context, key string) StringResult

	// SetNX 只在 key 不存在时设置字符串 key，expiration 为 0 表示不过期。
	SetNX(ctx context.Context, key string, value string, expiration time.Duration) BoolResult

	// Exists 判断 key 是否存在。
	Exists(ctx context.Context, key string) IntResult

	// Ping 检查 Redis 连接是否可用。
	Ping(ctx context.Context) StatusResult
}

// StatusResult 是状态类命令（如 SET）的执行结果，由适配层实现。
type StatusResult interface {
	// Result 返回命令结果和错误。
	Result() (string, error)

	// Err 返回命令执行的错误。
	Err() error
}

// StringResult 是 Get 命令的执行结果，由适配层实现。
type StringResult interface {
	// Result 返回字符串结果和错误。
	Result() (string, error)

	// Bytes 返回命令结果和错误。
	Bytes() ([]byte, error)

	// Err 返回命令执行的错误。
	Err() error
}

// BoolResult 是 SetNX 命令的执行结果，由适配层实现。
type BoolResult interface {
	// Result 返回命令结果和错误。
	Result() (bool, error)

	// Err 返回命令执行的错误。
	Err() error
}

// IntResult 是 Exists 命令的执行结果，由适配层实现。
type IntResult interface {
	// Result 返回命令结果和错误。
	Result() (int64, error)

	// Err 返回命令执行的错误。
	Err() error
}

// ScriptResult 是脚本执行结果，由适配层实现。
//
// 实现者按自己的 Redis 客户端库返回什么类型，就在取值方法里处理什么类型。
type ScriptResult interface {
	// Err 返回脚本执行的错误。
	Err() error

	// Int 返回整数型脚本结果。
	Int() (int, error)

	// Int64 返回 int64 型脚本结果。
	Int64() (int64, error)

	// Text 返回字符串型脚本结果。
	Text() (string, error)

	// Bool 返回布尔型脚本结果。
	Bool() (bool, error)

	// Slice 返回数组型脚本结果。
	Slice() ([]any, error)
}
