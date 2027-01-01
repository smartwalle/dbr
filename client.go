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

	// Ping 检查 Redis 连接是否可用。
	Ping(ctx context.Context) StatusResult

	// RunScript 执行 script 这段 Lua 脚本。
	//
	// keys 是脚本的 KEYS，args 是脚本的 ARGV。
	// 返回的 ScriptResult 只能按脚本实际返回的类型读取，调用方用 Err 取执行错误。
	RunScript(ctx context.Context, script string, keys []string, args ...any) ScriptResult

	// Eval 用 EVAL 命令执行 script 这段 Lua 脚本。
	//
	// keys 是脚本的 KEYS，args 是脚本的 ARGV。
	Eval(ctx context.Context, script string, keys []string, args ...any) ScriptResult

	// EvalSha 用 EVALSHA 命令执行 sha1 对应的缓存脚本。
	//
	// sha1 是脚本原文的 SHA-1 摘要（40 位小写十六进制），脚本不在缓存中时返回 NOSCRIPT 错误。
	EvalSha(ctx context.Context, sha1 string, keys []string, args ...any) ScriptResult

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
}

// StatusResult 是状态类命令（如 SET）的执行结果，由具体 Redis 客户端返回的结果对象实现。
type StatusResult interface {
	// Err 返回命令执行的错误。
	Err() error

	// Result 返回命令结果和错误。
	Result() (string, error)

	// Val 返回命令结果。
	Val() string

	// String 返回命令的字符串表示。
	String() string

	// Bytes 返回命令结果和错误。
	Bytes() ([]byte, error)
}

// StringResult 是 Get 命令的执行结果，由具体 Redis 客户端返回的结果对象实现。
type StringResult interface {
	// Err 返回命令执行的错误。
	Err() error

	// Result 返回字符串结果和错误。
	Result() (string, error)

	// Val 返回字符串结果。
	Val() string

	// String 返回命令的字符串表示。
	String() string

	// Bytes 返回命令结果和错误。
	Bytes() ([]byte, error)

	// Bool 将命令结果解析为 bool。
	Bool() (bool, error)

	// Int 将命令结果解析为 int。
	Int() (int, error)

	// Int64 将命令结果解析为 int64。
	Int64() (int64, error)

	// Uint64 将命令结果解析为 uint64。
	Uint64() (uint64, error)

	// Float32 将命令结果解析为 float32。
	Float32() (float32, error)

	// Float64 将命令结果解析为 float64。
	Float64() (float64, error)
}

// BoolResult 是 SetNX 命令的执行结果，由具体 Redis 客户端返回的结果对象实现。
type BoolResult interface {
	// Err 返回命令执行的错误。
	Err() error

	// Result 返回命令结果和错误。
	Result() (bool, error)

	// Val 返回命令结果。
	Val() bool

	// String 返回命令的字符串表示。
	String() string
}

// IntResult 是 Exists 命令的执行结果，由具体 Redis 客户端返回的结果对象实现。
type IntResult interface {
	// Err 返回命令执行的错误。
	Err() error

	// Result 返回命令结果和错误。
	Result() (int64, error)

	// Val 返回命令结果。
	Val() int64

	// String 返回命令的字符串表示。
	String() string

	// Uint64 返回 uint64 型命令结果。
	Uint64() (uint64, error)
}

// ScriptResult 是脚本执行结果，由具体 Redis 客户端返回的结果对象实现。
//
// 实现者按自己的 Redis 客户端库返回什么类型，就在取值方法里处理什么类型。
type ScriptResult interface {
	// Err 返回脚本执行的错误。
	Err() error

	// Result 返回脚本执行结果和错误。
	Result() (any, error)

	// Val 返回脚本执行结果。
	Val() any

	// String 返回脚本结果的字符串表示。
	String() string

	// Int 返回整数型脚本结果。
	Int() (int, error)

	// Int64 返回 int64 型脚本结果。
	Int64() (int64, error)

	// Uint64 返回 uint64 型脚本结果。
	Uint64() (uint64, error)

	// Float32 返回 float32 型脚本结果。
	Float32() (float32, error)

	// Float64 返回 float64 型脚本结果。
	Float64() (float64, error)

	// Text 返回字符串型脚本结果。
	Text() (string, error)

	// Bool 返回布尔型脚本结果。
	Bool() (bool, error)

	// Slice 返回数组型脚本结果。
	Slice() ([]any, error)

	// StringSlice 返回字符串切片型脚本结果。
	StringSlice() ([]string, error)

	// Int64Slice 返回 int64 切片型脚本结果。
	Int64Slice() ([]int64, error)

	// Uint64Slice 返回 uint64 切片型脚本结果。
	Uint64Slice() ([]uint64, error)

	// Float32Slice 返回 float32 切片型脚本结果。
	Float32Slice() ([]float32, error)

	// Float64Slice 返回 float64 切片型脚本结果。
	Float64Slice() ([]float64, error)

	// BoolSlice 返回布尔切片型脚本结果。
	BoolSlice() ([]bool, error)
}
