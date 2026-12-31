package redisqueue

import (
	"context"
	"time"

	"github.com/smartwalle/dbr"
)

// Client 是 redisqueue 需要的 Redis 能力。
//
// 嵌入 dbr.Client 是为了用 RunScript 执行 XADD、XGROUP CREATE、XAUTOCLAIM 等脚本；
// XREADGROUP BLOCK 是阻塞命令，Lua 里不能调，所以单独暴露为 XReadGroup。
type Client interface {
	dbr.Client

	// XReadGroup 用 XREADGROUP GROUP group consumer COUNT 1 BLOCK block STREAMS stream >
	// 读取一条新消息，最多阻塞 block。
	//
	// 只读从未投递过的新消息；没有消息时返回空切片和 nil。返回的 Message 只需填 Id、Body，
	// Attempts 由 Consumer 按首次投递置为 1。ctx 取消不能立即打断阻塞读，最迟在 block 到期后返回 ctx 的错误。
	XReadGroup(ctx context.Context, stream, group, consumer string, block time.Duration) ([]Message, error)
}
