package internal

import (
	_ "embed"

	"github.com/redis/go-redis/v9"
)

//go:embed acquire.lua
var acquireScriptSource string

// AcquireScript 获取许可：先回收过期许可，再判断还有没有名额。
var AcquireScript = redis.NewScript(acquireScriptSource)

//go:embed release.lua
var releaseScriptSource string

// ReleaseScript 释放许可：只移除自己持有的那一份。
var ReleaseScript = redis.NewScript(releaseScriptSource)

//go:embed renew.lua
var renewScriptSource string

// RenewScript 续租：延长仍在持有中的许可的到期时间。
var RenewScript = redis.NewScript(renewScriptSource)

//go:embed limit.lua
var limitScriptSource string

// LimitScript 读取当前生效的容量：还没有记录容量时写入初始容量。
var LimitScript = redis.NewScript(limitScriptSource)

//go:embed count.lua
var countScriptSource string

// CountScript 统计当前还在有效期内的许可数量。
var CountScript = redis.NewScript(countScriptSource)
