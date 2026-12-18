package internal

import (
	_ "embed"

	"github.com/redis/go-redis/v9"
)

//go:embed acquire.lua
var acquireScriptSource string

// AcquireScript 获取锁：锁不存在时写入持有者的 token，并设置过期时间。
var AcquireScript = redis.NewScript(acquireScriptSource)

//go:embed release.lua
var releaseScriptSource string

// ReleaseScript 释放锁：只释放自己持有的那一份。
var ReleaseScript = redis.NewScript(releaseScriptSource)

//go:embed renew.lua
var renewScriptSource string

// RenewScript 续期：延长仍在持有中的锁的到期时间。
var RenewScript = redis.NewScript(renewScriptSource)
