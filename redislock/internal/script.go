package internal

import _ "embed"

// AcquireScript 是获取锁的 Lua 脚本：锁不存在时写入持有者的 token，并设置过期时间。
//
//go:embed acquire.lua
var AcquireScript string

// ReleaseScript 是释放锁的 Lua 脚本：只释放自己持有的那一份。
//
//go:embed release.lua
var ReleaseScript string

// RenewScript 是续期的 Lua 脚本：延长仍在持有中的锁的到期时间。
//
//go:embed renew.lua
var RenewScript string
