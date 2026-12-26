package internal

import _ "embed"

// AcquireScript 是获取许可的 Lua 脚本：先回收过期许可，再判断还有没有名额。
//
//go:embed acquire.lua
var AcquireScript string

// ReleaseScript 是释放许可的 Lua 脚本：只移除自己持有的那一份。
//
//go:embed release.lua
var ReleaseScript string

// RenewScript 是续租的 Lua 脚本：延长仍在持有中的许可的到期时间。
//
//go:embed renew.lua
var RenewScript string

// LimitScript 是读取当前生效容量的 Lua 脚本：还没有记录容量时写入初始容量。
//
//go:embed limit.lua
var LimitScript string

// CountScript 是统计当前还在有效期内许可数量的 Lua 脚本。
//
//go:embed count.lua
var CountScript string
