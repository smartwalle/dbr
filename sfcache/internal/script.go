package internal

import _ "embed"

// ReleaseScript 是原子释放锁的 Lua 脚本：只释放自己持有的那一份锁。
//
//go:embed release.lua
var ReleaseScript string

// SetValueScript 是在确认加载结果仍有效后写入真实缓存的 Lua 脚本。
//
//go:embed set_value.lua
var SetValueScript string

// SetEmptyScript 是在确认加载结果仍有效后写入 emptyKey 的 Lua 脚本。
//
//go:embed set_empty.lua
var SetEmptyScript string
