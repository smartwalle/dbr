package internal

import _ "embed"

// AllowScript 是滑动窗口限流的 Lua 脚本：清理窗口外成员，统计窗口内请求数，未达上限时记录本次请求。
//
//go:embed allow.lua
var AllowScript string
