package internal

import _ "embed"

// AllowScript 是令牌桶取令牌的 Lua 脚本：按 Redis 服务端时间补充令牌，够 1 个则扣除并返回 1，否则返回 0。
//
//go:embed allow.lua
var AllowScript string
