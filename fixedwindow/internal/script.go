package internal

// AllowScript 是固定窗口限流的 Lua 脚本。
//
// 用 window 把时间划分为对齐的固定窗口，窗口编号和计数保存在同一个 HASH 里；
// 当前窗口内计数未达到 maxReq 时计数并返回 1，否则返回 0。窗口时间使用 Redis 服务端时间。
//
// 参数：
//
//	KEYS[1] - 窗口 key
//	ARGV[1] - 窗口时长（毫秒）
//	ARGV[2] - 窗口内允许的最大请求数
const AllowScript = `local key = KEYS[1]
local window = tonumber(ARGV[1])
local maxReq = tonumber(ARGV[2])

local timeParts = redis.call('TIME')
local now = tonumber(timeParts[1]) * 1000 + math.floor(tonumber(timeParts[2]) / 1000)
local bucket = string.format('%.0f', math.floor(now / window))

local currentBucket = redis.call('HGET', key, 'bucket')
local count = tonumber(redis.call('HGET', key, 'count')) or 0
if currentBucket ~= bucket then
	redis.call('HSET', key, 'bucket', bucket, 'count', 0)
	count = 0
end

if count < maxReq then
	redis.call('HINCRBY', key, 'count', 1)
	redis.call('PEXPIRE', key, window + 1000)
	return 1
end
return 0
`
