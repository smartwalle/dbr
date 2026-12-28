package internal

// AllowScript 是滑动窗口限流的 Lua 脚本。
//
// 每次请求向 ZSET 写入一个带当前时间的 member，并先清掉窗口外的成员。
// 窗口内成员数未达到 maxReq 时记录本次请求并返回 1，否则返回 0。
//
// 参数：
//
//	KEYS[1] - 窗口 key
//	ARGV[1] - 窗口时长（毫秒）
//	ARGV[2] - 窗口内允许的最大请求数
//	ARGV[3] - 本次请求的唯一标识
const AllowScript = `local key = KEYS[1]
local window = tonumber(ARGV[1])
local maxReq = tonumber(ARGV[2])
local member = ARGV[3]

local timeParts = redis.call('TIME')
local now = tonumber(timeParts[1]) * 1000 + math.floor(tonumber(timeParts[2]) / 1000)

redis.call('ZREMRANGEBYSCORE', key, '-inf', now - window)
local count = redis.call('ZCARD', key)
if count < maxReq then
	redis.call('ZADD', key, now, member)
	redis.call('PEXPIRE', key, window + 1000)
	return 1
end
return 0
`
