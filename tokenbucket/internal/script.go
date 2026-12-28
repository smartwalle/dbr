package internal

// AllowScript 是令牌桶取令牌的 Lua 脚本。
//
// 脚本按 Redis 服务端时间补充令牌：容量 capacity、每秒补充 rate 个令牌，
// 每次请求消耗 requested 个（目前固定为 1）。桶的 tokens 和 refill_time 存在同一个 hash 里。
//
// 参数：
//
//	KEYS[1] - key 名称
//	ARGV[1] - 令牌桶容量
//	ARGV[2] - 每秒生成令牌数量
//	ARGV[3] - 消耗令牌数量
const AllowScript = `local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local requested = tonumber(ARGV[3])

local timeParts = redis.call('TIME')
local now = tonumber(timeParts[1]) * 1000 + math.floor(tonumber(timeParts[2]) / 1000)

local tokens = tonumber(redis.call('HGET', key, 'tokens')) or capacity
local refillTime = tonumber(redis.call('HGET', key, 'refill_time')) or now

local elapsedTime = now - refillTime
local refillTokens = math.min(capacity, tokens + elapsedTime * rate / 1000)
local allowed = refillTokens >= requested

if allowed then
	redis.call('HSET', key, 'tokens', refillTokens - requested, 'refill_time', now)
end

redis.call('EXPIRE', key, math.max(1, math.ceil(capacity * 3 / rate)))
if allowed then
	return 1
end
return 0
`
