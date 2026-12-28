package internal

// AllowScript 是令牌桶取令牌的 Lua 脚本。
//
// 采用 GCRA（Generic Cell Rate Algorithm）：容量 capacity 对应 burst，每秒补充 rate 个令牌，
// 每次请求消耗 requested 个（目前固定为 1）；Redis 里只保存一个理论到达时间 TAT。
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

local interval = 1000 * requested / rate
local burstOffset = 1000 * capacity / rate

local tat = tonumber(redis.call('GET', key))
if not tat then
	tat = now
end

local newTat = math.max(tat, now) + interval
if now < newTat - burstOffset then
	redis.call('EXPIRE', key, math.max(1, math.ceil(capacity * 3 / rate)))
	return 0
end

redis.call('SET', key, tostring(newTat), 'EX', math.max(1, math.ceil(capacity * 3 / rate)))
return 1
`
