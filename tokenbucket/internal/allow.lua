-- 令牌桶取令牌：按 Redis 服务端时间补充令牌，够 1 个则扣除并返回 1，否则返回 0。
-- KEYS[1] - key 名称
-- ARGV[1] - 令牌桶容量
-- ARGV[2] - 每秒生成令牌数量
-- ARGV[3] - 消耗令牌数量

local key = KEYS[1]
local capacity = tonumber(ARGV[1]) -- 令牌桶容量
local rate = tonumber(ARGV[2]) -- 每秒生成令牌数量
local requested = tonumber(ARGV[3]) -- 消耗令牌数量

-- 用 Redis 服务端时间，避免实例之间的时钟偏差
local timeParts = redis.call('TIME')
local now = tonumber(timeParts[1]) * 1000 + math.floor(tonumber(timeParts[2]) / 1000)

-- 获取桶中剩余的令牌数量
local tokens = tonumber(redis.call('HGET', key, 'tokens')) or capacity
-- 获取上次填充令牌桶的时间
local refillTime = tonumber(redis.call('HGET', key, 'refill_time')) or now
-- 计算当前时间和上次填充令牌的时间差
local elapsedTime = now - refillTime
-- 计算出当前令牌桶剩余数量
local refillTokens = math.min(capacity, tokens + elapsedTime * rate / 1000)
-- 是否有足够的令牌
local allowed = refillTokens >= requested

if allowed then
	-- 更新令牌信息
	redis.call('HSET', key, 'tokens', refillTokens - requested, 'refill_time', now)
end

-- 设置 key 的过期时间，为令牌桶填充满需要的时间乘以3
redis.call('EXPIRE', key, math.max(1, math.ceil(capacity * 3 / rate)))

return allowed
