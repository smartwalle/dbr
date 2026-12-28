-- 滑动窗口限流：清理窗口外成员，统计窗口内请求数，未达上限时记录本次请求。
-- KEYS[1] - 窗口 key
-- ARGV[1] - 窗口时长（毫秒）
-- ARGV[2] - 窗口内允许的最大请求数
-- ARGV[3] - 本次请求的唯一标识

local key = KEYS[1]
local window = tonumber(ARGV[1])
local maxReq = tonumber(ARGV[2])
local member = ARGV[3]

-- 用 Redis 服务端时间，避免实例之间的时钟偏差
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
