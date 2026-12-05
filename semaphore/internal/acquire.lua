-- KEYS[1] permits key
-- ARGV[1] limit       信号量容量
-- ARGV[2] lease(ms)   许可的租约时长
-- ARGV[3] token       本次许可的唯一标识
-- 返回 1 表示拿到许可，0 表示容量已满

local key = KEYS[1]
local limit = tonumber(ARGV[1])
local lease = tonumber(ARGV[2])
local token = ARGV[3]

local nowParts = redis.call('TIME')
local now = tonumber(nowParts[1]) * 1000 + math.floor(tonumber(nowParts[2]) / 1000)

-- 回收租约已经到期的许可，持有者崩溃或任务超时后名额自动回到池子里。
redis.call('ZREMRANGEBYSCORE', key, '-inf', now)

if redis.call('ZCARD', key) >= limit then
	return 0
end

redis.call('ZADD', key, now + lease, token)
return 1
