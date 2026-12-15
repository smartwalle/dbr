-- KEYS[1] permits key
-- KEYS[2] limit key
-- ARGV[1] initial limit  初始容量，Redis 里还没有记录容量时写入一次
-- ARGV[2] lease(ms)       许可的租约时长
-- ARGV[3] token           本次许可的唯一标识
-- 返回 1 表示拿到许可，0 表示容量已满，-1 表示容量不可用

local key = KEYS[1]
local limitKey = KEYS[2]
local initialLimit = tonumber(ARGV[1])
local lease = tonumber(ARGV[2])
local token = ARGV[3]

-- 容量以 Redis 里记录的为准，所有实例看到的是同一个值。
local limit = tonumber(redis.call('GET', limitKey))
if not limit or limit <= 0 then
	-- 还没有记录容量时写入初始容量，只写一次：
	-- SETNX 保证并发下只有一个实例写入成功。
	if redis.call('SETNX', limitKey, ARGV[1]) == 1 then
		limit = initialLimit
	else
		-- 并发时别的实例先写进去了，重新读一次。
		limit = tonumber(redis.call('GET', limitKey))
	end
end

-- 容量还是不可用，说明记录的容量被改坏了，返回错误由调用方处理，不在这里兜底。
if not limit or limit <= 0 then
	return -1
end

local nowParts = redis.call('TIME')
local now = tonumber(nowParts[1]) * 1000 + math.floor(tonumber(nowParts[2]) / 1000)

-- 回收租约已经到期的许可，持有者崩溃或任务超时后名额自动回到池子里。
redis.call('ZREMRANGEBYSCORE', key, '-inf', now)

if redis.call('ZCARD', key) >= limit then
	return 0
end

redis.call('ZADD', key, now + lease, token)
return 1
