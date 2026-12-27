-- KEYS[1] scheduled  KEYS[2] inflight
-- ARGV[1] limit  ARGV[2] defaultLease(ms)  ARGV[3] token  ARGV[4] msgKeyPrefix
-- 返回 {now, nextReadyAt, id1, body1, attempts1, lease1, id2, body2, attempts2, lease2, ...}
--
-- token 由调用方生成，每次领取都不同。
-- 它被记录到消息自己的 key 上，确认与失败时必须带上，用来识别"这是不是本次投递"。

local scheduledKey = KEYS[1]
local inflightKey = KEYS[2]

local limit = tonumber(ARGV[1])
-- 队列的默认租约：消息自己没有设置租约时用它
local defaultLease = tonumber(ARGV[2]) or 0
local token = ARGV[3]
local msgPrefix = ARGV[4]

local nowParts = redis.call('TIME')
local now = tonumber(nowParts[1]) * 1000 + math.floor(tonumber(nowParts[2]) / 1000)

local ids = redis.call('ZRANGEBYSCORE', scheduledKey, '-inf', now, 'LIMIT', 0, limit)
local result = {now, 0}

for _, id in ipairs(ids) do
	if redis.call('ZREM', scheduledKey, id) == 1 then
		local msgKey = msgPrefix .. id
		local values = redis.call('HMGET', msgKey, 'body', 'lease')
		local body = values[1]
		if body then
			-- 每条消息用自己的租约：快的消息挂了能更快被接管，慢的消息不会被提前重投
			-- 租约字段缺失（老版本写入的消息）或非法时，用队列的默认值
			local lease = tonumber(values[2])
			if not lease or lease <= 0 then
				lease = defaultLease
			end
			local attempts = redis.call('HINCRBY', msgKey, 'attempts', 1)
			redis.call('HSET', msgKey, 'token', token)
			redis.call('ZADD', inflightKey, now + lease, id)
			table.insert(result, id)
			table.insert(result, body)
			table.insert(result, attempts)
			table.insert(result, lease)
		else
			-- 消息内容不在了，这条消息没法投递，
			-- 顺手删掉残留的 key，别让它一直占着内存。
			redis.call('DEL', msgKey)
		end
	end
end

local nextValues = redis.call('ZRANGE', scheduledKey, 0, 0, 'WITHSCORES')
if nextValues[2] then
	result[2] = tonumber(nextValues[2]) or 0
end

return result
