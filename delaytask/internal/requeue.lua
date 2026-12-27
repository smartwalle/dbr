-- KEYS[1] scheduled  KEYS[2] inflight
-- ARGV[1] limit  ARGV[2] msgKeyPrefix
-- 回收租约过期的消息，返回回收的数量。
--
-- 回收时必须清除投递令牌：原来的消费者可能还活着，
-- 它稍后返回的确认/失败回调不应该影响这次重新投递。

local scheduledKey = KEYS[1]
local inflightKey = KEYS[2]
local limit = tonumber(ARGV[1])
local msgPrefix = ARGV[2]

local nowParts = redis.call('TIME')
local now = tonumber(nowParts[1]) * 1000 + math.floor(tonumber(nowParts[2]) / 1000)

local ids = redis.call('ZRANGEBYSCORE', inflightKey, '-inf', now, 'LIMIT', 0, limit)
local count = 0

for _, id in ipairs(ids) do
	if redis.call('ZREM', inflightKey, id) == 1 then
		local msgKey = msgPrefix .. id
		-- 消息还在说明确实没处理完，可以重新投递；
		-- 消息已经不在说明处理完了，只是租约记录残留，直接丢弃。
		if redis.call('EXISTS', msgKey) == 1 then
			redis.call('HDEL', msgKey, 'token')
			redis.call('ZADD', scheduledKey, now, id)
			count = count + 1
		end
	end
end

return count
