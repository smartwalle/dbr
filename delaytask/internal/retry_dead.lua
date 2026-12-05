-- KEYS[1] dead  KEYS[2] scheduled
-- ARGV[1] id  ARGV[2] msgKeyPrefix
-- 把死信消息重新放回待触发集合，投递次数重新计数

local deadKey = KEYS[1]
local scheduledKey = KEYS[2]

local id = ARGV[1]
local msgKey = ARGV[2] .. id

if redis.call('ZREM', deadKey, id) == 0 then
	return 0
end

if redis.call('EXISTS', msgKey) == 1 then
	-- 投递次数重新计数，令牌作废
	redis.call('HSET', msgKey, 'attempts', 0, 'token', '')
end

local nowParts = redis.call('TIME')
local now = tonumber(nowParts[1]) * 1000 + math.floor(tonumber(nowParts[2]) / 1000)
redis.call('ZADD', scheduledKey, now, id)

return 1
