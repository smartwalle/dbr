-- KEYS[1] scheduled  KEYS[2] inflight  KEYS[3] dead
-- ARGV[1] id  ARGV[2] token  ARGV[3] delay(ms)  ARGV[4] dead(0/1)  ARGV[5] msgKeyPrefix
-- 消息失败：按退避时间重新投递，或送入死信队列。
--
-- 与 ack 一样必须校验令牌，避免过期的失败回调把更新的一次投递重新入队，
-- 或者把已经处理成功的消息再次放回队列。

local scheduledKey = KEYS[1]
local inflightKey = KEYS[2]
local deadKey = KEYS[3]

local id = ARGV[1]
local token = ARGV[2]
local delay = tonumber(ARGV[3]) or 0
local dead = tonumber(ARGV[4]) or 0
local msgKey = ARGV[5] .. id

if redis.call('HGET', msgKey, 'token') ~= token then
	return 0
end

if redis.call('ZREM', inflightKey, id) == 0 then
	redis.call('HDEL', msgKey, 'token')
	return 0
end

-- 这次投递结束了，令牌作废：重新投递时会换一个新令牌
redis.call('HDEL', msgKey, 'token')

local nowParts = redis.call('TIME')
local now = tonumber(nowParts[1]) * 1000 + math.floor(tonumber(nowParts[2]) / 1000)

if dead == 1 then
	-- 进入死信队列，消息内容保留，便于排查
	redis.call('ZADD', deadKey, now, id)
else
	-- 退避后重新投递，消息内容保留
	redis.call('ZADD', scheduledKey, now + delay, id)
end

return 1
