-- KEYS[1] scheduled  KEYS[2] inflight  KEYS[3] dead
-- ARGV[1] id  ARGV[2] body  ARGV[3] delay(ms)  ARGV[4] maxBodySize(bytes)  ARGV[5] msgKeyPrefix  ARGV[6] lease(ms)
-- 返回 1 表示成功，返回 0 表示消息内容超过大小上限（未做任何修改）。

local scheduledKey = KEYS[1]
local inflightKey = KEYS[2]
local deadKey = KEYS[3]

local id = ARGV[1]
local body = ARGV[2]
local delay = tonumber(ARGV[3]) or 0
local maxBodySize = tonumber(ARGV[4]) or 0
local msgKey = ARGV[5] .. id
-- 租约由调用方保证是正数：它是这条消息被领取后能占住的最长时间。
-- 这里直接存字符串，避免大数字在 Lua 里被转成科学计数法。
local lease = ARGV[6]

-- 大小限制必须在任何写操作之前检查：
-- 否则一次被拒绝的调度会把之前已存在的同 id 消息清掉。
if maxBodySize > 0 and #body > maxBodySize then
	return 0
end

local nowParts = redis.call('TIME')
local now = tonumber(nowParts[1]) * 1000 + math.floor(tonumber(nowParts[2]) / 1000)
if delay < 0 then
	delay = 0
end

-- 重新调度会覆盖消息之前的状态
redis.call('ZREM', inflightKey, id)
redis.call('ZREM', deadKey, id)

-- 消息内容、投递次数、投递令牌一起重置：
-- 旧消费者稍后返回的回调会因为令牌对不上而被丢弃。
redis.call('HSET', msgKey, 'body', body, 'attempts', 0, 'token', '', 'lease', lease)
redis.call('ZADD', scheduledKey, now + delay, id)

return 1
