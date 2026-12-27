-- KEYS[1] inflight
-- ARGV[1] id  ARGV[2] token  ARGV[3] msgKeyPrefix
-- 确认消息完成。
--
-- 必须同时满足两个条件才删除数据：
--   1. 令牌与当前有效令牌一致，说明这次确认属于本次投递；
--   2. 消息确实还在 inflight 中，说明本次投递没有被顶替。
-- 否则这是一次过期的确认（消息已被重新调度、重新领取或租约过期回收），
-- 此时删除数据会把更新的一次投递误删，因此直接返回 0。

local inflightKey = KEYS[1]

local id = ARGV[1]
local token = ARGV[2]
local msgKey = ARGV[3] .. id

if redis.call('HGET', msgKey, 'token') ~= token then
	return 0
end

if redis.call('ZREM', inflightKey, id) == 0 then
	redis.call('HDEL', msgKey, 'token')
	return 0
end

redis.call('DEL', msgKey)

return 1
