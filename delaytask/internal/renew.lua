-- KEYS[1] inflight
-- ARGV[1] lease(ms)  ARGV[2] msgKeyPrefix  ARGV[3..] id,token 成对出现
-- 延长仍然在处理中的消息的租约，返回续期成功的数量。
--
-- 必须校验令牌：只有仍然持有该消息的实例才能续期，
-- 避免一个已经失去消息的实例把别人的租约续长。

local inflightKey = KEYS[1]
local lease = tonumber(ARGV[1]) or 0
local msgPrefix = ARGV[2]

local nowParts = redis.call('TIME')
local now = tonumber(nowParts[1]) * 1000 + math.floor(tonumber(nowParts[2]) / 1000)

local count = 0
local i = 3
while i + 1 <= #ARGV do
	local id = ARGV[i]
	local token = ARGV[i+1]
	if redis.call('HGET', msgPrefix .. id, 'token') == token then
		if redis.call('ZSCORE', inflightKey, id) then
			redis.call('ZADD', inflightKey, now + lease, id)
			count = count + 1
		end
	end
	i = i + 2
end

return count
