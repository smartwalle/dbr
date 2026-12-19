-- KEYS[1] inflight
-- ARGV[1] defaultLease(ms)  ARGV[2] msgKeyPrefix  ARGV[3..] id,token 成对出现
-- 延长仍然在处理中的消息的租约，返回续期成功的数量。
--
-- 必须校验令牌：只有仍然持有该消息的实例才能续期，
-- 避免一个已经失去消息的实例把别人的租约续长。

local inflightKey = KEYS[1]
-- 队列的默认租约：消息自己没有设置租约时用它
local defaultLease = tonumber(ARGV[1]) or 0
local msgPrefix = ARGV[2]

local nowParts = redis.call('TIME')
local now = tonumber(nowParts[1]) * 1000 + math.floor(tonumber(nowParts[2]) / 1000)

local count = 0
local i = 3
while i + 1 <= #ARGV do
	local id = ARGV[i]
	local token = ARGV[i+1]
	local values = redis.call('HMGET', msgPrefix .. id, 'token', 'lease')
	if values[1] == token then
		if redis.call('ZSCORE', inflightKey, id) then
			-- 续期用消息自己的租约，不能把它缩短
			-- 租约字段缺失（老版本写入的消息）或非法时，用队列的默认值
			local lease = tonumber(values[2])
			if not lease or lease <= 0 then
				lease = defaultLease
			end
			redis.call('ZADD', inflightKey, now + lease, id)
			count = count + 1
		end
	end
	i = i + 2
end

return count
