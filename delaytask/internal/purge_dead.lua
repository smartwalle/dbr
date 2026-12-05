-- KEYS[1] dead
-- ARGV[1] before(ms)  ARGV[2] limit  ARGV[3] msgKeyPrefix
-- 清理指定时间之前的死信消息，返回清理的数量

local deadKey = KEYS[1]
local before = tonumber(ARGV[1]) or 0
local limit = tonumber(ARGV[2]) or 0
local msgPrefix = ARGV[3]

local ids = redis.call('ZRANGEBYSCORE', deadKey, '-inf', before, 'LIMIT', 0, limit)
local count = 0

for _, id in ipairs(ids) do
	if redis.call('ZREM', deadKey, id) == 1 then
		redis.call('DEL', msgPrefix .. id)
		count = count + 1
	end
end

return count
