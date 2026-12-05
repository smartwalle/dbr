-- KEYS[1] scheduled  KEYS[2] inflight  KEYS[3] dead
-- ARGV[1] msgKeyPrefix  ARGV[2] limit
-- 清空队列：三个索引集合与所有消息自己的 key 一起删掉。
--
-- 一次最多处理 limit 条消息，返回处理的数量。
-- 调用方反复调用直到返回 0：
-- 一次删完整个队列会把 Redis 长时间堵住，分批处理才不会影响其它请求。

local scheduledKey = KEYS[1]
local inflightKey = KEYS[2]
local deadKey = KEYS[3]
local msgPrefix = ARGV[1]
local limit = tonumber(ARGV[2]) or 0

local count = 0
local budget = limit

local function clear(key)
	while budget > 0 do
		local size = budget
		if size > 500 then
			size = 500
		end
		local ids = redis.call('ZRANGE', key, 0, size - 1)
		if #ids == 0 then
			return
		end
		for _, id in ipairs(ids) do
			redis.call('DEL', msgPrefix .. id)
		end
		redis.call('ZREM', key, unpack(ids))
		count = count + #ids
		budget = budget - #ids
	end
end

clear(scheduledKey)
clear(inflightKey)
clear(deadKey)

if count == 0 then
	-- 队列已经空了，把空的索引集合也删掉
	redis.call('DEL', scheduledKey, inflightKey, deadKey)
end

return count
