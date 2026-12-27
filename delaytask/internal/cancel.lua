-- KEYS[1] scheduled  KEYS[2] inflight  KEYS[3] dead
-- ARGV[1] id  ARGV[2] msgKeyPrefix
-- 取消消息：清掉它在各个集合里的记录，以及它自己的 key。

local scheduledKey = KEYS[1]
local inflightKey = KEYS[2]
local deadKey = KEYS[3]

local id = ARGV[1]
local msgKey = ARGV[2] .. id

local removed = redis.call('ZREM', scheduledKey, id)
removed = removed + redis.call('ZREM', inflightKey, id)
removed = removed + redis.call('ZREM', deadKey, id)
-- 消息内容、投递次数、令牌一起删除
redis.call('DEL', msgKey)

if removed > 0 then
	return 1
end

return 0
