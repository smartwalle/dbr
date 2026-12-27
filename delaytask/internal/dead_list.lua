-- KEYS[1] dead 死信队列 key
-- ARGV[1] limit
-- ARGV[2] msgKeyPrefix
-- 返回平铺数组：{id1, body1, attempts1, id2, body2, attempts2, ...}
local ids = redis.call('ZRANGE', KEYS[1], 0, tonumber(ARGV[1]) - 1)
local result = {}
for _, id in ipairs(ids) do
	local msgKey = ARGV[2] .. id
	local values = redis.call('HMGET', msgKey, 'body', 'attempts')
	table.insert(result, id)
	table.insert(result, values[1] or '')
	table.insert(result, values[2] or '0')
end
return result
