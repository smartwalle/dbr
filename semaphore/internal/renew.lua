-- KEYS[1] permits key
-- ARGV[1] token       要续租的许可
-- ARGV[2] lease(ms)   新的租约时长
-- 返回 1 表示续租成功，0 表示这份许可已经失效

local key = KEYS[1]
local token = ARGV[1]
local lease = tonumber(ARGV[2])

local nowParts = redis.call('TIME')
local now = tonumber(nowParts[1]) * 1000 + math.floor(tonumber(nowParts[2]) / 1000)

local score = redis.call('ZSCORE', key, token)
if not score then
	-- 许可已经被回收。
	return 0
end
if tonumber(score) <= now then
	-- 租约已经过期，许可不再属于当前持有者。
	return 0
end

redis.call('ZADD', key, now + lease, token)
return 1
