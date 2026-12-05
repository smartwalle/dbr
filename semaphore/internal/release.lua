-- KEYS[1] permits key
-- ARGV[1] token  要释放的许可
-- 返回 1 表示释放成功，0 表示这份许可已经失效
--
-- 按 token 精确删除，只会删掉自己持有的那一份。

local key = KEYS[1]
local token = ARGV[1]

local nowParts = redis.call('TIME')
local now = tonumber(nowParts[1]) * 1000 + math.floor(tonumber(nowParts[2]) / 1000)

local score = redis.call('ZSCORE', key, token)
if not score or tonumber(score) <= now then
	-- 许可已经被回收，或者租约已经过期。
	return 0
end

return redis.call('ZREM', key, token)
