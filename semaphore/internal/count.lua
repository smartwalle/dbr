-- KEYS[1] permits key
-- 返回当前还在有效期内的许可数量：集合里可能残留已过期的成员，所以要减掉已过期的部分。

local key = KEYS[1]

local nowParts = redis.call('TIME')
local now = tonumber(nowParts[1]) * 1000 + math.floor(tonumber(nowParts[2]) / 1000)

local total = redis.call('ZCARD', key)
local expired = redis.call('ZCOUNT', key, '-inf', now)

return total - expired
