-- KEYS[1] permits key
-- 返回当前还在有效期内的许可数量：集合里可能残留已过期的成员，只统计还没到期的那部分。
--
-- 过期判定和 acquire / release / renew 保持一致：到期时间 <= 当前时间就算过期，
-- 所以有效范围是 (now, +inf]，左边必须是开区间。

local key = KEYS[1]

local nowParts = redis.call('TIME')
local now = tonumber(nowParts[1]) * 1000 + math.floor(tonumber(nowParts[2]) / 1000)

return redis.call('ZCOUNT', key, '(' .. string.format('%.0f', now), '+inf')
