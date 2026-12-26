-- KEYS[1] limit key
-- ARGV[1] initial limit  初始容量
-- 返回当前生效的容量

local limitKey = KEYS[1]

-- 容量还没有记录时写入初始容量，之后以 Redis 里记录的值为准，
-- 这样所有实例读到的都是同一个容量。
redis.call('SETNX', limitKey, ARGV[1])

local limit = tonumber(redis.call('GET', limitKey))
if not limit or limit <= 0 or limit ~= math.floor(limit) then
	-- 记录的容量被改坏了：兜底成初始容量并写回 Redis，
	-- 和申请许可时的处理保持一致，各个实例看到的还是同一个容量。
	redis.call('SET', limitKey, ARGV[1])
	return ARGV[1]
end
return limit
