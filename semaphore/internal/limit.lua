-- KEYS[1] limit key
-- ARGV[1] initial limit  初始容量
-- 返回当前生效的容量

local limitKey = KEYS[1]

-- 容量还没有记录时写入初始容量，之后以 Redis 里记录的值为准，
-- 这样所有实例读到的都是同一个容量。
redis.call('SETNX', limitKey, ARGV[1])

-- 记录的值不合法时原样返回，由调用方报错。
return redis.call('GET', limitKey)
