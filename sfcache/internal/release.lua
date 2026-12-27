-- 原子释放锁：只释放自己持有的那一份锁。
-- KEYS[1]: lockKey，分布式锁 key。
-- ARGV[1]: lockValue，当前加载者持有的锁 token。
-- 返回 1 表示释放成功，返回 0 表示锁已经不属于当前持有者。
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("DEL", KEYS[1])
else
	return 0
end
