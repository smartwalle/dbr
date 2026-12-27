-- 在确认加载结果仍有效后写入 emptyKey。
-- KEYS[1]: lockKey，分布式锁 key。
-- KEYS[2]: key，真实缓存 key。
-- KEYS[3]: emptyKey，空结果缓存 key。
-- ARGV[1]: lockValue，当前加载者持有的锁 token。
-- ARGV[2]: emptyValue，写入 emptyKey 的标记值。
-- ARGV[3]: expirationMillis，emptyKey 过期时间，单位毫秒；小于等于 0 表示不过期。
if redis.call("GET", KEYS[1]) == ARGV[1] then
	redis.call("DEL", KEYS[2])
	if tonumber(ARGV[3]) > 0 then
		redis.call("SET", KEYS[3], ARGV[2], "PX", ARGV[3])
	else
		redis.call("SET", KEYS[3], ARGV[2])
	end
	return 1
else
	return 0
end
