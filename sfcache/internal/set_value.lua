-- 在确认加载结果仍有效后写入真实缓存。
-- KEYS[1]: lockKey，分布式锁 key。
-- KEYS[2]: key，真实缓存 key。
-- KEYS[3]: emptyKey，空结果缓存 key。
-- ARGV[1]: lockValue，当前加载者持有的锁 token。
-- ARGV[2]: value，要写入真实缓存的字节内容。
-- ARGV[3]: expirationMillis，真实缓存过期时间，单位毫秒；小于等于 0 表示不过期。
if redis.call("GET", KEYS[1]) == ARGV[1] then
	if tonumber(ARGV[3]) > 0 then
		redis.call("SET", KEYS[2], ARGV[2], "PX", ARGV[3])
	else
		redis.call("SET", KEYS[2], ARGV[2])
	end
	redis.call("DEL", KEYS[3])
	return 1
else
	return 0
end
