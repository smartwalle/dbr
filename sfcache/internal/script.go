package internal

// ReleaseScript 是原子释放锁的 Lua 脚本：只释放自己持有的那一份锁。
//
// 参数：
//
//	KEYS[1] - lockKey，分布式锁 key。
//	ARGV[1] - lockValue，当前加载者持有的锁 token。
//
// 原子释放锁：只释放自己持有的那一份锁。
// 返回 1 表示释放成功，返回 0 表示锁已经不属于当前持有者。
const ReleaseScript = `if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("DEL", KEYS[1])
else
	return 0
end
`

// SetValueScript 是在确认加载结果仍有效后写入真实缓存的 Lua 脚本。
//
// 参数：
//
//	KEYS[1] - lockKey，分布式锁 key。
//	KEYS[2] - key，真实缓存 key。
//	KEYS[3] - emptyKey，空结果缓存 key。
//	ARGV[1] - lockValue，当前加载者持有的锁 token。
//	ARGV[2] - value，要写入真实缓存的字节内容。
//	ARGV[3] - expirationMillis，真实缓存过期时间，单位毫秒；小于等于 0 表示不过期。
//
// 在确认加载结果仍有效后写入真实缓存。
const SetValueScript = `if redis.call("GET", KEYS[1]) == ARGV[1] then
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
`

// SetEmptyScript 是在确认加载结果仍有效后写入 emptyKey 的 Lua 脚本。
//
// 参数：
//
//	KEYS[1] - lockKey，分布式锁 key。
//	KEYS[2] - key，真实缓存 key。
//	KEYS[3] - emptyKey，空结果缓存 key。
//	ARGV[1] - lockValue，当前加载者持有的锁 token。
//	ARGV[2] - emptyValue，写入 emptyKey 的标记值。
//	ARGV[3] - expirationMillis，emptyKey 过期时间，单位毫秒；小于等于 0 表示不过期。
//
// 在确认加载结果仍有效后写入 emptyKey。
const SetEmptyScript = `if redis.call("GET", KEYS[1]) == ARGV[1] then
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
`
