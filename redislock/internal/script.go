package internal

// AcquireScript 是获取锁的 Lua 脚本：锁不存在时写入持有者的 token，并设置过期时间。
//
// 参数：
//
//	KEYS[1] - 锁的 key
//	ARGV[1] - 持有者 token
//	ARGV[2] - 锁的租约时长（毫秒）
//
// 获取锁：锁不存在时写入持有者的 token，并设置过期时间。
// 返回 1 表示获取成功，返回 0 表示锁已经被别人持有。
//
// 重发保护：key 里的 token 就是自己，说明这条命令是上一次请求的重发
// （客户端没收到响应时会把命令重发一遍），锁其实早就拿到手了。
// 没有这一句的话，重发会因为 NX 失败被当成"没拿到锁"：
// 调用方以为没拿到锁，而锁确实被自己占着，别人全都拿不到，直到租约到期。
const AcquireScript = `if redis.call("GET", KEYS[1]) == ARGV[1] then
    return 1
end

if redis.call("SET", KEYS[1], ARGV[1], "PX", ARGV[2], "NX") then
    return 1
end
return 0
`

// ReleaseScript 是释放锁的 Lua 脚本：只释放自己持有的那一份。
//
// 参数：
//
//	KEYS[1] - 锁的 key
//	ARGV[1] - 持有者 token
//
// 释放锁：只释放自己持有的那一份。
// 返回 1 表示释放成功，返回 0 表示锁已经不属于当前持有者。
const ReleaseScript = `if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("DEL", KEYS[1])
end
return 0
`

// RenewScript 是续期的 Lua 脚本：延长仍在持有中的锁的到期时间。
//
// 参数：
//
//	KEYS[1] - 锁的 key
//	ARGV[1] - 持有者 token
//	ARGV[2] - 新的租约时长（毫秒）
//
// 续期：延长仍在持有中的锁的到期时间。
// 返回 1 表示续期成功，返回 0 表示锁已经不属于当前持有者。
const RenewScript = `if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("PEXPIRE", KEYS[1], ARGV[2])
end
return 0
`
