-- 获取锁：锁不存在时写入持有者的 token，并设置过期时间。
-- 返回 1 表示获取成功，返回 0 表示锁已经被别人持有。

-- 重发保护：key 里的 token 就是自己，说明这条命令是上一次请求的重发
-- （客户端没收到响应时会把命令重发一遍），锁其实早就拿到手了。
-- 没有这一句的话，重发会因为 NX 失败被当成"没拿到锁"：
-- 调用方以为没拿到锁，而锁确实被自己占着，别人全都拿不到，直到租约到期。
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return 1
end

if redis.call("SET", KEYS[1], ARGV[1], "PX", ARGV[2], "NX") then
    return 1
end
return 0
