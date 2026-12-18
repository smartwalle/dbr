-- 获取锁：锁不存在时写入持有者的 token，并设置过期时间。
-- 返回 1 表示获取成功，返回 0 表示锁已经被别人持有。
if redis.call("SET", KEYS[1], ARGV[1], "PX", ARGV[2], "NX") then
    return 1
end
return 0
