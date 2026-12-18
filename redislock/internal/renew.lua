-- 续期：延长仍在持有中的锁的到期时间。
-- 返回 1 表示续期成功，返回 0 表示锁已经不属于当前持有者。
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("PEXPIRE", KEYS[1], ARGV[2])
end
return 0
