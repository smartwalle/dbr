-- 释放锁：只释放自己持有的那一份。
-- 返回 1 表示释放成功，返回 0 表示锁已经不属于当前持有者。
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("DEL", KEYS[1])
end
return 0
