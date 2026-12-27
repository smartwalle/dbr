-- KEYS[1] scheduled  KEYS[2] inflight  KEYS[3] dead
-- 返回 {scheduled, inflight, dead}
return {
	redis.call('ZCARD', KEYS[1]),
	redis.call('ZCARD', KEYS[2]),
	redis.call('ZCARD', KEYS[3]),
}
