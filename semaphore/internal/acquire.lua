-- KEYS[1] permits key
-- KEYS[2] limit key
-- ARGV[1] initial limit  初始容量，Redis 里还没有记录容量时写入一次
-- ARGV[2] lease(ms)       许可的租约时长
-- ARGV[3] token           本次许可的唯一标识
-- 返回 1 表示拿到许可，0 表示容量已满

local key = KEYS[1]
local limitKey = KEYS[2]
local initialLimit = tonumber(ARGV[1])
local lease = tonumber(ARGV[2])
local token = ARGV[3]

-- 容量以 Redis 里记录的为准，所有实例看到的是同一个值。
local limit = tonumber(redis.call('GET', limitKey))
if not limit or limit <= 0 or limit ~= math.floor(limit) then
	-- 还没有记录容量时写入初始容量，只写一次：
	-- SETNX 保证并发下只有一个实例写入成功。
	if redis.call('SETNX', limitKey, ARGV[1]) == 1 then
		limit = initialLimit
	else
		-- 并发时别的实例先写进去了，重新读一次。
		limit = tonumber(redis.call('GET', limitKey))
	end
end

-- 记录的容量被改坏了（绕过了接口写进非法值）：兜底成初始容量，
-- 并把它写回 Redis，各个实例看到的还是同一个容量。
-- Lua 脚本在 Redis 里是原子执行的，中间不会有别的命令插进来，
-- 所以这里直接覆盖不会误伤并发执行的 UpdateLimit。
if not limit or limit <= 0 or limit ~= math.floor(limit) then
	redis.call('SET', limitKey, ARGV[1])
	limit = initialLimit
end

local nowParts = redis.call('TIME')
local now = tonumber(nowParts[1]) * 1000 + math.floor(tonumber(nowParts[2]) / 1000)

-- 回收租约已经到期的许可，持有者崩溃或任务超时后名额自动回到池子里。
redis.call('ZREMRANGEBYSCORE', key, '-inf', now)

-- 重发保护：集合里已经有同一个 token，说明这条命令是上一次请求的重发
-- （客户端没收到响应时会把命令重发一遍），许可其实早就拿到手了。
-- 没有这一句的话，重发会被当成"容量已满"返回 0：调用方以为没拿到许可，
-- 而 Redis 里的名额已经被这次重发白占了，要等到租约到期才释放。
if redis.call('ZSCORE', key, token) then
	return 1
end

if redis.call('ZCARD', key) >= limit then
	return 0
end

redis.call('ZADD', key, now + lease, token)
return 1
