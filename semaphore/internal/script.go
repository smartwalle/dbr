package internal

// AcquireScript 是获取许可的 Lua 脚本：先回收过期许可，再判断还有没有名额。
//
// 参数：
//
//	KEYS[1] - permits key
//	KEYS[2] - limit key
//	ARGV[1] - initial limit  初始容量，Redis 里还没有记录容量时写入一次
//	ARGV[2] - lease(ms)       许可的租约时长
//	ARGV[3] - token           本次许可的唯一标识
//
// 返回 1 表示拿到许可，0 表示容量已满
//
// 容量以 Redis 里记录的为准，所有实例看到的是同一个值。
//
// 还没有记录容量时写入初始容量，只写一次：
// SETNX 保证并发下只有一个实例写入成功。
//
// 并发时别的实例先写进去了，重新读一次。
//
// 记录的容量被改坏了（绕过了接口写进非法值）：兜底成初始容量，
// 并把它写回 Redis，各个实例看到的还是同一个容量。
// Lua 脚本在 Redis 里是原子执行的，中间不会有别的命令插进来，
// 所以这里直接覆盖不会误伤并发执行的 UpdateLimit。
//
// 回收租约已经到期的许可，持有者崩溃或任务超时后名额自动回到池子里。
//
// 重发保护：集合里已经有同一个 token，说明这条命令是上一次请求的重发
// （客户端没收到响应时会把命令重发一遍），许可其实早就拿到手了。
// 没有这一句的话，重发会被当成"容量已满"返回 0：调用方以为没拿到许可，
// 而 Redis 里的名额已经被这次重发白占了，要等到租约到期才释放。
const AcquireScript = `local key = KEYS[1]
local limitKey = KEYS[2]
local initialLimit = tonumber(ARGV[1])
local lease = tonumber(ARGV[2])
local token = ARGV[3]

local limit = tonumber(redis.call('GET', limitKey))
if not limit or limit <= 0 or limit ~= math.floor(limit) then
	if redis.call('SETNX', limitKey, ARGV[1]) == 1 then
		limit = initialLimit
	else
		limit = tonumber(redis.call('GET', limitKey))
	end
end

if not limit or limit <= 0 or limit ~= math.floor(limit) then
	redis.call('SET', limitKey, ARGV[1])
	limit = initialLimit
end

local nowParts = redis.call('TIME')
local now = tonumber(nowParts[1]) * 1000 + math.floor(tonumber(nowParts[2]) / 1000)

redis.call('ZREMRANGEBYSCORE', key, '-inf', now)

if redis.call('ZSCORE', key, token) then
	return 1
end

if redis.call('ZCARD', key) >= limit then
	return 0
end

redis.call('ZADD', key, now + lease, token)
return 1
`

// ReleaseScript 是释放许可的 Lua 脚本：只移除自己持有的那一份。
//
// 参数：
//
//	KEYS[1] - permits key
//	ARGV[1] - token  要释放的许可
//
// 返回 1 表示释放成功，0 表示这份许可已经失效
//
// 按 token 精确删除，只会删掉自己持有的那一份。
//
// 许可已经被回收，或者租约已经过期。
const ReleaseScript = `local key = KEYS[1]
local token = ARGV[1]

local nowParts = redis.call('TIME')
local now = tonumber(nowParts[1]) * 1000 + math.floor(tonumber(nowParts[2]) / 1000)

local score = redis.call('ZSCORE', key, token)
if not score or tonumber(score) <= now then
	return 0
end

return redis.call('ZREM', key, token)
`

// RenewScript 是续租的 Lua 脚本：延长仍在持有中的许可的到期时间。
//
// 参数：
//
//	KEYS[1] - permits key
//	ARGV[1] - token       要续租的许可
//	ARGV[2] - lease(ms)   新的租约时长
//
// 返回 1 表示续租成功，0 表示这份许可已经失效
//
// 许可已经被回收。
//
// 租约已经过期，许可不再属于当前持有者。
const RenewScript = `local key = KEYS[1]
local token = ARGV[1]
local lease = tonumber(ARGV[2])

local nowParts = redis.call('TIME')
local now = tonumber(nowParts[1]) * 1000 + math.floor(tonumber(nowParts[2]) / 1000)

local score = redis.call('ZSCORE', key, token)
if not score then
	return 0
end
if tonumber(score) <= now then
	return 0
end

redis.call('ZADD', key, now + lease, token)
return 1
`

// LimitScript 是读取当前生效容量的 Lua 脚本：还没有记录容量时写入初始容量。
//
// 参数：
//
//	KEYS[1] - limit key
//	ARGV[1] - initial limit  初始容量
//
// 返回当前生效的容量
//
// 容量还没有记录时写入初始容量，之后以 Redis 里记录的值为准，
// 这样所有实例读到的都是同一个容量。
//
// 记录的容量被改坏了：兜底成初始容量并写回 Redis，
// 和申请许可时的处理保持一致，各个实例看到的还是同一个容量。
const LimitScript = `local limitKey = KEYS[1]

redis.call('SETNX', limitKey, ARGV[1])

local limit = tonumber(redis.call('GET', limitKey))
if not limit or limit <= 0 or limit ~= math.floor(limit) then
	redis.call('SET', limitKey, ARGV[1])
	return ARGV[1]
end
return limit
`

// CountScript 是统计当前还在有效期内许可数量的 Lua 脚本。
//
// 参数：
//
//	KEYS[1] - permits key
//
// 返回当前还在有效期内的许可数量：集合里可能残留已过期的成员，只统计还没到期的那部分。
//
// 过期判定和 acquire / release / renew 保持一致：到期时间 <= 当前时间就算过期，
// 所以有效范围是 (now, +inf]，左边必须是开区间。
const CountScript = `local key = KEYS[1]

local nowParts = redis.call('TIME')
local now = tonumber(nowParts[1]) * 1000 + math.floor(tonumber(nowParts[2]) / 1000)

return redis.call('ZCOUNT', key, '(' .. string.format('%.0f', now), '+inf')
`
