package internal

// ScheduleScript 调度消息：写入消息内容并加入待触发集合。
//
// 参数：
//
//	KEYS[1] - scheduled
//	KEYS[2] - inflight
//	KEYS[3] - dead
//	ARGV[1] - id
//	ARGV[2] - body
//	ARGV[3] - delay(ms)
//	ARGV[4] - maxBodySize(bytes)
//	ARGV[5] - msgKeyPrefix
//	ARGV[6] - lease(ms)
//
// 返回 1 表示成功，返回 0 表示消息内容超过大小上限（未做任何修改）。
//
// 租约由调用方保证是正数：它是这条消息被领取后能占住的最长时间。
// 这里直接存字符串，避免大数字在 Lua 里被转成科学计数法。
//
// 大小限制必须在任何写操作之前检查：
// 否则一次被拒绝的调度会把之前已存在的同 id 消息清掉。
//
// 重新调度会覆盖消息之前的状态
//
// 消息内容、投递次数、投递令牌一起重置：
// 旧消费者稍后返回的回调会因为令牌对不上而被丢弃。
const ScheduleScript = `local scheduledKey = KEYS[1]
local inflightKey = KEYS[2]
local deadKey = KEYS[3]

local id = ARGV[1]
local body = ARGV[2]
local delay = tonumber(ARGV[3]) or 0
local maxBodySize = tonumber(ARGV[4]) or 0
local msgKey = ARGV[5] .. id
local lease = ARGV[6]

if maxBodySize > 0 and #body > maxBodySize then
	return 0
end

local nowParts = redis.call('TIME')
local now = tonumber(nowParts[1]) * 1000 + math.floor(tonumber(nowParts[2]) / 1000)
if delay < 0 then
	delay = 0
end

redis.call('ZREM', inflightKey, id)
redis.call('ZREM', deadKey, id)

redis.call('HSET', msgKey, 'body', body, 'attempts', 0, 'token', '', 'lease', lease)
redis.call('ZADD', scheduledKey, now + delay, id)

return 1
`

// CancelScript 取消消息：清理待触发、inflight、死信中的所有痕迹。
//
// 参数：
//
//	KEYS[1] - scheduled
//	KEYS[2] - inflight
//	KEYS[3] - dead
//	ARGV[1] - id
//	ARGV[2] - msgKeyPrefix
//
// 取消消息：清掉它在各个集合里的记录，以及它自己的 key。
//
// 消息内容、投递次数、令牌一起删除
const CancelScript = `local scheduledKey = KEYS[1]
local inflightKey = KEYS[2]
local deadKey = KEYS[3]

local id = ARGV[1]
local msgKey = ARGV[2] .. id

local removed = redis.call('ZREM', scheduledKey, id)
removed = removed + redis.call('ZREM', inflightKey, id)
removed = removed + redis.call('ZREM', deadKey, id)
redis.call('DEL', msgKey)

if removed > 0 then
	return 1
end

return 0
`

// AcquireScript 领取到期消息，并给每个消息发放租约。
//
// 参数：
//
//	KEYS[1] - scheduled
//	KEYS[2] - inflight
//	ARGV[1] - limit
//	ARGV[2] - defaultLease(ms)
//	ARGV[3] - token
//	ARGV[4] - msgKeyPrefix
//
// 返回 {now, nextReadyAt, id1, body1, attempts1, lease1, id2, body2, attempts2, lease2, ...}
//
// token 由调用方生成，每次领取都不同。
// 它被记录到消息自己的 key 上，确认与失败时必须带上，用来识别"这是不是本次投递"。
//
// 队列的默认租约：消息自己没有设置租约时用它
//
// 每条消息用自己的租约：快的消息挂了能更快被接管，慢的消息不会被提前重投
// 租约字段缺失（老版本写入的消息）或非法时，用队列的默认值
//
// 消息内容不在了，这条消息没法投递，
// 顺手删掉残留的 key，别让它一直占着内存。
const AcquireScript = `local scheduledKey = KEYS[1]
local inflightKey = KEYS[2]

local limit = tonumber(ARGV[1])
local defaultLease = tonumber(ARGV[2]) or 0
local token = ARGV[3]
local msgPrefix = ARGV[4]

local nowParts = redis.call('TIME')
local now = tonumber(nowParts[1]) * 1000 + math.floor(tonumber(nowParts[2]) / 1000)

local ids = redis.call('ZRANGEBYSCORE', scheduledKey, '-inf', now, 'LIMIT', 0, limit)
local result = {now, 0}

for _, id in ipairs(ids) do
	if redis.call('ZREM', scheduledKey, id) == 1 then
		local msgKey = msgPrefix .. id
		local values = redis.call('HMGET', msgKey, 'body', 'lease')
		local body = values[1]
		if body then
			local lease = tonumber(values[2])
			if not lease or lease <= 0 then
				lease = defaultLease
			end
			local attempts = redis.call('HINCRBY', msgKey, 'attempts', 1)
			redis.call('HSET', msgKey, 'token', token)
			redis.call('ZADD', inflightKey, now + lease, id)
			table.insert(result, id)
			table.insert(result, body)
			table.insert(result, attempts)
			table.insert(result, lease)
		else
			redis.call('DEL', msgKey)
		end
	end
end

local nextValues = redis.call('ZRANGE', scheduledKey, 0, 0, 'WITHSCORES')
if nextValues[2] then
	result[2] = tonumber(nextValues[2]) or 0
end

return result
`

// AckScript 确认消息完成：彻底删除消息。
//
// 参数：
//
//	KEYS[1] - inflight
//	ARGV[1] - id
//	ARGV[2] - token
//	ARGV[3] - msgKeyPrefix
//
// 确认消息完成。
//
// 必须同时满足两个条件才删除数据：
// 1. 令牌与当前有效令牌一致，说明这次确认属于本次投递；
// 2. 消息确实还在 inflight 中，说明本次投递没有被顶替。
// 否则这是一次过期的确认（消息已被重新调度、重新领取或租约过期回收），
// 此时删除数据会把更新的一次投递误删，因此直接返回 0。
const AckScript = `local inflightKey = KEYS[1]

local id = ARGV[1]
local token = ARGV[2]
local msgKey = ARGV[3] .. id

if redis.call('HGET', msgKey, 'token') ~= token then
	return 0
end

if redis.call('ZREM', inflightKey, id) == 0 then
	redis.call('HDEL', msgKey, 'token')
	return 0
end

redis.call('DEL', msgKey)

return 1
`

// NackScript 消息失败：按退避时间重新投递，或送入死信队列。
//
// 参数：
//
//	KEYS[1] - scheduled
//	KEYS[2] - inflight
//	KEYS[3] - dead
//	ARGV[1] - id
//	ARGV[2] - token
//	ARGV[3] - delay(ms)
//	ARGV[4] - dead(0/1)
//	ARGV[5] - msgKeyPrefix
//
// 消息失败：按退避时间重新投递，或送入死信队列。
//
// 与 ack 一样必须校验令牌，避免过期的失败回调把更新的一次投递重新入队，
// 或者把已经处理成功的消息再次放回队列。
//
// 这次投递结束了，令牌作废：重新投递时会换一个新令牌
//
// 进入死信队列，消息内容保留，便于排查
//
// 退避后重新投递，消息内容保留
const NackScript = `local scheduledKey = KEYS[1]
local inflightKey = KEYS[2]
local deadKey = KEYS[3]

local id = ARGV[1]
local token = ARGV[2]
local delay = tonumber(ARGV[3]) or 0
local dead = tonumber(ARGV[4]) or 0
local msgKey = ARGV[5] .. id

if redis.call('HGET', msgKey, 'token') ~= token then
	return 0
end

if redis.call('ZREM', inflightKey, id) == 0 then
	redis.call('HDEL', msgKey, 'token')
	return 0
end

redis.call('HDEL', msgKey, 'token')

local nowParts = redis.call('TIME')
local now = tonumber(nowParts[1]) * 1000 + math.floor(tonumber(nowParts[2]) / 1000)

if dead == 1 then
	redis.call('ZADD', deadKey, now, id)
else
	redis.call('ZADD', scheduledKey, now + delay, id)
end

return 1
`

// RequeueScript 回收租约过期的消息，重新放回待触发集合。
//
// 参数：
//
//	KEYS[1] - scheduled
//	KEYS[2] - inflight
//	ARGV[1] - limit
//	ARGV[2] - msgKeyPrefix
//
// 回收租约过期的消息，返回回收的数量。
//
// 回收时必须清除投递令牌：原来的消费者可能还活着，
// 它稍后返回的确认/失败回调不应该影响这次重新投递。
//
// 消息还在说明确实没处理完，可以重新投递；
// 消息已经不在说明处理完了，只是租约记录残留，直接丢弃。
const RequeueScript = `local scheduledKey = KEYS[1]
local inflightKey = KEYS[2]
local limit = tonumber(ARGV[1])
local msgPrefix = ARGV[2]

local nowParts = redis.call('TIME')
local now = tonumber(nowParts[1]) * 1000 + math.floor(tonumber(nowParts[2]) / 1000)

local ids = redis.call('ZRANGEBYSCORE', inflightKey, '-inf', now, 'LIMIT', 0, limit)
local count = 0

for _, id in ipairs(ids) do
	if redis.call('ZREM', inflightKey, id) == 1 then
		local msgKey = msgPrefix .. id
		if redis.call('EXISTS', msgKey) == 1 then
			redis.call('HDEL', msgKey, 'token')
			redis.call('ZADD', scheduledKey, now, id)
			count = count + 1
		end
	end
end

return count
`

// RenewScript 延长仍在处理中的消息的租约。
//
// 参数：
//
//	KEYS[1] - inflight
//	ARGV[1] - defaultLease(ms)
//	ARGV[2] - msgKeyPrefix
//	ARGV[3..] - id,token 成对出现
//
// 延长仍然在处理中的消息的租约，返回续期成功的数量。
//
// 必须校验令牌：只有仍然持有该消息的实例才能续期，
// 避免一个已经失去消息的实例把别人的租约续长。
//
// 队列的默认租约：消息自己没有设置租约时用它
//
// 续期用消息自己的租约，不能把它缩短
// 租约字段缺失（老版本写入的消息）或非法时，用队列的默认值
const RenewScript = `local inflightKey = KEYS[1]
local defaultLease = tonumber(ARGV[1]) or 0
local msgPrefix = ARGV[2]

local nowParts = redis.call('TIME')
local now = tonumber(nowParts[1]) * 1000 + math.floor(tonumber(nowParts[2]) / 1000)

local count = 0
local i = 3
while i + 1 <= #ARGV do
	local id = ARGV[i]
	local token = ARGV[i+1]
	local values = redis.call('HMGET', msgPrefix .. id, 'token', 'lease')
	if values[1] == token then
		if redis.call('ZSCORE', inflightKey, id) then
			local lease = tonumber(values[2])
			if not lease or lease <= 0 then
				lease = defaultLease
			end
			redis.call('ZADD', inflightKey, now + lease, id)
			count = count + 1
		end
	end
	i = i + 2
end

return count
`

// RetryDeadScript 把死信消息重新放回待触发集合。
//
// 参数：
//
//	KEYS[1] - dead
//	KEYS[2] - scheduled
//	ARGV[1] - id
//	ARGV[2] - msgKeyPrefix
//
// 把死信消息重新放回待触发集合，投递次数重新计数
//
// 投递次数重新计数，令牌作废
const RetryDeadScript = `local deadKey = KEYS[1]
local scheduledKey = KEYS[2]

local id = ARGV[1]
local msgKey = ARGV[2] .. id

if redis.call('ZREM', deadKey, id) == 0 then
	return 0
end

if redis.call('EXISTS', msgKey) == 1 then
	redis.call('HSET', msgKey, 'attempts', 0, 'token', '')
end

local nowParts = redis.call('TIME')
local now = tonumber(nowParts[1]) * 1000 + math.floor(tonumber(nowParts[2]) / 1000)
redis.call('ZADD', scheduledKey, now, id)

return 1
`

// PurgeDeadScript 清理指定时间之前的死信消息。
//
// 参数：
//
//	KEYS[1] - dead
//	ARGV[1] - before(ms)
//	ARGV[2] - limit
//	ARGV[3] - msgKeyPrefix
//
// 清理指定时间之前的死信消息，返回清理的数量
const PurgeDeadScript = `local deadKey = KEYS[1]
local before = tonumber(ARGV[1]) or 0
local limit = tonumber(ARGV[2]) or 0
local msgPrefix = ARGV[3]

local ids = redis.call('ZRANGEBYSCORE', deadKey, '-inf', before, 'LIMIT', 0, limit)
local count = 0

for _, id in ipairs(ids) do
	if redis.call('ZREM', deadKey, id) == 1 then
		redis.call('DEL', msgPrefix .. id)
		count = count + 1
	end
end

return count
`

// PurgeScript 清空整个队列：索引集合与所有消息自己的 key。
//
// 参数：
//
//	KEYS[1] - scheduled
//	KEYS[2] - inflight
//	KEYS[3] - dead
//	ARGV[1] - msgKeyPrefix
//	ARGV[2] - limit
//
// 清空队列：三个索引集合与所有消息自己的 key 一起删掉。
//
// 一次最多处理 limit 条消息，返回处理的数量。
// 调用方反复调用直到返回 0：
// 一次删完整个队列会把 Redis 长时间堵住，分批处理才不会影响其它请求。
//
// 队列已经空了，把空的索引集合也删掉
const PurgeScript = `local scheduledKey = KEYS[1]
local inflightKey = KEYS[2]
local deadKey = KEYS[3]
local msgPrefix = ARGV[1]
local limit = tonumber(ARGV[2]) or 0

local count = 0
local budget = limit

local function clear(key)
	while budget > 0 do
		local size = budget
		if size > 500 then
			size = 500
		end
		local ids = redis.call('ZRANGE', key, 0, size - 1)
		if #ids == 0 then
			return
		end
		for _, id in ipairs(ids) do
			redis.call('DEL', msgPrefix .. id)
		end
		redis.call('ZREM', key, unpack(ids))
		count = count + #ids
		budget = budget - #ids
	end
end

clear(scheduledKey)
clear(inflightKey)
clear(deadKey)

if count == 0 then
	redis.call('DEL', scheduledKey, inflightKey, deadKey)
end

return count
`

// StatsScript 一次返回队列的待触发、inflight、死信三个计数。
//
// 参数：
//
//	KEYS[1] - scheduled
//	KEYS[2] - inflight
//	KEYS[3] - dead
//
// 返回 {scheduled, inflight, dead}
const StatsScript = `return {
	redis.call('ZCARD', KEYS[1]),
	redis.call('ZCARD', KEYS[2]),
	redis.call('ZCARD', KEYS[3]),
}
`

// DeadMessagesScript 返回死信队列前 limit 条消息的 id、body、attempts。
//
// 参数：
//
//	KEYS[1] - dead 死信队列 key
//	ARGV[1] - limit
//	ARGV[2] - msgKeyPrefix
//
// 返回平铺数组：{id1, body1, attempts1, id2, body2, attempts2, ...}
const DeadMessagesScript = `local ids = redis.call('ZRANGE', KEYS[1], 0, tonumber(ARGV[1]) - 1)
local result = {}
for _, id in ipairs(ids) do
	local msgKey = ARGV[2] .. id
	local values = redis.call('HMGET', msgKey, 'body', 'attempts')
	table.insert(result, id)
	table.insert(result, values[1] or '')
	table.insert(result, values[2] or '0')
end
return result
`
