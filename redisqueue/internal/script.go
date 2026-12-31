package internal

// AddScript 向主 Stream 添加一条消息，返回 XADD 生成的 message id。
//
// 参数：
//
//	KEYS[1] - Stream key
//	ARGV[1] - 消息内容
//
// XADD 用 * 让 Redis 生成自增的 message id；消息只带一个 body 字段。
const AddScript = `return redis.call('XADD', KEYS[1], '*', 'body', ARGV[1])`

// CreateGroupScript 幂等创建消费组，从 0 开始消费，Stream 不存在时一起创建。
//
// 参数：
//
//	KEYS[1] - Stream key
//	ARGV[1] - group
//
// 返回 1 表示新建，0 表示 group 已经存在。
//
// XGROUP CREATE 在 group 已存在时会报 BUSYGROUP，用 redis.pcall 接住错误并当成成功（已有 group）。
// 其它错误原样返回。消费起点 0 表示新组能读到 Stream 里已有的消息；MKSTREAM 让流不存在时一起创建。
const CreateGroupScript = `local result = redis.pcall('XGROUP', 'CREATE', KEYS[1], ARGV[1], '0', 'MKSTREAM')
if type(result) == 'table' and result.err then
	if string.find(result.err, 'BUSYGROUP') then
		return 0
	end
	return redis.error_reply(result.err)
end
return 1
`

// AutoClaimScript 用 XAUTOCLAIM 从 cursor 开始领取一条空闲超时的 pending 消息。
//
// 参数：
//
//	KEYS[1] - Stream key
//	ARGV[1] - group
//	ARGV[2] - consumer
//	ARGV[3] - IdleTimeout 毫秒
//	ARGV[4] - cursor，首次传 0-0，之后传上次返回的 cursor
//
// 返回扁平数组：第一个元素是下一次使用的 cursor（0-0 表示本轮扫描结束），之后每条消息三个元素，
// 依次是 id、body、attempts。attempts 取 XPENDING 的 delivery count。没有可领取的消息时返回的
// 数组只有 cursor 一个元素。
//
// 固定 COUNT 1：一次只领一条。调用方必须保存并回传返回的 cursor，否则每次从 0-0 重扫整个 PEL。
// XAUTOCLAIM 的回复不包含 delivery count，所以要再查一次 XPENDING（ID 范围只查这一条）。
const AutoClaimScript = `local reply = redis.call('XAUTOCLAIM', KEYS[1], ARGV[1], ARGV[2], ARGV[3], ARGV[4], 'COUNT', 1)
local messages = reply[2]
local out = {reply[1]}
for _, message in ipairs(messages) do
	local fields = message[2]
	local body = ''
	for i = 1, #fields, 2 do
		if fields[i] == 'body' then
			body = fields[i + 1]
			break
		end
	end
	local attempts = 1
	local pending = redis.call('XPENDING', KEYS[1], ARGV[1], message[1], message[1], 1)
	if pending[1] then
		attempts = tonumber(pending[1][4]) or 1
	end
	out[#out + 1] = message[1]
	out[#out + 1] = body
	out[#out + 1] = attempts
end
return out
`

// AckScript 确认一条消息：从消费组的 pending 列表移除，再从 Stream 删除。
//
// 参数：
//
//	KEYS[1] - Stream key
//	ARGV[1] - group
//	ARGV[2] - message id
//	ARGV[3] - Message.Attempts
//
// 先从 XPENDING 取这条消息的 delivery count，和 ARGV[3] 不一致说明已被 XAUTOCLAIM 重新认领，
// 返回 -1，不执行 XACK/XDEL。一致时 XACK 返回 1 表示确认成功，0 表示这个 id 已经不在 pending 列表里。
// 校验通过后，不管 XACK 的结果如何都执行 XDEL：重复 Ack 时条目可能已经不在 PEL，但仍留在 Stream 里。
const AckScript = `local pending = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if pending[1] and tonumber(pending[1][4]) ~= tonumber(ARGV[3]) then
	return -1
end
local acked = redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
redis.call('XDEL', KEYS[1], ARGV[2])
return acked`

// AckScript2 用 XACKDEL 的 ACKED 模式确认消息，供后续支持多个消费组时使用；需要 Redis 8.2+。
//
// 参数：
//
//	KEYS[1] - Stream key
//	ARGV[1] - group
//	ARGV[2] - message id
//	ARGV[3] - Message.Attempts
//
// 先从 XPENDING 取这条消息的 delivery count，和 ARGV[3] 不一致说明已被 XAUTOCLAIM 重新认领，返回 -1。
// 一致时执行 XACKDEL key group ACKED IDS 1 id：1 表示已确认并删除，2 表示已确认但仍有其它消费组引用、未删除，
// id 不在 PEL 时直接返回 0，按幂等成功处理。
const AckScript2 = `local pending = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if not pending[1] then
	return 0
end
if tonumber(pending[1][4]) ~= tonumber(ARGV[3]) then
	return -1
end
local result = redis.call('XACKDEL', KEYS[1], ARGV[1], 'ACKED', 'IDS', 1, ARGV[2])
return result[1]`

// DeadLetterScript 把一条超过最大尝试次数的消息写入死信 Stream，再从主 Stream 确认并删除。
//
// 参数：
//
//	KEYS[1] - Stream key
//	KEYS[2] - 死信 Stream key
//	ARGV[1] - group
//	ARGV[2] - message id
//	ARGV[3] - body
//	ARGV[4] - attempts
//
// 死信条目：body、original_id（原消息 id）、attempts。XADD、XACK、XDEL 在同一脚本里执行。
// 死信 Stream 目前只负责保留，没有自动消费或重投。
const DeadLetterScript = `redis.call('XADD', KEYS[2], '*', 'body', ARGV[3], 'original_id', ARGV[2], 'attempts', ARGV[4])
local acked = redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
redis.call('XDEL', KEYS[1], ARGV[2])
return acked`
