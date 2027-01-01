package internal

// 本文件是 smoothweighted 使用的 Redis Lua 脚本。
//
// 数据布局：
//   - 权重配置：STRING key，值是 JSON object，形如 {"high":5,"low":1}，weight 0 表示暂停；
//   - SWRR 状态：HASH key，field 是优先级名，value 是 current_weight（有符号整数，可能为负）；
//   - 队列数据：每个优先级一个 LIST key，RPUSH 入队、LPOP 出队。
//
// 所有 key 的 hash tag 都是同一个 {name}，保证多 key 操作在同一个 slot 上。

// UpsertPriorityScript 新增一个优先级或修改它的权重。
//
// 参数：
//
//	KEYS[1] - 权重配置 STRING key，JSON object（priority -> weight）
//	ARGV[1] - 优先级名
//	ARGV[2] - 权重（十进制整数，0 表示暂停）
//
// 处理步骤：GET 现有 JSON（key 不存在时按空对象处理）→ cjson.decode → 设置该优先级的
// 权重 → cjson.encode → SET 回同一个 key。只改这一个 priority，不动其它 priority，
// 也不动 SWRR 状态，所以改权重不会重置已有 current_weight；新 priority 没有 state，
// 第一次参与时 current_weight 按 0 处理。返回 1。
const UpsertPriorityScript = `local raw = redis.call('GET', KEYS[1])
local weights = {}
if raw then
	weights = cjson.decode(raw)
end
weights[ARGV[1]] = tonumber(ARGV[2])
redis.call('SET', KEYS[1], cjson.encode(weights))
return 1`

// DeletePriorityScript 删除一个没有未消费消息的优先级。
//
// 参数：
//
//	KEYS[1] - 权重配置 STRING key，JSON object（priority -> weight）
//	KEYS[2] - SWRR 状态 HASH key
//	KEYS[3] - 该优先级的 list key
//	ARGV[1] - 优先级名
//
// 返回：1 表示删除成功；0 表示该优先级不存在；-1 表示还有未消费的消息（此时不做
// 任何修改）。
//
// 处理步骤：GET 权重 JSON（key 不存在返回 0）→ cjson.decode → 权重里没有这个
// priority 返回 0 → LLEN list > 0 返回 -1 → 从 JSON 中删掉 priority（删空了就
// DEL 权重 key，否则 SET 回去）→ HDEL state 的对应字段 → 返回 1。
// 删除只清权重配置和 state，不碰 list。
const DeletePriorityScript = `local raw = redis.call('GET', KEYS[1])
if not raw then
	return 0
end
local weights = cjson.decode(raw)
if weights[ARGV[1]] == nil then
	return 0
end
if redis.call('LLEN', KEYS[3]) > 0 then
	return -1
end
weights[ARGV[1]] = nil
if next(weights) == nil then
	redis.call('DEL', KEYS[1])
else
	redis.call('SET', KEYS[1], cjson.encode(weights))
end
redis.call('HDEL', KEYS[2], ARGV[1])
return 1`

// EnqueueScript 把一条消息追加到指定优先级 list 的尾部。
//
// 参数：
//
//	KEYS[1] - 权重配置 STRING key，JSON object（priority -> weight）
//	KEYS[2] - 该优先级的 list key
//	ARGV[1] - 优先级名
//	ARGV[2] - 消息内容
//
// 从权重 JSON 判断 priority 是否存在（weight 0 的暂停优先级也算已配置，可以入队），
// 存在则 RPUSH 到 list 尾部并返回 1；未配置返回 0。消息内容原样写入。
const EnqueueScript = `local raw = redis.call('GET', KEYS[1])
if not raw then
	return 0
end
local weights = cjson.decode(raw)
if weights[ARGV[1]] == nil then
	return 0
end
redis.call('RPUSH', KEYS[2], ARGV[2])
return 1`

// DequeueScript 按 SWRR 选一个非空优先级并弹出一条消息。
//
// 参数：
//
//	KEYS[1] - 权重配置 STRING key，JSON object（priority -> weight）
//	KEYS[2] - SWRR 状态 HASH key
//	ARGV[1] - 优先级 list 的公共前缀（完整 list key = 前缀 + 优先级名）
//
// 返回：空数组表示没有可出队的消息；否则返回 {优先级名, 消息内容} 的二元数组。
//
// 处理步骤：
//  1. GET 权重 JSON 并 cjson.decode；读不到返回 {}，不碰 state。
//  2. 遍历所有 priority，只处理 weight > 0 且 LLEN(list) > 0 的候选：
//     HINCRBY state priority weight 把该优先级的 current_weight 加上 weight，并用返回值
//     参与比较（field 不存在时 HINCRBY 从 0 开始）；把 weight 累加到本轮总权重 total。
//  3. 取 current 最大的为 best；current 相等时取优先级名按字节字典序最小的
//     （Lua 的 priority < bestPriority），保证结果确定。
//  4. HINCRBY state best -total，扣掉本轮所有参与者的权重总和。
//  5. LPOP best 的 list，把优先级名和消息内容一起返回。
//
// 没有任何候选时返回 {}，state 不动。weight == 0 的暂停优先级不参与、不改它的
// current_weight；空优先级也不参与。队列全空时 state 不清零，下次有消息从原状态继续。
// 复杂度 O(优先级数量)，整个脚本在 Redis 中原子执行。
const DequeueScript = `local redis_call = redis.call
local raw = redis_call('GET', KEYS[1])
local stateKey = KEYS[2]
if not raw then
	return {}
end

local weights = cjson.decode(raw)
local queuePrefix = ARGV[1]
local total = 0
local bestPriority = nil
local bestCurrent = nil

for priority, weight in pairs(weights) do
	if weight > 0 and redis_call('LLEN', queuePrefix .. priority) > 0 then
		local current = redis_call('HINCRBY', stateKey, priority, weight)
		total = total + weight
		if bestCurrent == nil or current > bestCurrent or (current == bestCurrent and priority < bestPriority) then
			bestCurrent = current
			bestPriority = priority
		end
	end
end

if bestPriority == nil then
	return {}
end

redis_call('HINCRBY', stateKey, bestPriority, -total)
local body = redis_call('LPOP', queuePrefix .. bestPriority)
return {bestPriority, body}`
