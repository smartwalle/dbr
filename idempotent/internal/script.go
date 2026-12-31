package internal

// BeginScript 是 Begin 和 TryBegin 共用的 Lua 脚本：没有记录时占位，否则返回已有记录的状态。
//
// 参数：
//
//	KEYS[1] - 幂等 key
//	ARGV[1] - 本次占位的 token
//	ARGV[2] - 占位的租约时长（毫秒）
//
// 返回一个数组，第一个元素是结果码：
//
//	1 - 占位成功，第二个元素是空字符串
//	2 - 已有调用正在处理
//	3 - 已经成功过，第二个元素是上次保存的结果
//	-1 - 记录里的 state 不是合法值，第二个元素是 state 的原值
//
// 占位记录和结果都放在同一个 HASH 里：processing 时有 state、token 两个字段，
// completed 时有 state、token、result 三个字段。整个判断和写入是一个原子操作。
const BeginScript = `local key = KEYS[1]
local token = ARGV[1]
local lease = tonumber(ARGV[2])

local state = redis.call('HGET', key, 'state')
if not state then
	redis.call('HSET', key, 'state', 'processing', 'token', token)
	redis.call('PEXPIRE', key, lease)
	return {1, ''}
end
if state == 'processing' then
	return {2, ''}
end
if state == 'completed' then
	return {3, redis.call('HGET', key, 'result') or ''}
end
return {-1, state}
`

// CompleteScript 是 Complete 的 Lua 脚本：把仍在 processing 的占位改成 completed，并保存结果。
//
// 参数：
//
//	KEYS[1] - 幂等 key
//	ARGV[1] - 占位 token
//	ARGV[2] - 这次成功要保存的结果
//	ARGV[3] - 成功结果的保留时长（毫秒），0 表示不过期
//
// 返回 1 表示成功，0 表示这个 token 已经不再持有占位。
//
// 已经 completed 且 token 还是自己的，说明是上一次 Complete 的重发，也返回 1。
// token 不匹配说明租约过期后这个 key 已经被别人重新占位，不能覆盖别人的状态。
const CompleteScript = `local key = KEYS[1]
local token = ARGV[1]
local result = ARGV[2]
local retention = tonumber(ARGV[3])

local state = redis.call('HGET', key, 'state')
if state == 'completed' then
	if redis.call('HGET', key, 'token') == token then
		return 1
	end
	return 0
end
if state ~= 'processing' then
	return 0
end
if redis.call('HGET', key, 'token') ~= token then
	return 0
end

redis.call('HSET', key, 'state', 'completed', 'result', result)
if retention > 0 then
	redis.call('PEXPIRE', key, retention)
else
	redis.call('PERSIST', key)
end
return 1
`

// AbortScript 是 Abort 的 Lua 脚本：只删除仍由自己持有的 processing 占位。
//
// 参数：
//
//	KEYS[1] - 幂等 key
//	ARGV[1] - 占位 token
//
// 返回 1 表示删除成功，0 表示这个 token 已经不再持有占位。
const AbortScript = `local key = KEYS[1]
local token = ARGV[1]

if redis.call('HGET', key, 'state') ~= 'processing' then
	return 0
end
if redis.call('HGET', key, 'token') ~= token then
	return 0
end
return redis.call('DEL', key)
`

// RenewScript 是 Renew 的 Lua 脚本：延长仍然属于当前持有者的 processing 占位的租约。
//
// 参数：
//
//	KEYS[1] - 幂等 key
//	ARGV[1] - 占位 token
//	ARGV[2] - 新的租约时长（毫秒）
//
// 返回 1 表示续期成功，0 表示这个 token 已经不再持有占位。
const RenewScript = `local key = KEYS[1]
local token = ARGV[1]
local lease = tonumber(ARGV[2])

if redis.call('HGET', key, 'state') ~= 'processing' then
	return 0
end
if redis.call('HGET', key, 'token') ~= token then
	return 0
end
return redis.call('PEXPIRE', key, lease)
`
