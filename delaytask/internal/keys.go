package internal

// queuePrefix 返回队列的 key 前缀。
//
// 队列名被包在 hash tag（{}）里：Redis Cluster 使用 {} 中的内容计算 slot，
// 因此同一个队列的所有 key 一定落在同一个 slot，Lua 脚本才能安全地跨 key 操作。
//
// 队列名里可以带 { 或 }：hash tag 被截断的位置虽然变了，
// 但同一个队列的所有 key 前缀相同，截断出来的 tag 也相同，slot 依然一致。
// 队列名怎么取由调用方决定。
func queuePrefix(queue string) string {
	return "dbr:delaytask:{" + queue + "}"
}

// ScheduledKey 待触发消息的有序集合：member 为消息 id，score 为触发时间戳（毫秒）。
func ScheduledKey(queue string) string {
	return queuePrefix(queue) + ":scheduled"
}

// InFlightKey 已领取未确认消息的有序集合：member 为消息 id，score 为租约到期时间戳（毫秒）。
func InFlightKey(queue string) string {
	return queuePrefix(queue) + ":inflight"
}

// DeadKey 死信消息的有序集合：member 为消息 id，score 为失败时间戳（毫秒）。
func DeadKey(queue string) string {
	return queuePrefix(queue) + ":dead"
}

// MessageKeyPrefix 返回消息 key 的前缀，后面拼上消息 id 就是这条消息自己的 key。
//
// 一条消息一个 key：消息内容、投递次数、投递令牌都放在这条 key 上。
// 这样每个 key 的大小只受单条消息的大小限制，不会随着队列变长而膨胀，
// 消息处理完删掉这条 key 就能立刻回收内存。
//
// 它与队列的其它 key 共用 hash tag，因此仍然落在同一个 slot。
func MessageKeyPrefix(queue string) string {
	return queuePrefix(queue) + ":msg:"
}

// MessageKey 返回某条消息自己的 key。
func MessageKey(queue string, id string) string {
	return MessageKeyPrefix(queue) + id
}
