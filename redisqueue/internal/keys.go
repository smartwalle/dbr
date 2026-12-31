package internal

// StreamKey 返回队列的主 Stream key。
//
// name 被包在 hash tag（{}）里：同一个队列的主 Stream 和死信 Stream 落在同一个 slot 上。
func StreamKey(name string) string {
	return "dbr:redisqueue:{" + name + "}"
}

// DeadKey 返回队列的死信 Stream key。
func DeadKey(name string) string {
	return StreamKey(name) + ":dead"
}
