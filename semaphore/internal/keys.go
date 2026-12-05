package internal

// PermitsKey 返回许可集合 key。
//
// 许可集合是一个 ZSET：member 是持有者的唯一 token，score 是这份许可的租约到期时间（毫秒）。
// 租约到期的许可会被自动回收，因此持有者崩溃后不会永久占用名额。
func PermitsKey(name string) string {
	return SemaphoreKey(name) + ":permits"
}

// SemaphoreKey 返回信号量 key 的公共前缀。
func SemaphoreKey(name string) string {
	return "dbr:semaphore:{" + name + "}"
}
