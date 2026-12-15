package internal

// PermitsKey 返回许可集合 key。
//
// 许可集合是一个 ZSET：member 是持有者的唯一 token，score 是这份许可的租约到期时间（毫秒）。
// 租约到期的许可会被自动回收，因此持有者崩溃后不会永久占用名额。
func PermitsKey(name string) string {
	return SemaphoreKey(name) + ":permits"
}

// LimitKey 返回信号量容量 key。
//
// 容量保存在 Redis 里，由 UpdateLimit 修改，所有共用同一个信号量的实例立刻看到新值。
// 它与许可集合共用 hash tag，因此落在同一个 slot。
func LimitKey(name string) string {
	return SemaphoreKey(name) + ":limit"
}

// SemaphoreKey 返回信号量 key 的公共前缀。
func SemaphoreKey(name string) string {
	return "dbr:semaphore:{" + name + "}"
}
