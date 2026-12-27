// Package internal 提供 sfcache 用到的 Redis key 规则。
package internal

// CacheKey 返回真实缓存数据在 Redis 里的 key。
//
// name 是业务上的缓存 key 名，由包自己加前缀并包在 hash tag（{}）里，
// 同一个 name 的 key、key:lock、key:empty 共用这个 hash tag，落在同一个 slot。
func CacheKey(name string) string {
	return "dbr:sfcache:{" + name + "}"
}

// LockKey 返回回源锁在 Redis 里的 key。
func LockKey(name string) string {
	return CacheKey(name) + ":lock"
}

// EmptyKey 返回空结果负面缓存在 Redis 里的 key。
func EmptyKey(name string) string {
	return CacheKey(name) + ":empty"
}
