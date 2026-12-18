// Package internal 提供分布式锁用到的 Redis key 规则和 Lua 脚本。
//
// 三个脚本都只操作一个 key，因此在 Redis Cluster 下不会跨 slot。
package internal

// LockKey 返回锁在 Redis 里的 key。
//
// 锁名字由包自己加前缀，调用方只传业务上的锁名字，不用自己拼前缀。
// 锁名字被包在 hash tag（{}）里：Redis Cluster 使用 {} 中的内容计算 slot，
// 因此同一个锁的 key 落在固定的 slot 上，将来要增加同一个锁的第二个 key 时也不会跨 slot。
//
// 锁名字里可以带 { 或 }：hash tag 被截断的位置虽然变了，
// 但同一个锁名始终得到同一个 key，行为不变。
func LockKey(name string) string {
	return "dbr:redislock:{" + name + "}"
}
