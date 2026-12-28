package internal

import "strings"

// WindowKey 返回滑动窗口的 key。
//
// name 被包在 hash tag（{}）里：Redis Cluster 使用 {} 中的内容计算 slot，
// 同一个限流器的窗口落在同一个 slot 上。
func WindowKey(name string, keys ...string) string {
	var key = "dbr:slidingwindow:{" + name + "}"
	if len(keys) == 0 {
		return key
	}
	return key + ":" + strings.Join(keys, ":")
}
