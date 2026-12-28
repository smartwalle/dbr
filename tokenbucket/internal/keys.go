package internal

import "strings"

// TokenBucketKey 返回令牌桶的 key。
//
// name 被包在 hash tag（{}）里：Redis Cluster 使用 {} 中的内容计算 slot，
// 同一个令牌桶的 key 落在同一个 slot 上。
func TokenBucketKey(name string, keys ...string) string {
	var key = "dbr:tokenbucket:{" + name + "}"
	if len(keys) == 0 {
		return key
	}
	return key + ":" + strings.Join(keys, ":")
}
