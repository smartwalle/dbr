package internal

// IdempotentKey 返回幂等 key 在 Redis 里的 key，格式是 dbr:idempotent:{name}:key。
//
// name 是调用方给的命名空间，被包在 hash tag（{}）里：同一个 name 下的幂等 key
// 落在同一个 slot 上；name 和 key 都直接拼接，不做转义，需要调用方保证。
func IdempotentKey(name, key string) string {
	return "dbr:idempotent:{" + name + "}:" + key
}
