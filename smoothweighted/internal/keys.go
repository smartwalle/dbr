package internal

// QueuePrefix 返回优先级 list key 的公共前缀：dbr:smoothweighted:{name}:queue:。
// 完整 list key = 前缀 + 优先级名。
//
// name 被包在 hash tag（{}）里：同一个队列的权重配置、SWRR 状态和所有优先级的 list
// 落在同一个 slot 上，Lua 脚本才能跨 key 操作。
func QueuePrefix(name string) string {
	return "dbr:smoothweighted:{" + name + "}:queue:"
}

// WeightsKey 返回优先级权重配置的 STRING key：dbr:smoothweighted:{name}:weights。
// 值是 JSON object，key 是优先级名，value 是权重（整数，0 表示暂停）。
func WeightsKey(name string) string {
	return "dbr:smoothweighted:{" + name + "}:weights"
}

// StateKey 返回 SWRR 状态的 HASH key：dbr:smoothweighted:{name}:state。
// field 是优先级名，value 是 current_weight。
func StateKey(name string) string {
	return "dbr:smoothweighted:{" + name + "}:state"
}

// QueueKey 返回指定优先级的 list key：dbr:smoothweighted:{name}:queue:<priority>。
func QueueKey(name, priority string) string {
	return QueuePrefix(name) + priority
}
