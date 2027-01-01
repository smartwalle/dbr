package smoothweighted

// Message 是 Dequeue 返回的一条消息。
type Message struct {
	// Priority 是消息所属的优先级名。
	Priority string

	// Body 是 Enqueue 传入的消息内容，原样返回。
	Body string
}
