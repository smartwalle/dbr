package delaytask

import "errors"

var (
	// ErrHandlerRequired 表示没有注册消息处理函数。
	ErrHandlerRequired = errors.New("delaytask: handler required")

	// ErrClientRequired 表示没有传入 Redis 客户端。
	ErrClientRequired = errors.New("delaytask: redis client required")

	// ErrRunning 表示调度器已经在运行。
	ErrRunning = errors.New("delaytask: scheduler is running")

	// ErrClosed 表示调度器已经关闭，不能再次启动。
	ErrClosed = errors.New("delaytask: scheduler is closed")

	// ErrInvalidMessage 表示消息 id 为空或过长。
	ErrInvalidMessage = errors.New("delaytask: invalid message")

	// ErrMessageTooLarge 表示消息内容超过了允许的大小。
	ErrMessageTooLarge = errors.New("delaytask: message body too large")

	// ErrInvalidQueue 表示队列名为空。
	//
	// 队列名同时用作 Redis Cluster 的 hash tag，为空时同一个队列的各个 key
	// 会落到不同的 slot，Lua 脚本会报 CROSSSLOT。
	ErrInvalidQueue = errors.New("delaytask: invalid queue")

	// ErrLeaseTooShort 表示租约时长小于允许的下限。
	//
	// 租约到期之前必须有机会把续期请求发出去，而续期要走一次 Redis 往返；
	// 租约太短时续期赶不上过期，消息会被重复投递。
	ErrLeaseTooShort = errors.New("delaytask: lease too short")
)
