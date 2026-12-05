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
)
