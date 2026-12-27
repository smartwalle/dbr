package delaytask

import (
	"context"
	"time"
)

// Message 表示一条被延迟投递的消息。
// 它是只读的：处理函数只能读取内容，不能修改消息本身。
type Message struct {
	id       string
	queue    string
	body     string
	attempts int

	// lease 是这条消息的租约时长：领取后超过这个时间还没有确认，
	// 消息就会被回收并重新投递。
	lease time.Duration

	// token 是本次投递的唯一标识，确认与失败时必须带上它，
	// 用于识别"这是不是本次投递"，避免过期的回调影响更新的投递。
	token string
}

// Id 返回消息 id。
func (m *Message) Id() string {
	return m.id
}

// Queue 返回消息所属队列。
func (m *Message) Queue() string {
	return m.queue
}

// Body 返回消息内容。
func (m *Message) Body() string {
	return m.body
}

// Attempts 返回这是第几次投递（从 1 开始）。
// 大于 1 说明之前投递失败过，消息被重新投递；
// 处理函数可以用它区分"首次执行"和"重试"。
func (m *Message) Attempts() int {
	return m.attempts
}

// MessageHandler 处理被触发的消息。
//
// 返回 nil 表示处理成功，消息会被确认并删除；
// 返回 error 表示处理失败，消息会按指数退避重新投递，超过最大重试次数后进入死信队列。
//
// 注意：Scheduler 提供的是"至少一次"投递语义，MessageHandler 必须保证幂等——
// 同一消息有可能被投递多次（例如进程在处理完成后、确认前崩溃）。
type MessageHandler func(ctx context.Context, message *Message) error

// ErrorHandler 处理 Redis 命令、后台循环等内部错误。
//
// 它在触发错误的 goroutine 里同步执行，实现内部会 recover 掉其中的 panic，
// 但耗时过长会拖慢调度循环，处理函数应当尽量轻量。
type ErrorHandler func(ctx context.Context, err error)

// PanicHandler 处理 MessageHandler 中产生的 panic。
//
// panic 会被恢复并交给它，随后该消息按失败处理（重新投递或进入死信队列），
// 不会导致进程崩溃。它同样在触发 panic 的 goroutine 里同步执行。
type PanicHandler func(ctx context.Context, value any)
