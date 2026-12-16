// Package delaytask 提供基于 Redis 的分布式定时任务器。
//
// 与"取到即删"的简单定时器不同，本实现采用业界通用的"租约 + 确认"模型
// （类似 BullMQ / Sidekiq / AWS SQS 的可见性超时），提供至少一次（at-least-once）投递语义：
//
//   - 到期消息被领取后进入 inflight 集合，并获得一个租约（lease）；
//   - MessageHandler 返回 nil 表示处理成功，消息被确认并彻底删除；
//   - MessageHandler 返回 error 表示处理失败，消息按指数退避重新投递；
//   - 进程异常退出或确认失败时，租约到期后消息会被自动回收并重新投递；
//   - 超过最大重试次数的消息进入死信队列，可用 DeadMessages 查看、
//     RetryDead 重放、PurgeDead 清理。
//
// 因为是至少一次语义，MessageHandler 必须保证幂等。
//
// 队列名直接作为 Redis Cluster 的 hash tag，同一个队列的所有 key 因此落在同一个 slot，
// Lua 脚本才能安全地跨 key 操作。队列名不能为空：
// 空 hash tag 会让同一个队列的 key 分散到不同 slot，脚本就会报 CROSSSLOT。
//
// 存储结构：每个队列三个索引集合（待触发、inflight、死信），
// 外加每条消息一个自己的 key（消息内容、投递次数、投递令牌都在这条 key 上）。
// 一条消息一个 key，单个 key 的大小只受消息大小限制，
// 不会因为队列变长而出现越来越大的公共 key。
//
// 状态迁移全部通过 Lua 脚本完成，保证多 key 操作的原子性；
// 触发时间、租约时间都以 Redis 的时钟为准，不受实例之间时钟偏差的影响。
//
// 注意：本包依赖 EVAL / EVALSHA 命令。如果实例上禁用了这两个命令
// （部分云厂商提供这类安全配置），本包无法工作。
package delaytask

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/smartwalle/dbr/delaytask/internal"
)

// defaultMaxBodySize 是消息内容的默认大小上限（1KB）。
//
// 定时任务的消息内容通常只是一个业务 id 或一小段 JSON，
// 1KB 已经足够装下十几条这样的结构；上限越小，Redis 的内存越可控，
// 也不会因为个别超大消息把整个队列的内存拖垮。
//
// 确实需要更大时用 WithMaxBodySize 显式放宽。
const defaultMaxBodySize = 1 << 10

// maxMessageIdLength 是消息 id 的最大长度，避免 id 过长占用过多内存。
// 取 UUID 字符串的长度（36），足以容纳常见的业务 id。
const maxMessageIdLength = 36

// purgeBatchSize 是 Purge 每批清理的消息数量。
//
// 一批对应一次脚本执行，批次太大会让 Redis 卡住，太小则往返次数多；
// 5000 条大约是几毫秒的删除量。
const purgeBatchSize = 5000

// defaultExecutor 是默认的执行器：每条消息新建一个协程处理。
func defaultExecutor(fn func()) {
	go fn()
}

// State 表示 Scheduler 的生命周期状态。
type State int32

const (
	// StateIdle 表示 Scheduler 尚未启动。
	StateIdle State = iota
	// StateRunning 表示 Scheduler 正在运行。
	StateRunning
	// StateStopping 表示 Scheduler 正在停止。
	StateStopping
	// StateClosed 表示 Scheduler 已经关闭，不能再次启动。
	StateClosed
)

// Option 用于配置 Scheduler，采用函数式选项模式：
//
//	task := delaytask.New(client, "order",
//		delaytask.WithMaxInFlight(16),
//		delaytask.WithLeaseDuration(time.Minute),
//	)
type Option func(scheduler *Scheduler)

// WithMaxInFlight 设置单个 Scheduler 实例同时处理的消息数量上限，默认 8。
// 多个实例同时运行时，总并发量为各实例上限之和。
func WithMaxInFlight(maximum int) Option {
	return func(scheduler *Scheduler) {
		if maximum > 0 {
			scheduler.maxInFlight = maximum
		}
	}
}

// WithPollInterval 设置轮询 Redis 的最大间隔，默认 500ms。
// 当下一个消息到期时间更近时，实际间隔会自动缩短；
// 队列为空时按这个间隔空轮询，实例多时应适当调大以降低 Redis 压力。
func WithPollInterval(interval time.Duration) Option {
	return func(scheduler *Scheduler) {
		if interval > 0 {
			scheduler.pollInterval = interval
		}
	}
}

// WithBatchSize 设置单次从 Redis 领取的消息数量上限，默认 64。
//
// 实际领取数量不会超过 WithMaxInFlight 限制的并发度：
// 领取数取两者的较小值，因为领取的消息数超过可处理能力时，
// 多出来的消息会白白占用租约，甚至在开始处理前就超时。
func WithBatchSize(size int) Option {
	return func(scheduler *Scheduler) {
		if size > 0 {
			scheduler.batchSize = size
		}
	}
}

// WithLeaseDuration 设置消息领取后的租约时长，默认 30s。
// 租约到期后消息会被自动回收并重新投递，因此它必须大于业务处理的最长耗时，
// 否则可能出现同一消息被并发处理。
//
// 处理时间超过租约时本包会自动续期，但续期要经过一次 Redis 往返，
// 租约仍应留出足够余量以容忍网络抖动。
func WithLeaseDuration(duration time.Duration) Option {
	return func(scheduler *Scheduler) {
		if duration > 0 {
			scheduler.leaseDuration = duration
		}
	}
}

// WithMaxRetries 设置消息失败后的最大重试次数（不含首次投递），默认 3。
// 例如设置为 3 表示最多投递 4 次，超过后进入死信队列。
// 设置为 0 表示不重试，失败一次即进入死信队列。
func WithMaxRetries(retries int) Option {
	return func(scheduler *Scheduler) {
		if retries >= 0 {
			scheduler.maxRetries = retries
		}
	}
}

// WithRetryBackoff 设置重试的基础退避时间，默认 5s。
//
// 第 n 次投递失败后的退避时间为 retryBackoff * 2^(n-1)，
// 并以 WithMaxRetryBackoff 为上限。
func WithRetryBackoff(duration time.Duration) Option {
	return func(scheduler *Scheduler) {
		if duration > 0 {
			scheduler.retryBackoff = duration
		}
	}
}

// WithMaxRetryBackoff 设置重试退避时间的上限，默认 5 分钟。
// 它同时是指数退避的封顶值：到达上限后不再继续翻倍。
func WithMaxRetryBackoff(duration time.Duration) Option {
	return func(scheduler *Scheduler) {
		if duration > 0 {
			scheduler.maxRetryBackoff = duration
		}
	}
}

// WithMaxBodySize 设置消息内容的最大字节数，默认 1KB。
// 超过上限的消息在调度时会被拒绝，避免单个消息撑爆 Redis。
//
// 上限在 Go 侧与 Lua 脚本里都会校验：脚本是消息内容的唯一写入点，
// 因此即使有别的客户端直接写 Redis，也写不进超限的消息。
func WithMaxBodySize(size int) Option {
	return func(scheduler *Scheduler) {
		if size > 0 {
			scheduler.maxBodySize = size
		}
	}
}

// WithExecutor 设置消息处理的执行器。
//
// 默认由本包自己创建协程执行消息处理函数，并发度由 WithMaxInFlight 限制。
// 传入自己的执行器（例如协程池）可以把消息处理挪到独立的协程里执行，
// 由执行器决定任务的排队方式；并发度仍然不会超过 WithMaxInFlight，
// 因为本包只有拿到处理槽位之后才会把消息交给执行器。
//
// 执行器必须执行传入的函数：消息的确认、失败重投都发生在那个函数里，
// 没有执行的消息只能等租约到期后重新投递。
// 它也不应该长时间阻塞，否则会拖住领取消息的调度循环。
func WithExecutor(executor func(fn func())) Option {
	return func(scheduler *Scheduler) {
		if executor == nil {
			return
		}
		scheduler.executor = executor
	}
}

// WithCommandTimeout 设置单次 Redis 命令的超时时间，默认 5s。
//
// 这是本包唯一自带的超时：它只约束 Redis 命令本身，
// 业务处理与优雅停止的时长完全由调用方传入的 ctx 决定。
func WithCommandTimeout(timeout time.Duration) Option {
	return func(scheduler *Scheduler) {
		if timeout > 0 {
			scheduler.commandTimeout = timeout
		}
	}
}

// Stats 是队列当前的统计信息。
type Stats struct {
	// Scheduled 是等待触发的消息数。
	Scheduled int64
	// InFlight 是整个队列中已领取但尚未确认的消息数。
	// 需要本实例的处理中数量请用 Scheduler.Processing。
	InFlight int64
	// Dead 是死信队列中的消息数。
	Dead int64
}

// Scheduler 是一个基于 Redis 的分布式定时任务器。
//
// 典型用法：
//
//	scheduler := delaytask.New(client, "order")
//	scheduler.OnMessage(func(ctx context.Context, m *delaytask.Message) error {
//		return doSomething(m.Body())
//	})
//	if err := scheduler.Start(ctx); err != nil {
//		return err
//	}
//	// 优雅停止：等待正在处理的消息完成，最多等待 30 秒
//	stopCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
//	defer cancel()
//	if err := scheduler.Stop(stopCtx); err != nil {
//		return err
//	}
type Scheduler struct {
	client redis.UniversalClient
	queue  string

	scheduledKey string
	inFlightKey  string
	deadKey      string
	// msgKeyPrefix 是消息 key 的前缀，后面拼上消息 id 就是消息自己的 key。
	msgKeyPrefix string

	handler   atomic.Value
	errorHook atomic.Value
	panicHook atomic.Value

	// executor 决定消息处理函数在哪个协程里执行，默认是新建一个协程。
	executor func(func())

	maxInFlight     int
	batchSize       int
	maxBodySize     int
	pollInterval    time.Duration
	leaseDuration   time.Duration
	maxRetries      int
	retryBackoff    time.Duration
	maxRetryBackoff time.Duration
	commandTimeout  time.Duration

	mu            sync.Mutex
	state         State
	stopRequested bool
	cancel        context.CancelFunc
	handlerCancel context.CancelFunc
	done          chan struct{}

	// slots 是处理槽位的信号量，容量等于 maxInFlight。
	slots chan struct{}
	// handlers 统计在途的 MessageHandler，Stop 依赖它等待处理完成。
	handlers sync.WaitGroup
	// processing 是本实例正在处理的消息数，只用于观测。
	processing atomic.Int64

	// inFlightMu 保护 inFlightIds。
	inFlightMu sync.Mutex
	// inFlightIds 记录本实例在途消息的 id 与投递令牌，
	// 续期时据此判断租约是否仍然属于自己。
	inFlightIds map[string]string
}

// New 创建一个 Scheduler。queue 用于隔离不同业务的 Redis key，
// 同时作为 Redis Cluster 的 hash tag，因此不能为空。
func New(client redis.UniversalClient, queue string, opts ...Option) *Scheduler {
	scheduler := &Scheduler{
		client:          client,
		queue:           queue,
		scheduledKey:    internal.ScheduledKey(queue),
		inFlightKey:     internal.InFlightKey(queue),
		deadKey:         internal.DeadKey(queue),
		msgKeyPrefix:    internal.MessageKeyPrefix(queue),
		maxInFlight:     8,
		batchSize:       64,
		maxBodySize:     defaultMaxBodySize,
		pollInterval:    500 * time.Millisecond,
		leaseDuration:   30 * time.Second,
		maxRetries:      3,
		retryBackoff:    5 * time.Second,
		maxRetryBackoff: 5 * time.Minute,
		commandTimeout:  5 * time.Second,
		executor:        defaultExecutor,
		inFlightIds:     map[string]string{},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(scheduler)
		}
	}
	scheduler.normalize()
	return scheduler
}

// normalize 把非法或缺失的配置值修正成可用的值：
// New 已经给了默认值，这里只是防止调用方传入非法选项后 Scheduler 无法运行。
func (scheduler *Scheduler) normalize() {
	if scheduler.maxInFlight <= 0 {
		scheduler.maxInFlight = 1
	}
	if scheduler.batchSize <= 0 {
		scheduler.batchSize = 1
	}
	if scheduler.maxBodySize <= 0 {
		scheduler.maxBodySize = defaultMaxBodySize
	}
	if scheduler.pollInterval <= 0 {
		scheduler.pollInterval = time.Second
	}
	if scheduler.leaseDuration <= 0 {
		scheduler.leaseDuration = 30 * time.Second
	}
	if scheduler.retryBackoff <= 0 {
		scheduler.retryBackoff = time.Second
	}
	if scheduler.maxRetryBackoff <= 0 {
		scheduler.maxRetryBackoff = scheduler.retryBackoff
	}
	if scheduler.commandTimeout <= 0 {
		scheduler.commandTimeout = 5 * time.Second
	}
	scheduler.slots = make(chan struct{}, scheduler.maxInFlight)
}

// OnMessage 注册消息处理函数。Start 之前必须注册，
// 重复调用会覆盖上一次注册的处理函数。
// 传入 nil 会被忽略，之前注册的函数仍然有效。
func (scheduler *Scheduler) OnMessage(handler MessageHandler) {
	if handler == nil {
		return
	}
	scheduler.handler.Store(handler)
}

// OnError 注册内部错误处理函数，用于接收 Redis 命令失败、后台循环出错等内部错误。
//
// 它在触发错误的那个 goroutine 里同步执行（实现内部会 recover 掉其中的 panic），
// 但耗时过长会拖慢调度循环，处理函数应当尽量轻量。
// 传入 nil 会被忽略，之前注册的函数仍然有效。
func (scheduler *Scheduler) OnError(handler ErrorHandler) {
	if handler == nil {
		return
	}
	scheduler.errorHook.Store(handler)
}

// OnPanic 注册 MessageHandler 中的 panic 处理函数。
//
// panic 会被恢复并交给它，随后该消息按失败处理（重新投递或进入死信队列），
// 不会导致进程崩溃。传入 nil 会被忽略，之前注册的函数仍然有效。
func (scheduler *Scheduler) OnPanic(handler PanicHandler) {
	if handler == nil {
		return
	}
	scheduler.panicHook.Store(handler)
}

// Schedule 调度一个消息。
//
// body 是消息内容，delay 是延迟多久之后触发（delay 为 0 表示立即触发，
// 小于 0 时按 0 处理）：
// 延迟从"写入 Redis 的那一刻"开始计算，使用的是 Redis 的时钟，
// 因此不受生产者与 Redis 之间时钟偏差的影响。
//
// 同一个 id 再次调度会覆盖之前的调度：消息内容被替换，投递次数重新计数，
// 之前在待触发、inflight 或死信中的记录都会被清除。
func (scheduler *Scheduler) Schedule(ctx context.Context, id string, body string, delay time.Duration) error {
	if id == "" || len(id) > maxMessageIdLength {
		return ErrInvalidMessage
	}
	if len(body) > scheduler.maxBodySize {
		return ErrMessageTooLarge
	}
	if err := scheduler.check(); err != nil {
		return err
	}
	if delay < 0 {
		delay = 0
	}

	keys := []string{
		scheduler.scheduledKey,
		scheduler.inFlightKey,
		scheduler.deadKey,
	}
	args := []any{
		id,
		body,
		delay.Milliseconds(),
		scheduler.maxBodySize,
		scheduler.msgKeyPrefix,
	}

	ctx, cancel := scheduler.commandContext(ctx)
	defer cancel()

	// 脚本返回 0 表示消息内容超过大小上限，脚本内没有做任何修改。
	value, err := internal.ScheduleScript.Run(ctx, scheduler.client, keys, args...).Int()
	if err != nil {
		return err
	}
	if value == 0 {
		return ErrMessageTooLarge
	}
	return nil
}

// Cancel 取消一个尚未完成的消息。
// 返回 true 表示消息存在并已被取消；返回 false 表示消息不存在或已经完成。
//
// 注意：取消只是把消息从 Redis 里摘掉，不会中断已经在运行的 MessageHandler，
// 那个 Handler 仍会执行完并自行返回结果（其确认会因为令牌已作废而被丢弃）。
func (scheduler *Scheduler) Cancel(ctx context.Context, id string) (bool, error) {
	if id == "" {
		return false, ErrInvalidMessage
	}
	if err := scheduler.check(); err != nil {
		return false, err
	}

	keys := []string{
		scheduler.scheduledKey,
		scheduler.inFlightKey,
		scheduler.deadKey,
	}
	args := []any{id, scheduler.msgKeyPrefix}

	ctx, cancel := scheduler.commandContext(ctx)
	defer cancel()

	value, err := internal.CancelScript.Run(ctx, scheduler.client, keys, args...).Int()
	if err != nil {
		return false, err
	}
	return value == 1, nil
}

// Stats 返回队列当前的统计信息。
//
// 三个计数通过 pipeline 一次取回，不是一个事务快照，
// 并发调度时它们之间可能有极小的偏差，仅适合用于监控展示。
func (scheduler *Scheduler) Stats(ctx context.Context) (Stats, error) {
	if err := scheduler.check(); err != nil {
		return Stats{}, err
	}

	ctx, cancel := scheduler.commandContext(ctx)
	defer cancel()

	pipe := scheduler.client.Pipeline()
	scheduled := pipe.ZCard(ctx, scheduler.scheduledKey)
	inflight := pipe.ZCard(ctx, scheduler.inFlightKey)
	dead := pipe.ZCard(ctx, scheduler.deadKey)
	if _, err := pipe.Exec(ctx); err != nil {
		return Stats{}, err
	}

	return Stats{
		Scheduled: scheduled.Val(),
		InFlight:  inflight.Val(),
		Dead:      dead.Val(),
	}, nil
}

// Processing 返回当前实例正在处理的消息数量，也就是 MessageHandler 正在执行的数量。
//
// 它只统计本进程；整个队列的 inflight 数请用 Stats().InFlight。
func (scheduler *Scheduler) Processing() int64 {
	return scheduler.processing.Load()
}

// Purge 删除队列在 Redis 中的全部数据：待触发、inflight、死信，以及每条消息自己的 key。
//
// 仅用于测试或运维清理，调用后队列中未处理的消息会全部丢失。
// 只影响当前队列，不影响其它队列。
//
// 消息是一条一个 key，只能逐条删除，因此这里分批执行：
// 每批删一批就返回一次，避免把 Redis 长时间堵住。
// 清理过程中队列处于半清空状态，不保证整体原子。
func (scheduler *Scheduler) Purge(ctx context.Context) error {
	if err := scheduler.check(); err != nil {
		return err
	}

	keys := []string{
		scheduler.scheduledKey,
		scheduler.inFlightKey,
		scheduler.deadKey,
	}

	ctx, cancel := scheduler.commandContext(ctx)
	defer cancel()

	for {
		removed, err := internal.PurgeScript.Run(ctx, scheduler.client, keys, scheduler.msgKeyPrefix, purgeBatchSize).Int()
		if err != nil {
			return err
		}
		if removed == 0 {
			return nil
		}
	}
}

// Start 启动定时器并立即返回，后台协程持续领取到期消息。
//
// ctx 决定定时器的生命周期：ctx 被取消后定时器停止领取新消息，
// 已经领取的消息会继续处理完成。
//
// 一个 Scheduler 只能启动一次：重复启动返回 ErrRunning，
// 没有注册 MessageHandler 返回 ErrHandlerRequired，
// 没有 Redis 客户端返回 ErrClientRequired。
// 调用过 Stop、或者 Start 传入的 ctx 已经取消之后，再启动返回 ErrClosed。
func (scheduler *Scheduler) Start(ctx context.Context) error {
	if scheduler.handler.Load() == nil {
		return ErrHandlerRequired
	}
	if scheduler.client == nil {
		return ErrClientRequired
	}

	pingCtx, pingCancel := scheduler.commandContext(ctx)
	err := scheduler.client.Ping(pingCtx).Err()
	pingCancel()
	if err != nil {
		return err
	}

	scheduler.mu.Lock()
	if scheduler.stopRequested {
		// 已经调用过 Stop，不再允许启动
		scheduler.mu.Unlock()
		return ErrClosed
	}
	switch scheduler.state {
	case StateRunning, StateStopping:
		scheduler.mu.Unlock()
		return ErrRunning
	case StateClosed:
		scheduler.mu.Unlock()
		return ErrClosed
	}

	runCtx, cancel := context.WithCancel(ctx)
	// MessageHandler 的 ctx 不会因为调度器停止而被取消，保证已领取的消息能处理完成；
	// 只有 Stop 等待超时后才会强制取消，避免 goroutine 泄漏。
	handlerCtx, handlerCancel := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan struct{})
	scheduler.state = StateRunning
	scheduler.cancel = cancel
	scheduler.handlerCancel = handlerCancel
	scheduler.done = done
	scheduler.mu.Unlock()

	go scheduler.run(runCtx, handlerCtx, done)
	return nil
}

// Stop 停止定时器，并等待正在处理的消息执行完毕。
//
// Stop 完全依赖传入的 ctx：ctx 取消或超时即返回 ctx.Err()，
// 库内部不会设置任何自己的超时，要等多久完全由调用方决定。
//
// ctx 先到期时，库会强制取消 MessageHandler 的 ctx：
// 此时续期已经停止，强制取消可以让 Handler 尽快退出，避免 goroutine 泄漏。
//
// Stop 之后定时器不再领取新消息；已经领取但尚未确认的消息会在租约到期后
// 被其它实例重新投递。
//
// Stop 是终态操作：一旦调用过，无论定时器是否已经启动，都不能再启动，
// 重复调用 Stop 也是安全的。
func (scheduler *Scheduler) Stop(ctx context.Context) error {
	scheduler.mu.Lock()
	// 一旦调用过 Stop 就不允许再启动，避免"Stop 已返回但调度器还在跑"的竞态
	scheduler.stopRequested = true
	switch scheduler.state {
	case StateIdle:
		// 还没有启动过，Stop 什么都不做
		scheduler.mu.Unlock()
		return nil
	case StateClosed:
		// 调度循环已经退出（例如 Start 传入的 ctx 被取消），但 MessageHandler 可能仍在运行。
		// 等待超时时必须强制取消 MessageHandler 的 ctx，否则处理消息的 goroutine 会一直泄漏。
		handlerCancel := scheduler.handlerCancel
		scheduler.mu.Unlock()
		err := scheduler.waitHandlers(ctx)
		if err != nil && handlerCancel != nil {
			handlerCancel()
		}
		return err
	case StateStopping:
		// 已经在停止中，继续等待即可
	}
	cancel := scheduler.cancel
	handlerCancel := scheduler.handlerCancel
	done := scheduler.done
	scheduler.state = StateStopping
	scheduler.mu.Unlock()

	if cancel != nil {
		cancel()
	}

	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			// 等待超时：强制取消正在处理的消息，避免 goroutine 泄漏与租约被无限续期
			if handlerCancel != nil {
				handlerCancel()
			}
			return ctx.Err()
		}
	}

	if err := scheduler.waitHandlers(ctx); err != nil {
		if handlerCancel != nil {
			handlerCancel()
		}
		return err
	}

	scheduler.mu.Lock()
	scheduler.state = StateClosed
	scheduler.cancel = nil
	scheduler.handlerCancel = nil
	scheduler.done = nil
	scheduler.mu.Unlock()
	return nil
}

// waitHandlers 等待在途消息处理完成。
func (scheduler *Scheduler) waitHandlers(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		scheduler.handlers.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// commandContext 给 Redis 命令加上超时：
// 命令不能无限期挂着，否则调度循环会被一次慢查询卡死。
// check 返回执行命令前必须满足的条件。
// 没有 Redis 客户端时所有命令都发不出去，直接报错总比在命令处 panic 好。
func (scheduler *Scheduler) check() error {
	if scheduler.client == nil {
		return ErrClientRequired
	}
	return nil
}

func (scheduler *Scheduler) commandContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, scheduler.commandTimeout)
}
