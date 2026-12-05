package delaytask

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/smartwalle/dbr/delaytask/internal"
)

// minPollInterval 是两次轮询之间的最小间隔。
const minPollInterval = 10 * time.Millisecond

// inFlightMessage 是一个正在处理中的消息及其投递令牌。
type inFlightMessage struct {
	id    string
	token string
}

// acquireResult 是一次领取的结果。
type acquireResult struct {
	// messages 是本次领取到的消息。
	messages []*Message
	// now 是 Redis 当前的时钟（毫秒），用于计算下一次轮询的等待时间。
	now int64
	// nextRunAt 是队列中下一条消息的到期时间（毫秒），0 表示队列为空。
	nextRunAt int64
}

// run 是后台消费循环的入口，直到 ctx 被取消。
// 它同时负责回收器与续期器的生命周期，退出前会等这两个协程结束。
func (scheduler *Scheduler) run(ctx context.Context, handlerCtx context.Context, done chan struct{}) {
	defer func() {
		scheduler.mu.Lock()
		if scheduler.state == StateRunning {
			scheduler.state = StateClosed
		}
		scheduler.mu.Unlock()
		close(done)
	}()

	reaperDone := make(chan struct{})
	go func() {
		defer close(reaperDone)
		scheduler.runReaper(ctx)
	}()

	renewDone := make(chan struct{})
	go func() {
		defer close(renewDone)
		scheduler.runRenewer(ctx)
	}()

	scheduler.consume(ctx, handlerCtx)
	<-reaperDone
	<-renewDone
}

// consume 不断领取到期消息并分发处理。
func (scheduler *Scheduler) consume(ctx context.Context, handlerCtx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}

		// 先占用处理槽位再领取消息：否则可能领到消息却因为没有槽位而迟迟无法开始处理，
		// 导致租约在消息还没被执行时就过期。
		count, ok := scheduler.reserveSlots(ctx)
		if !ok {
			return
		}

		limit := count
		if limit > scheduler.batchSize {
			limit = scheduler.batchSize
		}

		result, err := scheduler.acquire(ctx, limit)
		if err != nil {
			scheduler.releaseSlots(count)
			if ctx.Err() != nil {
				return
			}
			scheduler.reportError(ctx, err)
			if !scheduler.sleep(ctx, scheduler.pollInterval) {
				return
			}
			continue
		}

		scheduler.dispatch(ctx, handlerCtx, result.messages, count)

		if len(result.messages) == 0 {
			if !scheduler.sleep(ctx, scheduler.nextWait(result)) {
				return
			}
		}
	}
}

// reserveSlots 占用处理槽位，返回占用的数量。
//
// 先无阻塞地占用所有当前空闲的槽位；只有在一个都拿不到时，
// 才阻塞等待任意一个槽位被释放或 ctx 被取消。
//
// 注意：占用多少槽位就最多领取多少消息，
// 否则会出现"领取的消息数超过可处理能力"的情况，
// 多出来的消息会被白白占用租约，甚至在处理前就超时。
func (scheduler *Scheduler) reserveSlots(ctx context.Context) (int, bool) {
	count := 0
	for count < cap(scheduler.slots) {
		select {
		case scheduler.slots <- struct{}{}:
			count++
		default:
			// 没有更多空闲槽位了
			if count > 0 {
				return count, true
			}
			// 一个都拿不到，阻塞等待任意一个槽位被释放
			select {
			case scheduler.slots <- struct{}{}:
				return 1, true
			case <-ctx.Done():
				return 0, false
			}
		}
	}
	return count, true
}

// releaseSlots 归还指定数量的处理槽位。
func (scheduler *Scheduler) releaseSlots(count int) {
	for i := 0; i < count; i++ {
		<-scheduler.slots
	}
}

// dispatch 分发消息，并把多余的槽位归还。
func (scheduler *Scheduler) dispatch(ctx context.Context, handlerCtx context.Context, messages []*Message, reserved int) {
	for _, message := range messages {
		scheduler.handlers.Add(1)
		scheduler.processing.Add(1)
		// 在启动协程之前登记，保证从领取到处理完成期间租约都能被续期。
		scheduler.addInflight(message.id, message.token)
		go scheduler.execute(ctx, handlerCtx, message)
	}
	// 占用槽位多于实际领取到的消息数时，归还多余的槽位。
	if extra := reserved - len(messages); extra > 0 {
		scheduler.releaseSlots(extra)
	}
}

// execute 处理单个消息，并负责确认或重新投递。
func (scheduler *Scheduler) execute(ctx context.Context, handlerCtx context.Context, message *Message) {
	defer func() {
		// panic 也要走 nack，并且必须在 handlers.Done() 之前完成，
		// 否则 Stop 会在消息还没被重新投递时就返回。
		if v := recover(); v != nil {
			scheduler.reportPanic(ctx, v)
			scheduler.nack(ctx, message)
		}

		scheduler.removeInflight(message.id, message.token)
		<-scheduler.slots
		scheduler.processing.Add(-1)
		scheduler.handlers.Done()
	}()

	handler, ok := scheduler.handler.Load().(MessageHandler)
	if !ok || handler == nil {
		scheduler.nack(ctx, message)
		return
	}

	// handlerCtx 不会因为调度器停止而被取消，保证已领取的消息能处理完成；
	// 只有 Stop 等待超时后才会被强制取消；如果进程被杀死，租约到期后消息会被重新投递。
	err := handler(handlerCtx, message)
	if err != nil {
		scheduler.nack(ctx, message)
		return
	}
	scheduler.ack(ctx, message)
}

// acquire 原子领取到期消息，并给每个消息发放租约。
//
// 整个过程在一个 Lua 脚本中完成：把到期消息从待触发集合摘走、
// 发放租约、取出消息内容并累计投递次数，因此不会出现同一个消息被两个实例同时领取。
func (scheduler *Scheduler) acquire(ctx context.Context, limit int) (acquireResult, error) {
	if limit <= 0 {
		return acquireResult{}, nil
	}

	keys := []string{
		scheduler.scheduledKey,
		scheduler.inFlightKey,
	}
	// 本次领取的所有消息共用同一个令牌：
	// 令牌记录在每条消息自己的 key 上，因此不同消息用同一个令牌不会互相影响；
	// 令牌只需要保证"每次领取之间不同"即可。
	token := randomToken()
	args := []any{limit, scheduler.leaseDuration.Milliseconds(), token, scheduler.msgKeyPrefix}

	cmdCtx, cancel := scheduler.commandContext(ctx)
	defer cancel()

	raw, err := internal.AcquireScript.Run(cmdCtx, scheduler.client, keys, args...).Slice()
	if err != nil {
		return acquireResult{}, err
	}

	result := acquireResult{}
	if len(raw) > 0 {
		result.now = int64Value(raw[0])
	}
	if len(raw) > 1 {
		result.nextRunAt = int64Value(raw[1])
	}
	for i := 2; i+2 < len(raw); i += 3 {
		result.messages = append(result.messages, &Message{
			id:       stringValue(raw[i]),
			queue:    scheduler.queue,
			body:     stringValue(raw[i+1]),
			attempts: int(int64Value(raw[i+2])),
			token:    token,
		})
	}
	return result, nil
}

// ack 确认消息完成，消息会被彻底删除。
//
// 摘除租约与删除消息在同一个脚本里完成：
// 消息内容、投递次数、投递令牌都在这条消息自己的 key 上，删掉 key 就一起没了，
// 不会出现"消息被重新入队但消息内容已被删掉"的情况。
func (scheduler *Scheduler) ack(ctx context.Context, message *Message) {
	keys := []string{scheduler.inFlightKey}
	args := []any{message.id, message.token, scheduler.msgKeyPrefix}

	cmdCtx, cancel := scheduler.commandContext(context.WithoutCancel(ctx))
	defer cancel()

	if err := internal.AckScript.Run(cmdCtx, scheduler.client, keys, args...).Err(); err != nil {
		// 确认失败时消息不会被删除，租约到期后会被重新投递（至少一次语义）。
		scheduler.reportError(ctx, err)
	}
}

// nack 处理失败的消息：按退避时间重新投递，或者送入死信队列。
func (scheduler *Scheduler) nack(ctx context.Context, message *Message) {
	dead := message.attempts > scheduler.maxRetries

	keys := []string{scheduler.scheduledKey, scheduler.inFlightKey, scheduler.deadKey}
	args := []any{message.id, message.token, scheduler.backoff(message.attempts).Milliseconds(), 0, scheduler.msgKeyPrefix}
	if dead {
		args[3] = 1
	}

	cmdCtx, cancel := scheduler.commandContext(context.WithoutCancel(ctx))
	defer cancel()

	if err := internal.NackScript.Run(cmdCtx, scheduler.client, keys, args...).Err(); err != nil {
		scheduler.reportError(ctx, err)
	}
}

// backoff 计算第 attempts 次投递失败后的退避时间，采用指数退避。
func (scheduler *Scheduler) backoff(attempts int) time.Duration {
	if attempts < 1 {
		attempts = 1
	}

	delay := scheduler.retryBackoff
	for i := 1; i < attempts; i++ {
		if delay >= scheduler.maxRetryBackoff/2 {
			return scheduler.maxRetryBackoff
		}
		delay *= 2
	}
	if delay > scheduler.maxRetryBackoff {
		return scheduler.maxRetryBackoff
	}
	return delay
}

// runReaper 定期回收租约过期的消息，重新放回待触发集合。
// 消费进程异常退出时，消息就是靠这里恢复的。
func (scheduler *Scheduler) runReaper(ctx context.Context) {
	// 回收扫描本身很轻（一次 ZRANGEBYSCORE），因此保持固定的短周期，
	// 让"消费者崩溃后消息被重新投递"的延迟尽可能小。
	//
	// 不能跟着租约时长一起变长：租约过期之后如果还要等很久才能被回收，
	// 消息就会被白白拖延。
	interval := time.Second
	if half := scheduler.leaseDuration / 2; half < interval {
		interval = half
	}
	if interval < 100*time.Millisecond {
		interval = 100 * time.Millisecond
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := scheduler.requeue(ctx, scheduler.batchSize); err != nil {
				scheduler.reportError(ctx, err)
			}
		}
	}
}

// requeue 回收租约过期的消息。
func (scheduler *Scheduler) requeue(ctx context.Context, limit int) (int, error) {
	keys := []string{scheduler.scheduledKey, scheduler.inFlightKey}

	cmdCtx, cancel := scheduler.commandContext(ctx)
	defer cancel()

	return internal.RequeueScript.Run(cmdCtx, scheduler.client, keys, limit, scheduler.msgKeyPrefix).Int()
}

// runRenewer 定期给仍在处理中的消息续期，
// 避免处理耗时超过租约时消息被回收并重复投递。
func (scheduler *Scheduler) runRenewer(ctx context.Context) {
	// 续期必须明显早于租约到期，否则消息会被误判为超时。
	interval := scheduler.leaseDuration / 3
	if interval < 200*time.Millisecond {
		interval = 200 * time.Millisecond
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			scheduler.renewLeases(ctx)
		}
	}
}

// renewLeases 给当前仍在处理中的消息续期。
//
// 只有令牌仍然匹配的消息才会被续期：
// 如果消息已经被回收并交给了别的实例，本实例的续期不会影响它。
func (scheduler *Scheduler) renewLeases(ctx context.Context) {
	messages := scheduler.snapshotInflight()
	if len(messages) == 0 {
		return
	}

	// 分批续期，避免参数过多
	const chunkSize = 128
	for start := 0; start < len(messages); start += chunkSize {
		end := start + chunkSize
		if end > len(messages) {
			end = len(messages)
		}

		args := make([]any, 0, (end-start)*2+2)
		args = append(args, scheduler.leaseDuration.Milliseconds(), scheduler.msgKeyPrefix)
		for _, m := range messages[start:end] {
			args = append(args, m.id, m.token)
		}

		cmdCtx, cancel := scheduler.commandContext(ctx)
		err := internal.RenewScript.Run(cmdCtx, scheduler.client,
			[]string{scheduler.inFlightKey}, args...).Err()
		cancel()
		if err != nil {
			scheduler.reportError(ctx, err)
		}
	}
}

// addInflight 登记一个正在处理中的消息。
func (scheduler *Scheduler) addInflight(id string, token string) {
	scheduler.inFlightMu.Lock()
	defer scheduler.inFlightMu.Unlock()
	scheduler.inFlightIds[id] = token
}

// removeInflight 注销一个已经处理完的消息。
//
// 只在令牌匹配时才注销：同一个消息 id 可能因为租约过期被重新投递，
// 旧的处理者结束时不能把新一次投递的登记信息删掉。
func (scheduler *Scheduler) removeInflight(id string, token string) {
	scheduler.inFlightMu.Lock()
	defer scheduler.inFlightMu.Unlock()
	if current, ok := scheduler.inFlightIds[id]; ok && current == token {
		delete(scheduler.inFlightIds, id)
	}
}

// snapshotInflight 返回当前正在处理中的消息及其投递令牌。
func (scheduler *Scheduler) snapshotInflight() []inFlightMessage {
	scheduler.inFlightMu.Lock()
	defer scheduler.inFlightMu.Unlock()

	messages := make([]inFlightMessage, 0, len(scheduler.inFlightIds))
	for id, token := range scheduler.inFlightIds {
		messages = append(messages, inFlightMessage{id: id, token: token})
	}
	return messages
}

// nextWait 计算下一次轮询前的等待时间。
func (scheduler *Scheduler) nextWait(result acquireResult) time.Duration {
	if result.nextRunAt <= 0 || result.now <= 0 {
		return scheduler.pollInterval
	}

	interval := time.Duration(result.nextRunAt-result.now) * time.Millisecond
	if interval <= 0 {
		return minPollInterval
	}
	if interval > scheduler.pollInterval {
		return scheduler.pollInterval
	}
	if interval < minPollInterval {
		return minPollInterval
	}
	return interval
}

func (scheduler *Scheduler) sleep(ctx context.Context, interval time.Duration) bool {
	if interval <= 0 {
		interval = minPollInterval
	}

	t := time.NewTimer(interval)
	defer t.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func (scheduler *Scheduler) reportError(ctx context.Context, err error) {
	if err == nil {
		return
	}

	handler, ok := scheduler.errorHook.Load().(ErrorHandler)
	if !ok || handler == nil {
		return
	}

	defer func() {
		_ = recover()
	}()
	handler(context.WithoutCancel(ctx), err)
}

func (scheduler *Scheduler) reportPanic(ctx context.Context, value any) {
	handler, ok := scheduler.panicHook.Load().(PanicHandler)
	if !ok || handler == nil {
		return
	}

	defer func() {
		_ = recover()
	}()
	handler(context.WithoutCancel(ctx), value)
}

// randomToken 生成一个随机的投递令牌。
//
// 令牌用于区分"这次投递"和"之前那次投递"：
// 一个消费者超时退出后，消息会被回收并交给别的实例，
// 此时旧消费者迟到的确认/失败回调必须被识别出来并丢弃。
//
// 它只需要"不同次领取之间不重复"，不需要可读性，也不需要防伪造：
// 令牌本来就存在消息自己的 key 上，谁都能读到。
func randomToken() string {
	return uuid.NewString()
}

func stringValue(value any) string {
	switch v := value.(type) {
	case string:
		return v
	case []byte:
		return string(v)
	case nil:
		return ""
	default:
		return fmt.Sprint(v)
	}
}

func int64Value(value any) int64 {
	switch v := value.(type) {
	case int64:
		return v
	case int:
		return int64(v)
	case float64:
		return int64(v)
	case string:
		n, _ := strconv.ParseInt(v, 10, 64)
		return n
	case []byte:
		n, _ := strconv.ParseInt(string(v), 10, 64)
		return n
	case nil:
		return 0
	default:
		n, _ := strconv.ParseInt(fmt.Sprint(v), 10, 64)
		return n
	}
}
