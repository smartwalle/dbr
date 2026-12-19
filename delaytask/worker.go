package delaytask

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/smartwalle/dbr/delaytask/internal"
)

// minPollInterval 是两次轮询之间的最小间隔。
const minPollInterval = 10 * time.Millisecond

// backoffJitterRatio 是重试退避的随机抖动比例。
//
// 抖动范围是 [1-20%, 1+20%]：
// 一批消息同时失败、又同时重试，会形成周期性的流量尖峰，
// 加一点随机能把尖峰摊平，对 Redis 更友好。
const backoffJitterRatio = 0.2

// minRenewInterval 是续期的最小间隔。
//
// 续期要经过一次 Redis 往返，间隔太密没有意义；
// 但租约比这个间隔还短的话，消息会在被续上之前就过期。
const minRenewInterval = 200 * time.Millisecond

// inFlightMessage 是一个正在处理中的消息及其投递令牌、租约。
type inFlightMessage struct {
	id    string
	token string
	lease time.Duration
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

		result, err := scheduler.acquire(ctx, count)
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
	for range count {
		<-scheduler.slots
	}
}

// dispatch 分发消息，并把多余的槽位归还。
func (scheduler *Scheduler) dispatch(ctx context.Context, handlerCtx context.Context, messages []*Message, reserved int) {
	interval := scheduler.renewInterval()
	for _, message := range messages {
		scheduler.handlers.Add(1)
		scheduler.processing.Add(1)
		// 在交给执行器之前登记，保证从领取到处理完成期间租约都能被续期。
		scheduler.addInflight(message.id, message.token, message.lease)
		// 租约比当前续期间隔还短时，续期协程要重新算一次间隔，
		// 否则这条消息会在被续上之前就过期。
		// 登记必须排在唤醒前面：续期协程重算间隔时要能看到这条消息的租约。
		if message.lease > 0 && message.lease/3 < interval {
			scheduler.wakeRenewer()
		}
		scheduler.executor(func() {
			scheduler.execute(ctx, handlerCtx, message)
		})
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
	// 每条消息返回 id、body、投递次数、租约四个字段
	for i := 2; i+3 < len(raw); i += 4 {
		result.messages = append(result.messages, &Message{
			id:       stringValue(raw[i]),
			queue:    scheduler.queue,
			body:     stringValue(raw[i+1]),
			attempts: int(int64Value(raw[i+2])),
			token:    token,
			lease:    time.Duration(int64Value(raw[i+3])) * time.Millisecond,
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

// backoff 计算第 attempts 次投递失败后的退避时间。
//
// 采用指数退避，并叠加随机抖动：
// 一批消息同时失败时如果都按同样的时间重试，就会形成周期性的尖峰，
// 抖动能把这个尖峰摊平。
func (scheduler *Scheduler) backoff(attempts int) time.Duration {
	if attempts < 1 {
		attempts = 1
	}

	delay := scheduler.retryBackoff
	for i := 1; i < attempts; i++ {
		if delay >= scheduler.maxRetryBackoff/2 {
			delay = scheduler.maxRetryBackoff
			break
		}
		delay *= 2
	}
	if delay > scheduler.maxRetryBackoff {
		delay = scheduler.maxRetryBackoff
	}

	delay = time.Duration(float64(delay) * (1 + (rand.Float64()*2-1)*backoffJitterRatio))
	if delay > scheduler.maxRetryBackoff {
		delay = scheduler.maxRetryBackoff
	}
	return delay
}

// runReaper 定期回收租约过期的消息，重新放回待触发集合。
// 消费进程异常退出时，消息就是靠这里恢复的。
func (scheduler *Scheduler) runReaper(ctx context.Context) {
	timer := time.NewTimer(scheduler.reclaimInterval())
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			if _, err := scheduler.requeue(ctx, scheduler.reclaimBatchSize); err != nil {
				scheduler.reportError(ctx, err)
			}
			timer.Reset(scheduler.reclaimInterval())
		}
	}
}

// reclaimInterval 返回回收器的扫描周期。
//
// 租约越短，消息过期后越应该马上被接管，所以周期取在途消息里最短租约
// 与队列默认租约中较小者的一半：
// 周期太长会让过期消息白白等在 inflight 里，周期太短又给 Redis 增加无谓的扫描压力。
func (scheduler *Scheduler) reclaimInterval() time.Duration {
	lease := scheduler.minInFlightLease()
	if lease <= 0 || scheduler.leaseDuration < lease {
		lease = scheduler.leaseDuration
	}

	interval := lease / 2
	if interval > time.Second {
		interval = time.Second
	}
	if interval < 100*time.Millisecond {
		interval = 100 * time.Millisecond
	}
	return interval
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
	timer := time.NewTimer(scheduler.renewInterval())
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-scheduler.renewWake:
			// 出现了租约更短的消息，续期间隔要立刻跟着缩短
			timer.Reset(scheduler.renewInterval())
		case <-timer.C:
			scheduler.renewLeases(ctx)
			timer.Reset(scheduler.renewInterval())
		}
	}
}

// renewInterval 返回续期间隔。
//
// 取在途消息里最短租约的三分之一，保证最短的那条也能在到期前被续上；
// 没有在途消息时用队列的默认租约。
func (scheduler *Scheduler) renewInterval() time.Duration {
	lease := scheduler.minInFlightLease()
	if lease <= 0 {
		lease = scheduler.leaseDuration
	}
	return max(lease/3, minRenewInterval)
}

// wakeRenewer 通知续期协程重新计算续期间隔。
func (scheduler *Scheduler) wakeRenewer() {
	select {
	case scheduler.renewWake <- struct{}{}:
	default:
		// 已经有通知在排队了，不用重复发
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
		end := min(start+chunkSize, len(messages))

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
func (scheduler *Scheduler) addInflight(id string, token string, lease time.Duration) {
	scheduler.inFlightMu.Lock()
	defer scheduler.inFlightMu.Unlock()
	scheduler.inFlightIds[id] = inFlightMessage{id: id, token: token, lease: lease}
}

// removeInflight 注销一个已经处理完的消息。
//
// 只在令牌匹配时才注销：同一个消息 id 可能因为租约过期被重新投递，
// 旧的处理者结束时不能把新一次投递的登记信息删掉。
func (scheduler *Scheduler) removeInflight(id string, token string) {
	scheduler.inFlightMu.Lock()
	defer scheduler.inFlightMu.Unlock()
	if current, ok := scheduler.inFlightIds[id]; ok && current.token == token {
		delete(scheduler.inFlightIds, id)
	}
}

// snapshotInflight 返回当前正在处理中的消息及其投递令牌。
func (scheduler *Scheduler) snapshotInflight() []inFlightMessage {
	scheduler.inFlightMu.Lock()
	defer scheduler.inFlightMu.Unlock()

	messages := make([]inFlightMessage, 0, len(scheduler.inFlightIds))
	for _, message := range scheduler.inFlightIds {
		messages = append(messages, message)
	}
	return messages
}

// minInFlightLease 返回在途消息中最短的租约，没有在途消息时返回 0。
func (scheduler *Scheduler) minInFlightLease() time.Duration {
	scheduler.inFlightMu.Lock()
	defer scheduler.inFlightMu.Unlock()

	lease := time.Duration(0)
	for _, message := range scheduler.inFlightIds {
		if lease == 0 || message.lease < lease {
			lease = message.lease
		}
	}
	return lease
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
