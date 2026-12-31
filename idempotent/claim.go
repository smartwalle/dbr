package idempotent

import (
	"context"
	"sync"
	"time"

	"github.com/smartwalle/dbr"
	"github.com/smartwalle/dbr/idempotent/internal"
)

// ClaimStatus 是 Begin 或 TryBegin 返回的 Claim 的状态。
type ClaimStatus uint8

const (
	// ClaimStatusAcquired 表示本次占位成功，调用方可以执行业务。
	ClaimStatusAcquired ClaimStatus = iota + 1

	// ClaimStatusInProgress 表示同一个 key 有别的调用正在执行。
	// TryBegin 会立即返回这个状态，Begin 会继续等待。
	ClaimStatusInProgress

	// ClaimStatusCompleted 表示这个 key 已经成功过，Claim.Value 返回上次保存的结果。
	ClaimStatusCompleted
)

// Claim 是 Begin 或 TryBegin 返回的幂等占位凭证。
//
// 只有 Begin 或 TryBegin 刚返回的、Status 为 ClaimStatusAcquired 的 Claim 才能调用
// Complete、Abort、Renew 或 KeepAlive；其它情况调用返回 ErrClaimLost。
type Claim struct {
	client dbr.Client

	// key 是幂等 key 在 Redis 里的 key，token 是这次占位的唯一标识。
	// 完成、放弃和续期都靠 token 确认操作的是自己持有的那一份。
	key   string
	token string

	// lease 是这次占位的租约时长，续期时按它延长到期时间。
	lease time.Duration

	// retention 是 Complete 成功后结果的保留时长。
	retention time.Duration

	// status 是 Begin 或 TryBegin 返回时的状态，这个 Claim 的整个生命周期内不变。
	status ClaimStatus

	// mu 保护 held、value、keepAliveCancel 和 keepAliveStarted：
	// 它们由调用方和后台续期的协程共同访问。
	mu               sync.Mutex
	held             bool
	value            []byte
	keepAliveCancel  context.CancelFunc
	keepAliveStarted bool
}

// Status 返回 Begin 或 TryBegin 给出这个 Claim 时的状态，之后不会改变。
func (c *Claim) Status() ClaimStatus {
	return c.status
}

// Value 返回这个 Claim 保存的成功结果。
//
// Begin 或 TryBegin 返回 ClaimStatusCompleted 时，它是上次 Complete 保存的结果；
// 自己调用 Complete 成功之后也能读到这次传入的结果。其它情况返回 nil。
// value 按原样保存：nil 和空 []byte 都表现为长度为零的切片，不区分。
func (c *Claim) Value() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.value
}

// Complete 把占位标记为成功，并保存 value，后续的 Begin 或 TryBegin 会直接拿到这个结果。
//
// value 会原样保存在 Redis 的 HASH 里，建议只存需要回放的小结果（例如状态码、ID 或小段 JSON）。
// 包不限制 value 的大小，过大的结果会占用 Redis 内存并增加网络开销。
//
// 只有当前 token 还持有这个占位时才能成功，否则返回 ErrClaimLost。
// Redis 出错时占位还是自己的，调用方可以重试。
//
// 成功之后这个 Claim 不能再使用，再调用 Complete、Abort、Renew 或 KeepAlive 返回 ErrClaimLost。
func (c *Claim) Complete(ctx context.Context, value []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.held {
		return ErrClaimLost
	}

	// 先停掉后台续租：完成后不能再续上这个占位。
	c.stopKeepAliveLocked()

	completeCtx, completeCancel := context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
	defer completeCancel()

	completed, err := c.client.RunScript(completeCtx, internal.CompleteScript,
		[]string{c.key}, c.token, string(value), c.retention.Milliseconds()).Int()
	if err != nil {
		return err
	}
	if completed != 1 {
		c.clearLocked(c.token)
		return ErrClaimLost
	}

	c.held = false
	c.token = ""
	c.value = value
	return nil
}

// Abort 放弃这次占位，删除 processing 记录，允许下一次 Begin 或 TryBegin 立刻重新占位。
//
// 只有业务确认没有产生副作用时才调用。占位已经不属于自己时返回 ErrClaimLost。
// Redis 出错时占位还是自己的，调用方可以重试。
func (c *Claim) Abort(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.held {
		return ErrClaimLost
	}

	// 先停掉后台续租：放弃过程中占位不能再被续上。
	c.stopKeepAliveLocked()

	abortCtx, abortCancel := context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
	defer abortCancel()

	aborted, err := c.client.RunScript(abortCtx, internal.AbortScript, []string{c.key}, c.token).Int()
	if err != nil {
		return err
	}

	c.held = false
	c.token = ""

	if aborted != 1 {
		return ErrClaimLost
	}
	return nil
}

// Renew 续期一次，把占位的到期时间延长一个租约周期。
//
// 占位已经失效（租约过期，或者已经完成/放弃）时返回 ErrClaimLost。
//
// 它也是临界区里的心跳：关键步骤之间调用一次，
// 返回错误说明占位已经不属于自己了，这时必须放弃临界区，不能再往下做。
func (c *Claim) Renew(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.held {
		return ErrClaimLost
	}

	renewed, err := c.client.RunScript(ctx, internal.RenewScript,
		[]string{c.key}, c.token, c.lease.Milliseconds()).Int()
	if err != nil {
		return err
	}
	if renewed != 1 {
		c.clearLocked(c.token)
		return ErrClaimLost
	}
	return nil
}

// KeepAlive 为占位启动后台续租，直到 ctx 取消或续租失败。
//
// 调用方需要在 Begin 或 TryBegin 拿到 ClaimStatusAcquired 后显式调用此方法，二者都不会自动启用后台续租。
// 启动失败会同步返回错误；启动成功后，返回的 channel 会在后台续租停止时关闭。
//
// 返回的 channel 在以下情况关闭：ctx 取消、Complete 或 Abort 释放占位，
// 或者后台续租失败（Redis 出错，或者占位已经不属于当前持有者）。
// 调用方没有主动停止续租而 channel 被关闭时，说明续租已经失败，必须立即停止业务。
//
// 租约必须不小于 5 秒，否则返回 ErrLeaseTooShort。
// 后台续租只延长租约，不负责 Complete 或 Abort。
//
// ctx 决定后台续期的存活时间：传请求级的 context，请求结束续期就跟着停了。
// KeepAlive 只能成功启动一次，重复调用返回 ErrKeepAliveStarted。
func (c *Claim) KeepAlive(ctx context.Context) (<-chan struct{}, error) {
	c.mu.Lock()
	if !c.held {
		c.mu.Unlock()
		return nil, ErrClaimLost
	}
	if c.lease < defaultKeepAliveMinLease {
		c.mu.Unlock()
		return nil, ErrLeaseTooShort
	}
	if c.keepAliveStarted {
		c.mu.Unlock()
		return nil, ErrKeepAliveStarted
	}
	var token = c.token
	var lease = c.lease
	c.mu.Unlock()

	// 先同步续期一次：续不上就当场返回错误，不启动后台协程。
	renewed, err := c.client.RunScript(ctx, internal.RenewScript,
		[]string{c.key}, token, lease.Milliseconds()).Int()
	if err != nil {
		return nil, err
	}
	if renewed != 1 {
		c.clear(token)
		return nil, ErrClaimLost
	}

	keepAliveCtx, keepAliveCancel := context.WithCancel(ctx)

	c.mu.Lock()
	if !c.held || c.token != token {
		c.mu.Unlock()
		keepAliveCancel()
		return nil, ErrClaimLost
	}
	// 并发调用可能都通过了上面的初步检查，这里持锁再确认一次。
	if c.keepAliveStarted {
		c.mu.Unlock()
		keepAliveCancel()
		return nil, ErrKeepAliveStarted
	}
	c.keepAliveStarted = true
	c.keepAliveCancel = keepAliveCancel
	c.mu.Unlock()

	go c.keepAlive(keepAliveCtx, token, lease, keepAliveCancel)

	return keepAliveCtx.Done(), nil
}

// keepAlive 后台续租协程：按固定间隔把占位的到期时间往后延。
// 退出时取消 keepAliveCtx，关闭它交给调用方的 Done channel。
func (c *Claim) keepAlive(ctx context.Context, token string, lease time.Duration, cancel context.CancelFunc) {
	defer cancel()

	var ticker = time.NewTicker(keepAliveDelay(lease))
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if ctx.Err() != nil {
				return
			}
			// 续期失败（Redis 出错，或者占位已经不属于当前持有者）就停止续租。
			if err := c.renew(ctx, token, lease); err != nil {
				return
			}
		}
	}
}

// renew 续期一次，占位已经不属于当前持有者时清除持有状态。
func (c *Claim) renew(ctx context.Context, token string, lease time.Duration) error {
	renewed, err := c.client.RunScript(ctx, internal.RenewScript,
		[]string{c.key}, token, lease.Milliseconds()).Int()
	if err != nil {
		return err
	}
	if renewed != 1 {
		c.clear(token)
		return ErrClaimLost
	}
	return nil
}

// stopKeepAliveLocked 停止后台续租，调用方必须持有 c.mu。
func (c *Claim) stopKeepAliveLocked() {
	if c.keepAliveCancel != nil {
		c.keepAliveCancel()
		c.keepAliveCancel = nil
	}
}

// clear 清除持有状态，只在 token 还是自己的那份时清除。
func (c *Claim) clear(token string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.clearLocked(token)
}

// clearLocked 清除持有状态，调用方必须持有 c.mu。
func (c *Claim) clearLocked(token string) {
	if c.token != token {
		return
	}
	c.token = ""
	c.held = false
}

// keepAliveDelay 返回后台续租的间隔，取租约时长的三分之一和最小间隔的较大值。
func keepAliveDelay(lease time.Duration) time.Duration {
	var delay = lease / 3
	if delay < defaultKeepAliveMinDelay {
		return defaultKeepAliveMinDelay
	}
	return delay
}
