package semaphore

import (
	"context"
	"sync"
	"time"

	"github.com/smartwalle/dbr"
	"github.com/smartwalle/dbr/semaphore/internal"
)

const (
	// releaseTimeout 是释放许可的最长等待时间。
	// 释放许可用独立的 context，不受调用方 context 取消影响。
	// 这个时间给得比其它操作宽：释放失败的话许可不会归还，
	// 别的实例要一直等到租约到期，代价远大于释放慢一点。
	releaseTimeout = 5 * time.Second
)

// Permit 是一份已经获取到的许可，只能释放一次。
//
// 释放之后再调用 Release、Renew 或 KeepAlive 返回 ErrPermitNotHeld。
type Permit struct {
	client dbr.Client

	// key 是许可集合的 key，token 是这份许可的标识。
	// 释放和续期都靠 token 确认操作的是自己持有的那一份。
	key   string
	token string

	// lease 是这份许可的租约时长，续期时按它延长到期时间。
	lease time.Duration

	// mu 保护 token、held、keepAliveCancel 和 keepAliveStarted：
	// 它们由调用方和后台续期的协程共同访问。
	mu               sync.Mutex
	held             bool
	keepAliveCancel  context.CancelFunc
	keepAliveStarted bool
}

// Release 归还这份许可。
//
// 许可已经失效（租约过期，或者已经释放过）时返回 ErrPermitNotHeld，调用方需要重新获取。
// Redis 出错时保留持有状态，调用方可以重试；
// 这时后台续期已经停了，许可会在租约到期后自己消失，不会一直占着。
func (p *Permit) Release(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if !p.held {
		return ErrPermitNotHeld
	}

	// 先停掉后台续租：释放过程中许可不能再被续上。
	if p.keepAliveCancel != nil {
		p.keepAliveCancel()
		p.keepAliveCancel = nil
	}

	// 释放许可用独立的 context：调用方的 context 取消时也要把许可还回去。
	releaseCtx, releaseCancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
	defer releaseCancel()

	released, err := p.client.RunScript(releaseCtx, internal.ReleaseScript,
		[]string{p.key}, p.token).Int()
	if err != nil {
		return err
	}

	p.token = ""
	p.held = false

	if released != 1 {
		return ErrPermitNotHeld
	}
	return nil
}

// Renew 续租一次，把许可的到期时间延长一个租约周期。
//
// 许可已经失效（租约过期，或者已经释放过）时返回 ErrPermitNotHeld。
//
// 它也是临界区里的心跳：关键步骤之间调用一次，
// 返回错误说明许可已经不属于自己了，这时必须放弃临界区，不能再往下做。
func (p *Permit) Renew(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if !p.held {
		return ErrPermitNotHeld
	}

	renewed, err := p.client.RunScript(ctx, internal.RenewScript,
		[]string{p.key}, p.token, p.lease.Milliseconds()).Int()
	if err != nil {
		return err
	}
	if renewed != 1 {
		p.clearHeld(p.token)
		return ErrPermitNotHeld
	}
	return nil
}

// KeepAlive 为许可启动后台续租，直到 ctx 取消或续租失败。
//
// 调用方需要在成功获取许可后显式调用此方法，Acquire/TryAcquire 不会自动启用后台续租。
// 启动失败会同步返回错误；启动成功后，返回的 channel 会在后台续租停止时关闭。
//
// 返回的 channel 在以下情况关闭：ctx 取消、Release 归还许可，
// 或者后台续租失败（Redis 出错，或者许可已经不属于当前持有者）。
// 调用方没有主动停止续租而 channel 被关闭时，说明续租已经失败，必须立即停止临界区。
//
// 租约必须不小于 5 秒，否则返回 ErrLeaseTooShort。
// 后台续租只延长租约，不负责归还许可：许可用完仍然要调用 Release。
//
// ctx 决定后台续租的存活时间：传请求级的 context，请求结束续期就跟着停了。
// KeepAlive 只能成功启动一次，重复调用返回 ErrKeepAliveStarted。
func (p *Permit) KeepAlive(ctx context.Context) (<-chan struct{}, error) {
	p.mu.Lock()
	if !p.held {
		p.mu.Unlock()
		return nil, ErrPermitNotHeld
	}
	if p.lease < defaultKeepAliveMinLease {
		p.mu.Unlock()
		return nil, ErrLeaseTooShort
	}
	if p.keepAliveStarted {
		p.mu.Unlock()
		return nil, ErrKeepAliveStarted
	}
	var token = p.token
	var lease = p.lease
	p.mu.Unlock()

	// 先同步续租一次：续不上就当场返回错误，不启动后台协程。
	renewed, err := p.client.RunScript(ctx, internal.RenewScript,
		[]string{p.key}, token, lease.Milliseconds()).Int()
	if err != nil {
		return nil, err
	}
	if renewed != 1 {
		p.clear(token)
		return nil, ErrPermitNotHeld
	}

	keepAliveCtx, keepAliveCancel := context.WithCancel(ctx)

	p.mu.Lock()
	if !p.held || p.token != token {
		p.mu.Unlock()
		keepAliveCancel()
		return nil, ErrPermitNotHeld
	}
	// 并发调用可能都通过了上面的初步检查，这里持锁再确认一次。
	if p.keepAliveStarted {
		p.mu.Unlock()
		keepAliveCancel()
		return nil, ErrKeepAliveStarted
	}
	p.keepAliveStarted = true
	p.keepAliveCancel = keepAliveCancel
	p.mu.Unlock()

	go p.keepAlive(keepAliveCtx, token, lease, keepAliveCancel)

	return keepAliveCtx.Done(), nil
}

// keepAlive 后台续租协程：按固定间隔把许可的到期时间往后延。
// 退出时取消 keepAliveCtx，关闭它交给调用方的 Done channel。
func (p *Permit) keepAlive(ctx context.Context, token string, lease time.Duration, cancel context.CancelFunc) {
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
			// 续租失败（Redis 出错，或者许可已经不属于当前持有者）就停止续租。
			if err := p.renew(ctx, token, lease); err != nil {
				return
			}
		}
	}
}

// renew 续租一次，许可已经不属于当前持有者时清除持有状态。
func (p *Permit) renew(ctx context.Context, token string, lease time.Duration) error {
	renewed, err := p.client.RunScript(ctx, internal.RenewScript,
		[]string{p.key}, token, lease.Milliseconds()).Int()
	if err != nil {
		return err
	}
	if renewed != 1 {
		p.clear(token)
		return ErrPermitNotHeld
	}
	return nil
}

// clear 清除持有状态，只在 token 还是自己的那份时清除。
func (p *Permit) clear(token string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.clearHeld(token)
}

// clearHeld 清除持有状态，调用方必须持有 p.mu。
func (p *Permit) clearHeld(token string) {
	if p.token != token {
		return
	}
	p.token = ""
	p.held = false
}

// keepAliveDelay 返回后台续租的间隔，取租约时长的三分之一和最小间隔的较大值。
func keepAliveDelay(lease time.Duration) time.Duration {
	var delay = lease / 3
	if delay < defaultKeepAliveMinDelay {
		return defaultKeepAliveMinDelay
	}
	return delay
}
