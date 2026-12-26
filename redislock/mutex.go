package redislock

import (
	"context"
	"sync"
	"time"

	"github.com/smartwalle/dbr"
	"github.com/smartwalle/dbr/redislock/internal"
)

const (
	// releaseTimeout 是释放锁的最长等待时间。
	// 释放锁用独立的 context，不受调用方 context 取消影响。
	// 这个时间给得比其它操作宽：释放失败的话锁不会释放，
	// 别的实例要一直等到租约到期，代价远大于释放慢一点。
	releaseTimeout = 5 * time.Second
)

// Mutex 是一次加锁成功后拿到的持有者，只能释放一次。
//
// 释放之后再调用 Unlock、Renew 或 KeepAlive 返回 ErrLockNotHeld。
type Mutex struct {
	client dbr.Client

	// key 是锁在 Redis 里的 key，token 是这次加锁的持有者标识。
	// 释放和续期都靠 token 确认操作的是自己持有的那一份锁。
	key   string
	token string

	// lease 是这次加锁的租约时长，续期时按它延长到期时间。
	lease time.Duration

	// mu 保护 token、locked 和 cancel：
	// 它们由调用方和后台续期的协程共同访问。
	mu     sync.Mutex
	locked bool
	cancel context.CancelFunc
}

// Unlock 释放锁。
//
// 锁已经失效（租约过期，或者已经释放过）时返回 ErrLockNotHeld。
// Redis 出错时保留持有状态，调用方可以重试；
// 这时后台续期已经停了，锁会在租约到期后自己消失，不会一直占着。
func (m *Mutex) Unlock(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.locked {
		return ErrLockNotHeld
	}

	// 先停掉后台续租：释放过程中锁不能再被续上。
	if m.cancel != nil {
		m.cancel()
		m.cancel = nil
	}

	// 释放锁用独立的 context：调用方的 context 取消时也要把锁还回去。
	releaseCtx, releaseCancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
	defer releaseCancel()

	released, err := m.client.RunScript(releaseCtx, internal.ReleaseScript,
		[]string{m.key}, m.token).Int()
	if err != nil {
		return err
	}

	m.token = ""
	m.locked = false

	if released != 1 {
		return ErrLockNotHeld
	}
	return nil
}

// Renew 续期一次，把锁的到期时间延长一个租约周期。
//
// 锁已经失效（租约过期，或者已经释放过）时返回 ErrLockNotHeld。
//
// 它也是临界区里的心跳：关键步骤之间调用一次，
// 返回错误说明锁已经不属于自己了，这时必须放弃临界区，不能再往下做。
func (m *Mutex) Renew(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.locked {
		return ErrLockNotHeld
	}

	renewed, err := m.client.RunScript(ctx, internal.RenewScript,
		[]string{m.key}, m.token, m.lease.Milliseconds()).Int()
	if err != nil {
		return err
	}
	if renewed != 1 {
		m.clearLocked(m.token)
		return ErrLockNotHeld
	}
	return nil
}

// KeepAlive 为锁启动后台续租，直到 ctx 取消或续租失败。
//
// 调用方需要在成功获取锁后显式调用此方法，Lock/TryLock 不会自动启用后台续租。
// 启动失败会同步返回错误；启动成功后，后台续租失败会直接停止。
//
// 租约必须不小于 5 秒，否则返回 ErrLockLeaseTooShort。
// 后台续租只延长租约，不负责释放锁：锁用完仍然要调用 Unlock。
//
// ctx 决定后台续期的存活时间：传请求级的 context，请求结束续期就跟着停了。
// 重复调用会替换掉上一个后台续租，不会同时续同一把锁。
func (m *Mutex) KeepAlive(ctx context.Context) error {
	m.mu.Lock()
	if !m.locked {
		m.mu.Unlock()
		return ErrLockNotHeld
	}
	if m.lease < defaultKeepAliveMinLease {
		m.mu.Unlock()
		return ErrLockLeaseTooShort
	}
	var token = m.token
	var lease = m.lease
	m.mu.Unlock()

	// 先同步续期一次：续不上就当场返回错误，不启动后台协程。
	renewed, err := m.client.RunScript(ctx, internal.RenewScript,
		[]string{m.key}, token, lease.Milliseconds()).Int()
	if err != nil {
		return err
	}
	if renewed != 1 {
		m.clear(token)
		return ErrLockNotHeld
	}

	keepAliveCtx, keepAliveCancel := context.WithCancel(ctx)

	m.mu.Lock()
	if !m.locked || m.token != token {
		m.mu.Unlock()
		keepAliveCancel()
		return ErrLockNotHeld
	}
	// 重复启动后台续租时先取消上一个，避免两个协程同时续同一把锁。
	if m.cancel != nil {
		m.cancel()
	}
	m.cancel = keepAliveCancel
	m.mu.Unlock()

	go m.keepAlive(keepAliveCtx, token, lease)

	return nil
}

// keepAlive 后台续租协程：按固定间隔把锁的到期时间往后延。
func (m *Mutex) keepAlive(ctx context.Context, token string, lease time.Duration) {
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
			// 续期失败（Redis 出错，或者锁已经不属于当前持有者）就停止续租。
			// 锁还有没有效，调用方在 Unlock 或 Renew 的返回值里能看到。
			if err := m.renew(ctx, token, lease); err != nil {
				return
			}
		}
	}
}

// renew 续期一次，锁已经不属于当前持有者时清除持有状态。
func (m *Mutex) renew(ctx context.Context, token string, lease time.Duration) error {
	renewed, err := m.client.RunScript(ctx, internal.RenewScript,
		[]string{m.key}, token, lease.Milliseconds()).Int()
	if err != nil {
		return err
	}
	if renewed != 1 {
		m.clear(token)
		return ErrLockNotHeld
	}
	return nil
}

// clear 清除持有状态，只在 token 还是自己的那份时清除。
func (m *Mutex) clear(token string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.clearLocked(token)
}

// clearLocked 清除持有状态，调用方必须持有 m.mu。
func (m *Mutex) clearLocked(token string) {
	if m.token != token {
		return
	}
	m.token = ""
	m.locked = false
}

// keepAliveDelay 返回后台续租的间隔，取租约时长的三分之一和最小间隔的较大值。
func keepAliveDelay(lease time.Duration) time.Duration {
	var delay = lease / 3
	if delay < defaultKeepAliveMinDelay {
		return defaultKeepAliveMinDelay
	}
	return delay
}
