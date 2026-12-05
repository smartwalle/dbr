package redislock

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/redis/go-redis/v9"
)

var (
	// ErrLockFailed 表示获取锁失败。
	// 常见原因：锁已被其它持有者持有，或者在超时时间内一直没有获取成功。
	ErrLockFailed = errors.New("redislock: failed to acquire lock")

	// ErrLockNotHeld 表示当前没有持有锁，无法释放或续约。
	// 常见原因：锁已经过期，或者已经释放过。
	ErrLockNotHeld = errors.New("redislock: lock not held")

	// ErrLockAlreadyHeld 表示当前已经持有锁，不能重复获取。
	ErrLockAlreadyHeld = errors.New("redislock: lock already held")

	// ErrLockDurationTooShort 表示锁的持续时间太短，不满足自动续约的最小要求。
	// 自动续约要求 Duration 大于等于 2 秒。
	ErrLockDurationTooShort = errors.New("redislock: lock duration too short")
)

const (
	kKeepAliveMinDuration = 2 * time.Second
	kKeepAliveMinDelay    = kKeepAliveMinDuration / 3
)

// Lock 分布式锁
type Lock struct {
	client          redis.UniversalClient
	key             string
	mu              sync.Mutex
	token           string
	locked          bool
	keepAliveCancel context.CancelFunc
	options         *Options
}

// Options 分布式锁选项
type Options struct {
	// Duration 锁的最大持续时间。如果小于 2 秒，锁不会启用自动续期。
	Duration time.Duration

	// Timeout 获取锁超时时间，超过此时间后不再重试并返回错误，小于等于0则表示不会进行等待
	Timeout time.Duration

	// RetryDelay 重试间隔
	RetryDelay time.Duration
}

// Option 分布式锁选项函数
type Option func(*Options)

// WithDuration 设置锁最大持续时间。自动续期要求 duration 大于等于 2 秒。
func WithDuration(duration time.Duration) Option {
	return func(opts *Options) {
		if duration < time.Millisecond {
			duration = time.Millisecond * 100
		}
		opts.Duration = duration
	}
}

// WithRetryDelay 设置重试间隔
func WithRetryDelay(delay time.Duration) Option {
	return func(opts *Options) {
		if delay <= 0 {
			delay = time.Millisecond * 50
		}
		opts.RetryDelay = delay
	}
}

// WithTimeout 设置获取锁超时时间，即 Lock 方法的最大等待时间，如果小于等于0，获取锁没有成功也不会进行等待
func WithTimeout(timeout time.Duration) Option {
	return func(opts *Options) {
		opts.Timeout = timeout
	}
}

// defaultOptions 默认选项
func defaultOptions() *Options {
	return &Options{
		Duration:   2 * time.Second,        // 默认最大持续时间2秒
		Timeout:    5 * time.Second,        // 默认最大等待5秒
		RetryDelay: 100 * time.Millisecond, // 默认重试延迟100毫秒
	}
}

// New 创建分布式锁
func New(client redis.UniversalClient, key string, opts ...Option) *Lock {
	var options = defaultOptions()
	for _, opt := range opts {
		if opt != nil {
			opt(options)
		}
	}

	return &Lock{
		client:  client,
		key:     key,
		options: options,
	}
}

// Lock 获取锁，直到成功或上下文取消
func (m *Lock) Lock(ctx context.Context) (err error) {
	// 没有设置“获取锁超时时间”，则只尝试一次
	if m.options.Timeout <= 0 {
		return m.TryLock(ctx)
	}

	var acquireCtx, acquireCancel = context.WithTimeout(ctx, m.options.Timeout)
	defer acquireCancel()

	var timer *time.Timer

	for {
		select {
		case <-acquireCtx.Done():
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return ErrLockFailed
		default:
			if err = m.TryLock(acquireCtx); err == nil {
				return nil
			}
			if !errors.Is(err, ErrLockFailed) {
				return err
			}

			if timer == nil {
				timer = time.NewTimer(m.options.RetryDelay)
			} else {
				timer.Reset(m.options.RetryDelay)
			}

			select {
			case <-timer.C:
				continue
			case <-acquireCtx.Done():
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return ErrLockFailed
			}
		}
	}
}

// TryLock 尝试获取锁，会立即返回结果
func (m *Lock) TryLock(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.locked {
		return ErrLockAlreadyHeld
	}

	var token = uuid.New().String()
	acquired, err := acquireLock(ctx, m.client, m.key, token, m.options.Duration)
	if err != nil {
		return err
	}
	if !acquired {
		return ErrLockFailed
	}
	m.token = token
	m.locked = true
	return nil
}

// Unlock 释放锁
func (m *Lock) Unlock(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.locked {
		return ErrLockNotHeld
	}

	m.stopKeepAlive()
	success, err := releaseLock(ctx, m.client, m.key, m.token)
	if err != nil {
		return err
	}
	m.token = ""
	m.locked = false

	if !success {
		return ErrLockNotHeld
	}
	return nil
}

func (m *Lock) currentToken() (string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.locked {
		return "", false
	}
	return m.token, true
}

func (m *Lock) clearToken(token string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.token == token {
		m.stopKeepAlive()
		m.token = ""
		m.locked = false
	}
}

// KeepAlive 定期续约锁，直到 ctx 取消或续约失败。
//
// 调用方需要在成功获取锁后显式调用此方法，Lock/TryLock 不会自动启用后台续约。
// 启动失败会同步返回错误；启动成功后，后台续约失败会直接停止。
func (m *Lock) KeepAlive(ctx context.Context) error {
	if m.options.Duration < kKeepAliveMinDuration {
		return ErrLockDurationTooShort
	}

	var delay = m.keepAliveDelay()

	token, ok := m.currentToken()
	if !ok {
		return ErrLockNotHeld
	}

	success, err := extendLock(ctx, m.client, m.key, token, m.options.Duration)
	if err != nil {
		return err
	}
	if !success {
		m.clearToken(token)
		return ErrLockNotHeld
	}

	keepAliveCtx, keepAliveCancel := context.WithCancel(ctx)
	m.mu.Lock()
	if !m.locked || m.token != token {
		m.mu.Unlock()
		keepAliveCancel()
		return ErrLockNotHeld
	}
	m.stopKeepAlive()
	m.keepAliveCancel = keepAliveCancel
	m.mu.Unlock()

	go func() {
		var ticker = time.NewTicker(delay)
		defer ticker.Stop()
		defer keepAliveCancel()

		for {
			select {
			case <-keepAliveCtx.Done():
				return
			case <-ticker.C:
				if keepAliveCtx.Err() != nil {
					return
				}

				nSuccess, nErr := extendLock(keepAliveCtx, m.client, m.key, token, m.options.Duration)
				if nErr != nil {
					return
				}
				if !nSuccess {
					m.clearToken(token)
					return
				}
			}
		}
	}()

	return nil
}

func (m *Lock) keepAliveDelay() time.Duration {
	var delay = m.options.Duration / 3
	if delay < kKeepAliveMinDelay {
		return kKeepAliveMinDelay
	}
	return delay
}

func (m *Lock) stopKeepAlive() {
	if m.keepAliveCancel != nil {
		m.keepAliveCancel()
		m.keepAliveCancel = nil
	}
}

// Lua scripts
var (
	acquireScript = redis.NewScript(`
		if redis.call("SET", KEYS[1], ARGV[1], "PX", ARGV[2], "NX") then
			return 1
		else
			return 0
		end
	`)

	releaseScript = redis.NewScript(`
		if redis.call("GET", KEYS[1]) == ARGV[1] then
			return redis.call("DEL", KEYS[1])
		else
			return 0
		end
	`)

	extendScript = redis.NewScript(`
		if redis.call("GET", KEYS[1]) == ARGV[1] then
			return redis.call("PEXPIRE", KEYS[1], ARGV[2])
		else
			return 0
		end
	`)
)

// acquireLock 获取锁
func acquireLock(ctx context.Context, client redis.UniversalClient, key, token string, duration time.Duration) (bool, error) {
	result, err := acquireScript.Run(ctx, client, []string{key}, token, duration.Milliseconds()).Int()
	if err != nil {
		return false, err
	}
	return result == 1, nil
}

// releaseLock 释放锁
func releaseLock(ctx context.Context, client redis.UniversalClient, key, token string) (bool, error) {
	releaseCtx, releaseCancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second*2)
	defer releaseCancel()

	result, err := releaseScript.Run(releaseCtx, client, []string{key}, token).Int()
	if err != nil {
		return false, err
	}
	return result == 1, nil
}

// extendLock 续约锁
func extendLock(ctx context.Context, client redis.UniversalClient, key, token string, duration time.Duration) (bool, error) {
	result, err := extendScript.Run(ctx, client, []string{key}, token, duration.Milliseconds()).Int()
	if err != nil {
		return false, err
	}
	return result == 1, nil
}
