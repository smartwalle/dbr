package redislock_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/smartwalle/dbr"
	"github.com/smartwalle/dbr/redislock"
)

// newTestClient 返回测试用的 Redis 客户端。
//
// 没有配置 DBR_TEST_REDIS_ADDR 时跳过测试。
func newTestClient(t *testing.T) dbr.UniversalClient {
	t.Helper()

	var addr = os.Getenv("DBR_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("没有配置 DBR_TEST_REDIS_ADDR，跳过测试")
	}
	var password = os.Getenv("DBR_TEST_REDIS_PASSWORD")
	var db = 0
	if v := os.Getenv("DBR_TEST_REDIS_DB"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			t.Fatalf("DBR_TEST_REDIS_DB 不合法: %v", err)
		}
		db = n
	}

	client, err := dbr.New(addr, password, db, 4, 2)
	if err != nil {
		t.Skip("Redis 不可用，跳过测试:", err)
	}
	return client
}

// testKey 返回一个不会和其它用例撞上的锁名字。
func testKey(name string) string {
	return fmt.Sprintf("test:lock:%s:%s", name, uuid.NewString())
}

// lockKey 返回这把锁在 Redis 里的 key，用来检查锁的真实状态。
func lockKey(name string) string {
	return "dbr:redislock:{" + name + "}"
}

func TestLocker_LockAndUnlock(t *testing.T) {
	var client = newTestClient(t)
	var ctx = context.Background()
	var locker = redislock.New(client)
	var key = testKey("lock")

	mutex, err := locker.Lock(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Del(ctx, lockKey(key)) })

	// 锁已经被持有，其它实例抢不到。
	if _, err = locker.TryLock(ctx, key); !errors.Is(err, redislock.ErrLockFailed) {
		t.Fatalf("期望 ErrLockFailed，实际: %v", err)
	}

	// 释放。
	if err = mutex.Unlock(ctx); err != nil {
		t.Fatal(err)
	}

	// 重复释放。
	if err = mutex.Unlock(ctx); !errors.Is(err, redislock.ErrLockNotHeld) {
		t.Fatalf("期望 ErrLockNotHeld，实际: %v", err)
	}

	// 释放之后其它实例能拿到锁。
	mutex2, err := locker.TryLock(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if err = mutex2.Unlock(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestLocker_LockTimeout(t *testing.T) {
	var client = newTestClient(t)
	var ctx = context.Background()
	var key = testKey("timeout")
	var locker = redislock.New(client)

	mutex, err := locker.Lock(ctx, key, redislock.WithLease(10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer mutex.Unlock(ctx)

	var start = time.Now()
	_, err = locker.Lock(ctx, key, redislock.WithTimeout(300*time.Millisecond))
	if !errors.Is(err, redislock.ErrLockFailed) {
		t.Fatalf("期望 ErrLockFailed，实际: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 300*time.Millisecond {
		t.Fatalf("等待时间不足: %v", elapsed)
	}
}

func TestLocker_LockContextCanceled(t *testing.T) {
	var client = newTestClient(t)
	var locker = redislock.New(client)
	var key = testKey("cancel")

	var ctx, cancel = context.WithCancel(context.Background())
	cancel()

	_, err := locker.Lock(ctx, key)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("期望 context.Canceled，实际: %v", err)
	}
}

func TestLocker_InvalidKey(t *testing.T) {
	var client = newTestClient(t)
	var ctx = context.Background()
	var locker = redislock.New(client)

	for _, key := range []string{"", " ", "\t"} {
		if _, err := locker.Lock(ctx, key); !errors.Is(err, redislock.ErrInvalidKey) {
			t.Fatalf("Lock(%q) 期望 ErrInvalidKey，实际: %v", key, err)
		}
		if _, err := locker.TryLock(ctx, key); !errors.Is(err, redislock.ErrInvalidKey) {
			t.Fatalf("TryLock(%q) 期望 ErrInvalidKey，实际: %v", key, err)
		}
	}
}

func TestLocker_UnlockAfterLeaseExpired(t *testing.T) {
	var client = newTestClient(t)
	var ctx = context.Background()
	var locker = redislock.New(client)
	var key = testKey("expired")

	mutex, err := locker.Lock(ctx, key, redislock.WithLease(time.Second))
	if err != nil {
		t.Fatal(err)
	}

	// 租约到期，锁自动释放。
	time.Sleep(1200 * time.Millisecond)

	if err = mutex.Unlock(ctx); !errors.Is(err, redislock.ErrLockNotHeld) {
		t.Fatalf("期望 ErrLockNotHeld，实际: %v", err)
	}

	// 锁已经过期，其它实例能拿到。
	mutex2, err := locker.TryLock(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	defer mutex2.Unlock(ctx)
}

func TestLocker_Renew(t *testing.T) {
	var client = newTestClient(t)
	var ctx = context.Background()
	var locker = redislock.New(client)
	var key = testKey("renew")

	const lease = 10 * time.Second

	mutex, err := locker.Lock(ctx, key, redislock.WithLease(lease))
	if err != nil {
		t.Fatal(err)
	}
	defer mutex.Unlock(ctx)

	time.Sleep(time.Second)

	// 续期之前剩余时间已经比一个完整的租约短。
	before, err := client.PTTL(ctx, lockKey(key)).Result()
	if err != nil {
		t.Fatal(err)
	}
	if before <= 0 || before >= lease {
		t.Fatalf("续期之前的剩余时间不对: %v", before)
	}

	// 续期之后剩余时间又变回一个完整的租约。
	if err = mutex.Renew(ctx); err != nil {
		t.Fatal(err)
	}
	after, err := client.PTTL(ctx, lockKey(key)).Result()
	if err != nil {
		t.Fatal(err)
	}
	if after <= before {
		t.Fatalf("续期之后剩余时间没有变长: %v -> %v", before, after)
	}
	if after > lease {
		t.Fatalf("续期之后的剩余时间超过了租约时长: %v", after)
	}
}

func TestLocker_RenewNotHeld(t *testing.T) {
	var client = newTestClient(t)
	var ctx = context.Background()
	var locker = redislock.New(client)
	var key = testKey("renew-not-held")

	mutex, err := locker.Lock(ctx, key, redislock.WithLease(time.Second))
	if err != nil {
		t.Fatal(err)
	}

	time.Sleep(1200 * time.Millisecond)

	if err = mutex.Renew(ctx); !errors.Is(err, redislock.ErrLockNotHeld) {
		t.Fatalf("期望 ErrLockNotHeld，实际: %v", err)
	}
}

func TestLocker_KeepAlive(t *testing.T) {
	var client = newTestClient(t)
	var ctx = context.Background()
	var locker = redislock.New(client)
	var key = testKey("keepalive")

	mutex, err := locker.Lock(ctx, key, redislock.WithLease(10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer mutex.Unlock(ctx)

	if err = mutex.KeepAlive(ctx); err != nil {
		t.Fatal(err)
	}

	// 业务执行时间超过一个租约，后台续租让锁一直有效。
	time.Sleep(5 * time.Second)

	if _, err = locker.TryLock(ctx, key); !errors.Is(err, redislock.ErrLockFailed) {
		t.Fatalf("期望 ErrLockFailed，实际: %v", err)
	}

	ttl, err := client.PTTL(ctx, lockKey(key)).Result()
	if err != nil {
		t.Fatal(err)
	}
	if ttl <= 0 {
		t.Fatalf("后台续租之后锁已经过期: %v", ttl)
	}
}

func TestLocker_KeepAliveLeaseTooShort(t *testing.T) {
	var client = newTestClient(t)
	var ctx = context.Background()
	var locker = redislock.New(client)
	var key = testKey("keepalive-short")

	mutex, err := locker.Lock(ctx, key, redislock.WithLease(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer mutex.Unlock(ctx)

	if err = mutex.KeepAlive(ctx); !errors.Is(err, redislock.ErrLockLeaseTooShort) {
		t.Fatalf("期望 ErrLockLeaseTooShort，实际: %v", err)
	}

	// 3 秒同样不够：续期是一次网络往返，租约太短的话续期还在路上锁就过期了。
	short, err := locker.Lock(ctx, key+":3s", redislock.WithLease(3*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer short.Unlock(ctx)

	if err = short.KeepAlive(ctx); !errors.Is(err, redislock.ErrLockLeaseTooShort) {
		t.Fatalf("期望 ErrLockLeaseTooShort，实际: %v", err)
	}
}

func TestLocker_UnlockWithCanceledContext(t *testing.T) {
	var client = newTestClient(t)
	var locker = redislock.New(client)
	var key = testKey("unlock-canceled")

	mutex, err := locker.Lock(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}

	// 调用方的 context 已经取消，锁也要还回去。
	var ctx, cancel = context.WithCancel(context.Background())
	cancel()
	if err = mutex.Unlock(ctx); err != nil {
		t.Fatal(err)
	}

	// 锁已经还回去了，其它实例能拿到。
	mutex2, err := locker.TryLock(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	defer mutex2.Unlock(context.Background())
}

// TestLocker_ConcurrentExclusive 验证同一时刻只有一个持有者能进入临界区。
func TestLocker_ConcurrentExclusive(t *testing.T) {
	var client = newTestClient(t)
	var ctx = context.Background()
	var locker = redislock.New(client)
	var key = testKey("exclusive")

	const workers = 8
	const rounds = 5

	var current atomic.Int32
	var max atomic.Int32
	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < rounds; j++ {
				mutex, err := locker.Lock(ctx, key, redislock.WithTimeout(30*time.Second))
				if err != nil {
					t.Error("加锁失败:", err)
					return
				}

				var now = current.Add(1)
				for {
					var old = max.Load()
					if now <= old || max.CompareAndSwap(old, now) {
						break
					}
				}

				time.Sleep(20 * time.Millisecond)
				current.Add(-1)

				if err = mutex.Unlock(ctx); err != nil {
					t.Error("释放锁失败:", err)
					return
				}
			}
		}()
	}
	wg.Wait()

	if got := max.Load(); got != 1 {
		t.Fatalf("临界区最大并发数应该是 1，实际: %d", got)
	}
}

// TestLocker_UnlockNotOthersLock 验证释放锁时只会删掉自己持有的那一份。
func TestLocker_UnlockNotOthersLock(t *testing.T) {
	var client = newTestClient(t)
	var ctx = context.Background()
	var locker = redislock.New(client)
	var key = testKey("not-others")

	first, err := locker.Lock(ctx, key, redislock.WithLease(time.Second))
	if err != nil {
		t.Fatal(err)
	}

	// 第一个持有者的租约到期，锁自动释放。
	time.Sleep(1200 * time.Millisecond)

	second, err := locker.Lock(ctx, key, redislock.WithLease(10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer second.Unlock(ctx)

	// 第一个持有者已经不再持有锁，释放时不能把第二个持有者的锁删掉。
	if err = first.Unlock(ctx); !errors.Is(err, redislock.ErrLockNotHeld) {
		t.Fatalf("期望 ErrLockNotHeld，实际: %v", err)
	}

	ttl, err := client.PTTL(ctx, lockKey(key)).Result()
	if err != nil {
		t.Fatal(err)
	}
	if ttl <= 0 {
		t.Fatalf("第二个持有者的锁被误删了: %v", ttl)
	}
}

// TestLocker_LeaseTTL 验证锁的到期时间就是这次加锁的租约时长。
func TestLocker_LeaseTTL(t *testing.T) {
	var client = newTestClient(t)
	var ctx = context.Background()
	var locker = redislock.New(client)

	var key = testKey("lease-ttl")
	mutex, err := locker.Lock(ctx, key, redislock.WithLease(5*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer mutex.Unlock(ctx)

	ttl, err := client.PTTL(ctx, lockKey(key)).Result()
	if err != nil {
		t.Fatal(err)
	}
	if ttl <= 0 || ttl > 5*time.Second {
		t.Fatalf("到期时间不对: %v", ttl)
	}

	// 不传选项时用的是默认租约。
	var defaultKey = testKey("lease-ttl-default")
	defaultMutex, err := locker.Lock(ctx, defaultKey)
	if err != nil {
		t.Fatal(err)
	}
	defer defaultMutex.Unlock(ctx)

	defaultTTL, err := client.PTTL(ctx, lockKey(defaultKey)).Result()
	if err != nil {
		t.Fatal(err)
	}
	if defaultTTL <= 5*time.Second || defaultTTL > 10*time.Second {
		t.Fatalf("默认到期时间不对: %v", defaultTTL)
	}
}

// TestLocker_OperateAfterUnlock 验证释放之后不能再续期。
func TestLocker_OperateAfterUnlock(t *testing.T) {
	var client = newTestClient(t)
	var ctx = context.Background()
	var locker = redislock.New(client)
	var key = testKey("after-unlock")

	mutex, err := locker.Lock(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if err = mutex.Unlock(ctx); err != nil {
		t.Fatal(err)
	}

	if err = mutex.Renew(ctx); !errors.Is(err, redislock.ErrLockNotHeld) {
		t.Fatalf("期望 ErrLockNotHeld，实际: %v", err)
	}
	if err = mutex.KeepAlive(ctx); !errors.Is(err, redislock.ErrLockNotHeld) {
		t.Fatalf("期望 ErrLockNotHeld，实际: %v", err)
	}
}

// TestLocker_UnlockOnPanic 验证业务 panic 时锁也会被释放。
func TestLocker_UnlockOnPanic(t *testing.T) {
	var client = newTestClient(t)
	var ctx = context.Background()
	var locker = redislock.New(client)
	var key = testKey("panic")

	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Error("应该发生 panic")
			}
		}()

		mutex, err := locker.Lock(ctx, key)
		if err != nil {
			t.Errorf("加锁失败: %v", err)
			return
		}
		defer func() {
			if err := mutex.Unlock(ctx); err != nil {
				t.Errorf("panic 场景下释放锁失败: %v", err)
			}
		}()

		panic("boom")
	}()

	// 锁已经还回去了：Redis 里的 key 不应该还存在。
	ttl, err := client.PTTL(ctx, lockKey(key)).Result()
	if err != nil {
		t.Fatal(err)
	}
	if ttl != -2 {
		t.Fatalf("panic 之后锁没有释放: %v", ttl)
	}
}

// TestLocker_LockRedisError 验证 Redis 出错时返回错误。
//
// 这里最容易出的是"没拿到锁、也没错误"：调用方拿到一把空锁，
// 后面解锁的时候直接空指针崩溃。Redis 故障时必须拿到明确的错误。
func TestLocker_LockRedisError(t *testing.T) {
	// 指向一个没人监听的端口，连接必然失败。
	var broken = redis.NewClient(&redis.Options{
		Addr:        "127.0.0.1:1",
		DialTimeout: 500 * time.Millisecond,
		MaxRetries:  -1,
	})
	defer broken.Close()

	var ctx = context.Background()
	var locker = redislock.New(broken)

	mutex, err := locker.Lock(ctx, testKey("redis-error"))
	if err == nil {
		t.Fatalf("Redis 出错时应该返回错误，实际锁: %v", mutex)
	}
	if mutex != nil {
		t.Fatalf("Redis 出错时不应该返回锁: %v", mutex)
	}

	mutex, err = locker.TryLock(ctx, testKey("redis-error"))
	if err == nil {
		t.Fatalf("Redis 出错时应该返回错误，实际锁: %v", mutex)
	}
	if mutex != nil {
		t.Fatalf("Redis 出错时不应该返回锁: %v", mutex)
	}
}
