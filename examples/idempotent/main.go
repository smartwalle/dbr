package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/smartwalle/dbr/examples"
	"github.com/smartwalle/dbr/idempotent"
	"github.com/smartwalle/dotenv"
)

func main() {
	env, err := dotenv.Load()
	if err != nil {
		log.Fatalln(err)
	}

	ctx := context.Background()

	opt := &redis.Options{}
	opt.Addr = env.Get("ADDR")
	opt.Password = env.Get("PASSWORD")
	opt.DB = 12

	rClient := redis.NewClient(opt)
	if err = rClient.Ping(ctx).Err(); err != nil {
		log.Fatalln("redis ping error:", err)
	}

	guard := idempotent.New(examples.NewRedisV9Adapter(rClient), "idempotent-demo")

	basicUsage(ctx, guard)
	tryBeginUsage(ctx, guard)
	waitUsage(ctx, guard)
	abortUsage(ctx, guard)
	timeoutUsage(ctx, guard)
	leaseExpireUsage(ctx, guard)
}

func newKey(name string) string {
	return fmt.Sprintf("%s-%d", name, time.Now().UnixNano())
}

// basicUsage 演示首次占位、保存结果，以及成功之后重复调用拿到上次结果。
func basicUsage(ctx context.Context, guard *idempotent.Guard) {
	key := newKey("basic")

	claim, err := guard.Begin(ctx, key,
		idempotent.WithLease(10*time.Second),
		idempotent.WithRetention(time.Minute),
	)
	if err != nil {
		log.Fatalln("begin error:", err)
	}
	if claim.Status() != idempotent.ClaimStatusAcquired {
		log.Fatalln("expected acquired, got", claim.Status())
	}
	log.Println("首次 Begin 占位成功，开始执行业务")

	if err = claim.Complete(ctx, []byte("order-123")); err != nil {
		log.Fatalln("complete error:", err)
	}

	claim, err = guard.TryBegin(ctx, key)
	if err != nil {
		log.Fatalln("try begin error:", err)
	}
	if claim.Status() == idempotent.ClaimStatusCompleted {
		log.Printf("重复调用拿到上次结果: %s", claim.Value())
	}
}

// tryBeginUsage 演示 TryBegin 遇到正在执行的 key 直接返回 ClaimStatusInProgress。
func tryBeginUsage(ctx context.Context, guard *idempotent.Guard) {
	key := newKey("try-begin")

	first, err := guard.TryBegin(ctx, key)
	if err != nil {
		log.Fatalln("try begin error:", err)
	}
	second, err := guard.TryBegin(ctx, key)
	if err != nil {
		log.Fatalln("try begin error:", err)
	}
	if second.Status() == idempotent.ClaimStatusInProgress {
		log.Println("TryBegin 看到正在执行，立即返回 ClaimStatusInProgress")
	}
	if err = first.Complete(ctx, nil); err != nil {
		log.Fatalln("complete error:", err)
	}
}

// waitUsage 演示 Begin 等待其它调用 Complete 后直接拿到结果。
func waitUsage(ctx context.Context, guard *idempotent.Guard) {
	key := newKey("wait")

	owner, err := guard.TryBegin(ctx, key, idempotent.WithLease(10*time.Second), idempotent.WithRetention(time.Minute))
	if err != nil {
		log.Fatalln("try begin error:", err)
	}
	go func() {
		time.Sleep(200 * time.Millisecond)
		_ = owner.Complete(ctx, []byte("waited-value"))
	}()

	start := time.Now()
	claim, err := guard.Begin(ctx, key,
		idempotent.WithTimeout(2*time.Second),
		idempotent.WithRetryDelay(20*time.Millisecond),
	)
	if err != nil {
		log.Fatalln("begin error:", err)
	}
	log.Printf("Begin 等待 %v 后拿到状态 %d，value=%s", time.Since(start).Round(time.Millisecond), claim.Status(), claim.Value())
}

// abortUsage 演示业务失败时 Abort 释放占位，下一次调用可以重新占位。
func abortUsage(ctx context.Context, guard *idempotent.Guard) {
	key := newKey("abort")

	claim, err := guard.TryBegin(ctx, key)
	if err != nil {
		log.Fatalln("try begin error:", err)
	}
	if err = claim.Abort(ctx); err != nil {
		log.Fatalln("abort error:", err)
	}
	log.Println("Abort 释放占位")

	claim, err = guard.TryBegin(ctx, key)
	if err == nil && claim.Status() == idempotent.ClaimStatusAcquired {
		log.Println("Abort 之后重新占位成功")
		_ = claim.Complete(ctx, nil)
	}
}

// timeoutUsage 演示 Begin 等不到结果时返回 ErrWaitTimeout。
func timeoutUsage(ctx context.Context, guard *idempotent.Guard) {
	key := newKey("timeout")

	owner, err := guard.TryBegin(ctx, key)
	if err != nil {
		log.Fatalln("try begin error:", err)
	}

	_, err = guard.Begin(ctx, key,
		idempotent.WithTimeout(200*time.Millisecond),
		idempotent.WithRetryDelay(20*time.Millisecond),
	)
	if errors.Is(err, idempotent.ErrWaitTimeout) {
		log.Println("Begin 等待超时，返回 ErrWaitTimeout")
	}
	_ = owner.Abort(ctx)
}

// leaseExpireUsage 演示租约过期后别人可以重新占位，旧 Claim 不能再 Complete。
func leaseExpireUsage(ctx context.Context, guard *idempotent.Guard) {
	key := newKey("lease-expire")

	old, err := guard.TryBegin(ctx, key, idempotent.WithLease(time.Second))
	if err != nil {
		log.Fatalln("try begin error:", err)
	}

	time.Sleep(1100 * time.Millisecond)

	fresh, err := guard.TryBegin(ctx, key)
	if err != nil {
		log.Fatalln("try begin error:", err)
	}
	if fresh.Status() == idempotent.ClaimStatusAcquired {
		log.Println("租约过期后重新占位成功")
	}
	if err = old.Complete(ctx, []byte("old")); errors.Is(err, idempotent.ErrClaimLost) {
		log.Println("旧 Claim Complete 返回 ErrClaimLost")
	}
	_ = fresh.Complete(ctx, []byte("fresh"))
}
