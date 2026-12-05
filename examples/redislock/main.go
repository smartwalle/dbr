package main

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/smartwalle/dbr/redislock"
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

	basicUsage(ctx, rClient)
	contendUsage(ctx, rClient)
	keepAliveUsage(ctx, rClient)
}

// basicUsage 演示最基本的加锁 -> 执行业务 -> 解锁流程，以及重复加锁、重复解锁的错误。
func basicUsage(ctx context.Context, rClient redis.UniversalClient) {
	lock := redislock.New(rClient, "dbr:redislock:demo",
		redislock.WithDuration(10*time.Second),
		redislock.WithTimeout(3*time.Second),
		redislock.WithRetryDelay(200*time.Millisecond),
	)

	if err := lock.Lock(ctx); err != nil {
		log.Fatalln("lock error:", err)
	}
	log.Println("已获取锁，开始执行业务")

	time.Sleep(500 * time.Millisecond)

	if err := lock.Unlock(ctx); err != nil {
		log.Fatalln("unlock error:", err)
	}
	log.Println("业务执行完成，已释放锁")

	// 同一个 Lock 实例重复加锁，会返回 ErrLockAlreadyHeld。
	if err := lock.TryLock(ctx); err != nil {
		log.Fatalln("try lock error:", err)
	}
	if err := lock.TryLock(ctx); errors.Is(err, redislock.ErrLockAlreadyHeld) {
		log.Println("重复加锁返回 ErrLockAlreadyHeld，符合预期")
	}

	if err := lock.Unlock(ctx); err != nil {
		log.Fatalln("unlock error:", err)
	}

	// 锁已经释放，再次解锁会返回 ErrLockNotHeld。
	if err := lock.Unlock(ctx); errors.Is(err, redislock.ErrLockNotHeld) {
		log.Println("重复解锁返回 ErrLockNotHeld，符合预期")
	}
}

// contendUsage 演示两个实例抢同一个 key：第二个实例抢不到锁，等待超时后返回 ErrLockFailed。
func contendUsage(ctx context.Context, rClient redis.UniversalClient) {
	const key = "dbr:redislock:contend"

	first := redislock.New(rClient, key, redislock.WithDuration(10*time.Second))
	if err := first.Lock(ctx); err != nil {
		log.Fatalln("lock error:", err)
	}
	defer func() {
		if err := first.Unlock(ctx); err != nil {
			log.Println("unlock error:", err)
		}
	}()

	second := redislock.New(rClient, key,
		redislock.WithDuration(10*time.Second),
		redislock.WithTimeout(1*time.Second),
		redislock.WithRetryDelay(200*time.Millisecond),
	)

	start := time.Now()
	err := second.Lock(ctx)
	if errors.Is(err, redislock.ErrLockFailed) {
		log.Printf("第二个实例等待 %v 仍未抢到锁，返回 ErrLockFailed，符合预期",
			time.Since(start).Round(time.Millisecond))
		return
	}
	if err != nil {
		log.Fatalln("lock error:", err)
	}
}

// keepAliveUsage 演示自动续约：Duration 必须不小于 2 秒，KeepAlive 需要显式调用。
func keepAliveUsage(ctx context.Context, rClient redis.UniversalClient) {
	const key = "dbr:redislock:keepalive"

	// Duration 小于 2 秒时不能开启自动续约，会返回 ErrLockDurationTooShort。
	short := redislock.New(rClient, key, redislock.WithDuration(time.Second))
	if err := short.KeepAlive(ctx); errors.Is(err, redislock.ErrLockDurationTooShort) {
		log.Println("Duration 小于 2 秒，返回 ErrLockDurationTooShort，符合预期")
	}

	lock := redislock.New(rClient, key, redislock.WithDuration(3*time.Second))
	if err := lock.Lock(ctx); err != nil {
		log.Fatalln("lock error:", err)
	}

	// 启动后台续约，锁会在到期前被自动延长。
	if err := lock.KeepAlive(ctx); err != nil {
		log.Fatalln("keep alive error:", err)
	}
	log.Println("已开启自动续约")

	// 业务执行时间超过 Duration，因为有自动续约，锁依然有效。
	time.Sleep(5 * time.Second)

	if err := lock.Unlock(ctx); err != nil {
		log.Fatalln("unlock error:", err)
	}
	log.Println("已释放锁")
}
