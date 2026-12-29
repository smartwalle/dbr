package main

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/smartwalle/dbr/examples"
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
	renewUsage(ctx, rClient)
	keepAliveUsage(ctx, rClient)
}

// basicUsage 演示最基本的加锁 -> 执行业务 -> 解锁流程，以及重复解锁、非法锁名的错误。
func basicUsage(ctx context.Context, rClient redis.UniversalClient) {
	var locker = redislock.New(examples.NewRedisV9Adapter(rClient))

	mutex, err := locker.Lock(ctx, "demo",
		redislock.WithLease(10*time.Second),
		redislock.WithTimeout(3*time.Second),
		redislock.WithRetryDelay(200*time.Millisecond),
	)
	if err != nil {
		log.Fatalln("lock error:", err)
	}
	log.Println("已获取锁，开始执行业务")

	time.Sleep(500 * time.Millisecond)

	if err = mutex.Unlock(ctx); err != nil {
		log.Fatalln("unlock error:", err)
	}
	log.Println("业务执行完成，已释放锁")

	// 锁已经释放，再次解锁会返回 ErrLockNotHeld。
	if err = mutex.Unlock(ctx); errors.Is(err, redislock.ErrLockNotHeld) {
		log.Println("重复解锁返回 ErrLockNotHeld，符合预期")
	}

	// 锁名为空时返回 ErrInvalidKey。
	if _, err = locker.Lock(ctx, " "); errors.Is(err, redislock.ErrInvalidKey) {
		log.Println("空锁名返回 ErrInvalidKey，符合预期")
	}
}

// contendUsage 演示两个实例抢同一个 key：第二个实例抢不到锁，等待超时后返回 ErrLockFailed。
func contendUsage(ctx context.Context, rClient redis.UniversalClient) {
	const key = "contend"

	var locker = redislock.New(examples.NewRedisV9Adapter(rClient))

	first, err := locker.Lock(ctx, key, redislock.WithLease(10*time.Second))
	if err != nil {
		log.Fatalln("lock error:", err)
	}
	defer func() {
		if err := first.Unlock(ctx); err != nil {
			log.Println("unlock error:", err)
		}
	}()

	start := time.Now()
	_, err = locker.Lock(ctx, key,
		redislock.WithTimeout(1*time.Second),
		redislock.WithRetryDelay(200*time.Millisecond),
	)
	if errors.Is(err, redislock.ErrLockFailed) {
		log.Printf("第二个实例等待 %v 仍未抢到锁，返回 ErrLockFailed，符合预期",
			time.Since(start).Round(time.Millisecond))
		return
	}
	if err != nil {
		log.Fatalln("lock error:", err)
	}
}

// renewUsage 演示手动续期：业务没跑完时把锁的到期时间往后延。
func renewUsage(ctx context.Context, rClient redis.UniversalClient) {
	const key = "renew"

	var locker = redislock.New(examples.NewRedisV9Adapter(rClient))

	mutex, err := locker.Lock(ctx, key)
	if err != nil {
		log.Fatalln("lock error:", err)
	}
	// 已经释放过再解锁返回 ErrLockNotHeld 是正常的，不用当成错误。
	defer func() {
		if err := mutex.Unlock(ctx); err != nil && !errors.Is(err, redislock.ErrLockNotHeld) {
			log.Println("unlock error:", err)
		}
	}()

	time.Sleep(time.Second)

	// 续期之后锁还能再持有一个租约时长。
	if err = mutex.Renew(ctx); err != nil {
		log.Fatalln("renew error:", err)
	}
	log.Println("已续期")

	if err = mutex.Unlock(ctx); err != nil {
		log.Fatalln("unlock error:", err)
	}
	log.Println("已释放锁")
}

// keepAliveUsage 演示后台续约：租约必须不小于 5 秒，KeepAlive 需要显式调用。
func keepAliveUsage(ctx context.Context, rClient redis.UniversalClient) {
	const key = "keepalive"

	var locker = redislock.New(examples.NewRedisV9Adapter(rClient))

	// 租约小于 5 秒时不能开启后台续约，会返回 ErrLockLeaseTooShort。
	short, err := locker.Lock(ctx, key+":short", redislock.WithLease(time.Second))
	if err != nil {
		log.Fatalln("lock error:", err)
	}
	if _, err = short.KeepAlive(ctx); errors.Is(err, redislock.ErrLockLeaseTooShort) {
		log.Println("租约小于 5 秒，返回 ErrLockLeaseTooShort，符合预期")
	}
	// 它的租约只有 1 秒，等它自己过期就行。

	mutex, err := locker.Lock(ctx, key, redislock.WithLease(10*time.Second))
	if err != nil {
		log.Fatalln("lock error:", err)
	}

	// 启动后台续约，锁会在到期前被自动延长。
	// 返回的 done 在后台续租停止时关闭；没有主动停止而被关闭，说明续租失败，要立即停止临界区。
	done, err := mutex.KeepAlive(ctx)
	if err != nil {
		log.Fatalln("keep alive error:", err)
	}
	log.Println("已开启后台续约")

	go func() {
		<-done
		log.Println("后台续租已停止")
	}()

	// 业务执行时间超过租约时长，因为有后台续约，锁依然有效。
	time.Sleep(5 * time.Second)

	if err = mutex.Unlock(ctx); err != nil {
		log.Fatalln("unlock error:", err)
	}
	log.Println("已释放锁")
}
