package main

import (
	"context"
	"errors"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/smartwalle/dbr/examples"
	"github.com/smartwalle/dbr/semaphore"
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

	// 所有实例共用同一个许可集合，这里限制同时最多 3 个任务在执行。
	sem := semaphore.New(examples.NewRedisV9Adapter(rClient), "semaphore-demo",
		semaphore.WithLimit(3),
		semaphore.WithLease(30*time.Second),
	)

	var running atomic.Int64
	var peak atomic.Int64

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()

			// 最多等 3 秒，队列满就放弃这次任务。
			permit, err := sem.Acquire(ctx, 3*time.Second)
			if err != nil {
				if errors.Is(err, semaphore.ErrAcquireTimeout) {
					log.Printf("task %d: 排队超时，跳过", id)
					return
				}
				log.Printf("task %d: acquire error: %v", id, err)
				return
			}

			current := running.Add(1)
			for {
				old := peak.Load()
				if current <= old || peak.CompareAndSwap(old, current) {
					break
				}
			}

			// 许可用完一定要还回去，defer 保证中途退出也能归还。
			defer func() {
				if err := permit.Release(ctx); err != nil && !errors.Is(err, semaphore.ErrPermitNotHeld) {
					log.Printf("task %d: release error: %v", id, err)
				}
			}()

			log.Printf("task %d: 开始执行（当前并发 %d）", id, current)

			// 任务执行时间可能超过租约，这里演示一下续租。
			time.Sleep(2 * time.Second)
			if err = permit.Renew(ctx); err != nil {
				log.Printf("task %d: renew error: %v", id, err)
			}

			running.Add(-1)
			log.Printf("task %d: 执行完成", id)
		}(i)
	}
	wg.Wait()

	count, err := sem.Count(ctx)
	if err != nil {
		log.Fatalln("count error:", err)
	}
	log.Printf("全部结束，峰值并发 %d，当前占用 %d", peak.Load(), count)
}
