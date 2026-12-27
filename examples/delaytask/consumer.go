package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/smartwalle/dbr/delaytask"
	"github.com/smartwalle/dbr/examples"
	"github.com/smartwalle/dotenv"
)

func main() {
	env, err := dotenv.Load()
	if err != nil {
		log.Fatalln(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGQUIT, syscall.SIGINT)
	defer stop()

	opt := &redis.Options{}
	opt.Addr = env.Get("ADDR")
	opt.Password = env.Get("PASSWORD")
	opt.DB = 12

	rClient := redis.NewClient(opt)
	if err := rClient.Ping(ctx).Err(); err != nil {
		log.Fatalln("redis ping error:", err)
	}

	scheduler := delaytask.New(
		examples.NewRedisV9Adapter(rClient),
		"delaytask-demo",
		delaytask.WithMaxInFlight(4),
		delaytask.WithPollInterval(200*time.Millisecond),
		delaytask.WithLease(time.Minute),
	)

	scheduler.OnError(func(ctx context.Context, err error) {
		log.Println("error:", err)
	})

	scheduler.OnPanic(func(ctx context.Context, value any) {
		log.Printf("panic: %v\n", value)
	})

	// MessageHandler 返回 error 表示处理失败，消息会按指数退避重新投递，
	// 超过最大重试次数后进入死信队列。MessageHandler 必须保证幂等。
	scheduler.OnMessage(func(ctx context.Context, m *delaytask.Message) error {
		log.Printf("consume: id=%s body=%s attempts=%d\n", m.Id(), m.Body(), m.Attempts())
		return nil
	})

	if err := scheduler.Start(ctx); err != nil {
		log.Fatalln("start error:", err)
	}
	log.Println("delaytask consumer started")

	<-ctx.Done()

	// 优雅停止：等待正在处理的消息完成，最多等待 30 秒
	stopCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := scheduler.Stop(stopCtx); err != nil {
		log.Println("stop error:", err)
		return
	}
	log.Println("delaytask consumer stopped")
}
