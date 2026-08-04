package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/smartwalle/dbr/timer"
	"github.com/smartwalle/dotenv"
)

func main() {
	var env, err = dotenv.Load()
	if err != nil {
		log.Fatalln(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGQUIT, syscall.SIGINT)
	defer stop()

	var opt = &redis.Options{}
	opt.Addr = env.Get("ADDR")
	opt.Password = env.Get("PASSWORD")
	opt.DB = 1

	rClient := redis.NewClient(opt)
	if err = rClient.Ping(ctx).Err(); err != nil {
		log.Fatalln("redis ping error:", err)
	}

	task := timer.New(
		rClient,
		"timer-demo",
		timer.WithMaxInFlight(1),
		timer.WithPollInterval(200*time.Millisecond),
	)

	task.OnError(func(ctx context.Context, err error) {
		log.Println("error:", err)
	})

	task.OnPanic(func(ctx context.Context, value any) {
		log.Printf("panic: %v\n", value)
	})

	task.OnMessage(func(ctx context.Context, message *timer.Message) {
		log.Printf("consume: id=%s body=%s\n", message.Id(), message.Body())
	})

	log.Println("timer consumer started")
	if err = task.Start(ctx); err != nil {
		log.Println("start error:", err)
	}
}
