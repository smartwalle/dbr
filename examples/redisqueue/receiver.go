package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/smartwalle/dbr/examples"
	"github.com/smartwalle/dbr/redisqueue"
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
	if err = rClient.Ping(ctx).Err(); err != nil {
		log.Fatalln("redis ping error:", err)
	}

	consumer := redisqueue.NewConsumer(examples.NewRedisV9Adapter(rClient), "redisqueue-demo",
		redisqueue.WithConsumer("receiver-1"),
		redisqueue.WithBlockTimeout(5*time.Second),
	)

	log.Println("redisqueue receiver started")
	for {
		message, err := consumer.Receive(ctx)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			log.Println("receive error:", err)
			return
		}
		log.Printf("received: id=%s body=%s attempts=%d", message.Id, message.Body, message.Attempts)
		if err = message.Ack(ctx); err != nil {
			log.Println("ack error:", err)
		}
	}
	log.Println("redisqueue receiver stopped")
}
