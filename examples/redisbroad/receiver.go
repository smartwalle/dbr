package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"

	"github.com/redis/go-redis/v9"
	"github.com/smartwalle/dbr/examples"
	"github.com/smartwalle/dbr/redisbroad"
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

	broker := redisbroad.New(examples.NewRedisV9Adapter(rClient), "redisbroad-demo")
	sub, err := broker.Subscribe(ctx, "notice")
	if err != nil {
		log.Fatalln("subscribe error:", err)
	}
	defer sub.Close()

	log.Println("redisbroad receiver started")
	for {
		message, err := sub.Receive(ctx)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			log.Println("receive error:", err)
			return
		}
		log.Printf("received: channel=%s payload=%s", message.Channel, message.Payload)
	}
	log.Println("redisbroad receiver stopped")
}
