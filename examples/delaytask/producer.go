package main

import (
	"context"
	"fmt"
	"log"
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

	opt := &redis.Options{}
	opt.Addr = env.Get("ADDR")
	opt.Password = env.Get("PASSWORD")
	opt.DB = 12

	rClient := redis.NewClient(opt)
	if err := rClient.Ping(context.Background()).Err(); err != nil {
		log.Fatalln("redis ping error:", err)
	}

	scheduler := delaytask.New(examples.NewRedisV9Adapter(rClient), "delaytask-demo")

	for i := 0; i < 100; i++ {
		err := scheduler.Schedule(
			context.Background(),
			fmt.Sprintf("%d", i),
			fmt.Sprintf("hello-%d", i),
			time.Duration(i)*time.Second,
		)
		if err != nil {
			log.Println("schedule error:", err)
			return
		}
	}
	log.Println("schedule: 100")
}
