package main

import (
	"context"
	"fmt"
	"log"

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

	opt := &redis.Options{}
	opt.Addr = env.Get("ADDR")
	opt.Password = env.Get("PASSWORD")
	opt.DB = 12

	rClient := redis.NewClient(opt)
	if err = rClient.Ping(context.Background()).Err(); err != nil {
		log.Fatalln("redis ping error:", err)
	}

	broker := redisbroad.New(examples.NewRedisV9Adapter(rClient), "redisbroad-demo")

	for i := 0; i < 10000; i++ {
		count, err := broker.Publish(context.Background(), "notice", []byte(fmt.Sprintf("hello-%d", i)))
		if err != nil {
			log.Fatalln("publish error:", err)
		}
		log.Printf("published hello-%d, subscribers=%d", i, count)
		//time.Sleep(time.Second)
	}
}
