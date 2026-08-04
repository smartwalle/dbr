package main

import (
	"context"
	"fmt"
	"log"

	"github.com/redis/go-redis/v9"
	"github.com/smartwalle/dbr/timer"
	"github.com/smartwalle/dotenv"
)

func main() {
	var env, err = dotenv.Load()
	if err != nil {
		log.Fatalln(err)
	}

	var opt = &redis.Options{}
	opt.Addr = env.Get("ADDR")
	opt.Password = env.Get("PASSWORD")
	opt.DB = 1

	var rClient = redis.NewClient(opt)
	if err = rClient.Ping(context.Background()).Err(); err != nil {
		log.Fatalln("redis ping error:", err)
	}

	var task = timer.New(rClient, "timer-demo")

	for i := 0; i < 1000; i++ {
		if err = task.Schedule(context.Background(), fmt.Sprintf("%d", i)); err != nil {
			log.Println("schedule error:", err)
			return
		}
	}
	log.Println("schedule:", 1000)
}
