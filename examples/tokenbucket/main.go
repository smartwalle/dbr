package main

import (
	"context"
	"log"

	"github.com/redis/go-redis/v9"
	"github.com/smartwalle/dbr/examples"
	"github.com/smartwalle/dbr/tokenbucket"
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

	var limiter = tokenbucket.New(examples.NewRedisV9Adapter(rClient), "tokenbucket-demo", 10, 1)

	for i := 0; i < 11; i++ {
		allowed, err := limiter.Allow(context.Background(), "tb")
		if err != nil {
			log.Fatalln(err)
		}
		log.Println(allowed)
	}
}
