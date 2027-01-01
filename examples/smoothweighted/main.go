package main

import (
	"context"
	"errors"
	"fmt"
	"log"

	"github.com/redis/go-redis/v9"
	"github.com/smartwalle/dbr/examples"
	"github.com/smartwalle/dbr/smoothweighted"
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

	queue := smoothweighted.New(examples.NewRedisV9Adapter(rClient), "smoothweighted-demo")

	// 三个优先级的权重是 5:3:1，Dequeue 按 SWRR 选优先级。
	if err = queue.UpsertPriority(ctx, "high", 5); err != nil {
		log.Fatalln("upsert priority error:", err)
	}
	if err = queue.UpsertPriority(ctx, "mid", 3); err != nil {
		log.Fatalln("upsert priority error:", err)
	}
	if err = queue.UpsertPriority(ctx, "low", 1); err != nil {
		log.Fatalln("upsert priority error:", err)
	}
	priorities, err := queue.Priorities(ctx)
	if err != nil {
		log.Fatalln("priorities error:", err)
	}
	log.Printf("priorities: %v", priorities)

	for i := 0; i < 10; i++ {
		if err = queue.Enqueue(ctx, "high", fmt.Sprintf("high-%d", i)); err != nil {
			log.Fatalln("enqueue error:", err)
		}
		if err = queue.Enqueue(ctx, "mid", fmt.Sprintf("mid-%d", i)); err != nil {
			log.Fatalln("enqueue error:", err)
		}
		if err = queue.Enqueue(ctx, "low", fmt.Sprintf("low-%d", i)); err != nil {
			log.Fatalln("enqueue error:", err)
		}
	}

	// 删除还有未消费消息的优先级会被拒绝。
	if err = queue.DeletePriority(ctx, "low"); !errors.Is(err, smoothweighted.ErrPriorityNotEmpty) {
		log.Fatalln("expected ErrPriorityNotEmpty, got:", err)
	}
	log.Println("deleting a non-empty priority returns ErrPriorityNotEmpty")

	for i := 0; i < 31; i++ {
		message, err := queue.Dequeue(ctx)
		if err != nil {
			log.Fatalln("dequeue error:", err)
		}
		if message == nil {
			log.Println("queue is empty")
			break
		}
		log.Printf("dequeue: priority=%s body=%s", message.Priority, message.Body)
	}

	//// 消息消费完后可以删除该优先级。
	//if err = queue.DeletePriority(ctx, "low"); err != nil {
	//	log.Fatalln("delete priority error:", err)
	//}
	//log.Println("low priority deleted")
	//
	//// weight 为 0 表示暂停：不参与 SWRR，消息保留，改回正数即可恢复。
	//if err = queue.UpsertPriority(ctx, "mid", 0); err != nil {
	//	log.Fatalln("upsert priority error:", err)
	//}
	log.Println("mid priority paused")
}
