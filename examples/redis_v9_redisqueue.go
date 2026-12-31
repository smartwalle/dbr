package examples

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/smartwalle/dbr/redisqueue"
)

var _ redisqueue.Client = (*RedisV9Adapter)(nil)

// XReadGroup 用 XREADGROUP ... BLOCK 读取 stream 的一条新消息。
func (a *RedisV9Adapter) XReadGroup(ctx context.Context, stream, group, consumer string, block time.Duration) ([]redisqueue.Message, error) {
	streams, err := a.client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    group,
		Consumer: consumer,
		Streams:  []string{stream, ">"},
		Count:    1,
		Block:    block,
	}).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, nil
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, err
	}

	var messages = make([]redisqueue.Message, 0, len(streams))
	for _, s := range streams {
		for _, message := range s.Messages {
			var body []byte
			switch value := message.Values["body"].(type) {
			case string:
				body = []byte(value)
			case []byte:
				body = value
			}
			messages = append(messages, redisqueue.Message{Id: message.ID, Body: body})
		}
	}
	return messages, nil
}
