package examples

import (
	"context"

	"github.com/redis/go-redis/v9"
	"github.com/smartwalle/dbr/redisbroad"
)

var _ redisbroad.Client = (*RedisV9Adapter)(nil)

// Publish 向 channel 发布一条消息。
func (a *RedisV9Adapter) Publish(ctx context.Context, channel string, message []byte) (int64, error) {
	return a.client.Publish(ctx, channel, message).Result()
}

// Subscribe 订阅 channel，并等到 Redis 确认订阅成功后才返回。
func (a *RedisV9Adapter) Subscribe(ctx context.Context, channel string) (redisbroad.Subscription, error) {
	var pubsub = a.client.Subscribe(ctx, channel)
	if _, err := pubsub.Receive(ctx); err != nil {
		_ = pubsub.Close()
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, err
	}
	return &redisV9BroadSubscription{pubsub: pubsub}, nil
}

type redisV9BroadSubscription struct {
	pubsub *redis.PubSub
}

func (s *redisV9BroadSubscription) Receive(ctx context.Context) (*redisbroad.Message, error) {
	var message, err = s.pubsub.ReceiveMessage(ctx)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, err
	}
	return &redisbroad.Message{Channel: message.Channel, Payload: []byte(message.Payload)}, nil
}

func (s *redisV9BroadSubscription) Close() error {
	return s.pubsub.Close()
}
