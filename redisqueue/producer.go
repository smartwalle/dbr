package redisqueue

import (
	"context"
	"strings"

	"github.com/smartwalle/dbr/redisqueue/internal"
)

// Producer 是 redisqueue 的消息发布入口，不绑定队列，可以并发使用。
type Producer struct {
	client Client
}

// NewProducer 创建消息发布入口。
func NewProducer(client Client) *Producer {
	return &Producer{client: client}
}

// Publish 向 name 队列发送一条消息，返回 Redis Stream 的 message id。
//
// name 为空时返回 ErrInvalidQueue。
// 消息内容以 body 字段写进 Stream，消息不会过期。Redis 单个值上限是 512MB；
// 建议调用方限制 body 大小，避免大消息占用内存、阻塞 Redis。
func (p *Producer) Publish(ctx context.Context, name string, body []byte) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return "", ErrInvalidQueue
	}
	id, err := p.client.RunScript(ctx, internal.AddScript, []string{internal.StreamKey(name)}, string(body)).Text()
	if err != nil {
		return "", err
	}
	return id, nil
}
