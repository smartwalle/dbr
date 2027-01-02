// Package smoothweighted 提供基于 Redis 的多优先级加权队列。
//
// 队列由多个优先级（priority）组成，每个优先级配置一个非负整数权重。Dequeue 按
// 平滑加权轮询（SWRR，Smooth Weighted Round-Robin）在非空优先级之间分配出队机会：
// 长期看各优先级的出队比例等于权重比，且分布平滑；它不是严格优先级队列，低权重的
// 优先级也会被取到。同一优先级内的消息按先进先出顺序取出。
//
// 队列数据保存在 Redis，可以被多个 goroutine 或多个进程同时使用。本队列是普通
// 队列：Dequeue 取到即删，不提供 Ack、重投或重试。
//
// 典型用法：
//
//	q := smoothweighted.New(client, "jobs")
//	if err := q.UpsertPriority(ctx, "high", 3); err != nil {
//		return err
//	}
//	if err := q.Enqueue(ctx, "high", "payload"); err != nil {
//		return err
//	}
//	msg, err := q.Dequeue(ctx)
package smoothweighted

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/smartwalle/dbr"
	"github.com/smartwalle/dbr/smoothweighted/internal"
)

var (
	// ErrInvalidQueue 表示队列名为空。
	ErrInvalidQueue = errors.New("smoothweighted: invalid queue")

	// ErrInvalidPriority 表示优先级名为空。
	ErrInvalidPriority = errors.New("smoothweighted: invalid priority")

	// ErrInvalidWeight 表示权重为负数。
	ErrInvalidWeight = errors.New("smoothweighted: invalid weight")

	// ErrUnknownPriority 表示优先级没有配置。
	ErrUnknownPriority = errors.New("smoothweighted: unknown priority")

	// ErrPriorityNotEmpty 表示要删除的优先级还有未消费的消息。
	ErrPriorityNotEmpty = errors.New("smoothweighted: priority not empty")
)

// Queue 是一个多优先级加权队列。
//
// 使用前先用 UpsertPriority 配置优先级，再用 Enqueue 入队、Dequeue 出队。
// Queue 不持有队列状态，可以在多个 goroutine 间并发使用。
type Queue struct {
	client dbr.Client

	name        string
	weightsKey  string
	stateKey    string
	queuePrefix string
}

// New 创建一个多优先级加权队列。
//
// 创建后先用 UpsertPriority 配置优先级。name 为空时所有操作返回 ErrInvalidQueue。
func New(client dbr.Client, name string) *Queue {
	name = strings.TrimSpace(name)
	return &Queue{
		client:      client,
		name:        name,
		weightsKey:  internal.WeightsKey(name),
		stateKey:    internal.StateKey(name),
		queuePrefix: internal.QueuePrefix(name),
	}
}

// UpsertPriority 新增一个优先级，或修改已有优先级的权重；成功后所有实例立即生效。
//
// priority 首尾空白会被去掉。weight 必须大于等于 0：大于 0 参与 Dequeue 调度；
// 0 表示暂停该优先级，不参与调度但已入队的消息保留，再传入正权重即可恢复。
// 修改已有权重不会重置它的调度进度，下一次 Dequeue 按新权重继续；新优先级从头开始调度。
//
// priority 为空返回 ErrInvalidPriority，weight 为负数返回 ErrInvalidWeight。
func (q *Queue) UpsertPriority(ctx context.Context, priority string, weight int) error {
	if q.name == "" {
		return ErrInvalidQueue
	}
	priority = strings.TrimSpace(priority)
	if priority == "" {
		return ErrInvalidPriority
	}
	if weight < 0 {
		return ErrInvalidWeight
	}

	result, err := q.client.RunScript(ctx, internal.UpsertPriorityScript,
		[]string{q.weightsKey}, priority, weight).Int()
	if err != nil {
		return err
	}
	if result != 1 {
		return fmt.Errorf("smoothweighted: unexpected upsert result %d", result)
	}
	return nil
}

// DeletePriority 删除一个优先级，priority 首尾空白会被去掉。
//
// 只有该优先级没有未消费的消息时才能删除：还有消息时返回 ErrPriorityNotEmpty，
// 不做任何修改。成功后它的权重配置和调度状态一并删除，其他优先级不受影响。
// 优先级不存在时返回 nil。
func (q *Queue) DeletePriority(ctx context.Context, priority string) error {
	if q.name == "" {
		return ErrInvalidQueue
	}
	priority = strings.TrimSpace(priority)
	if priority == "" {
		return ErrInvalidPriority
	}

	result, err := q.client.RunScript(ctx, internal.DeletePriorityScript,
		[]string{q.weightsKey, q.stateKey, internal.QueueKey(q.name, priority)}, priority).Int()
	if err != nil {
		return err
	}
	switch result {
	case 1, 0:
		return nil
	case -1:
		return ErrPriorityNotEmpty
	default:
		return fmt.Errorf("smoothweighted: unexpected delete result %d", result)
	}
}

// Priorities 返回当前所有优先级及权重的快照，包括 weight 为 0 的暂停优先级。
// 尚未配置时返回空 map。
func (q *Queue) Priorities(ctx context.Context) (map[string]int, error) {
	if q.name == "" {
		return nil, ErrInvalidQueue
	}

	values, err := q.client.RunScript(ctx, internal.PrioritiesScript, []string{q.weightsKey}).Slice()
	if err != nil {
		return nil, err
	}
	if len(values)%2 != 0 {
		return nil, fmt.Errorf("smoothweighted: invalid priorities result length %d", len(values))
	}

	priorities := make(map[string]int, len(values)/2)
	for i := 0; i < len(values); i += 2 {
		weight, ok := scriptInt64(values[i+1])
		if !ok || weight < 0 {
			return nil, fmt.Errorf("smoothweighted: invalid weight value %v", values[i+1])
		}
		priorities[scriptString(values[i])] = int(weight)
	}
	return priorities, nil
}

// Enqueue 把一条消息追加到指定优先级队列的末尾，同一优先级内按先进先出顺序出队。
//
// priority 首尾空白会被去掉。priority 没有配置时返回 ErrUnknownPriority，priority 为空返回 ErrInvalidPriority。
// body 原样保存。
func (q *Queue) Enqueue(ctx context.Context, priority string, body string) error {
	if q.name == "" {
		return ErrInvalidQueue
	}
	priority = strings.TrimSpace(priority)
	if priority == "" {
		return ErrInvalidPriority
	}

	result, err := q.client.RunScript(ctx, internal.EnqueueScript,
		[]string{q.weightsKey, internal.QueueKey(q.name, priority)}, priority, body).Int()
	if err != nil {
		return err
	}
	switch result {
	case 1:
		return nil
	case 0:
		return ErrUnknownPriority
	default:
		return fmt.Errorf("smoothweighted: unexpected enqueue result %d", result)
	}
}

// Dequeue 按 SWRR 选出一个非空优先级，并取出该优先级队首的一条消息，不阻塞。
//
// 队列全空时返回 (nil, nil)。返回的 Message 含优先级名和消息内容。
// 这是普通队列：取到即从队列删除，没有 Ack 和重投；多个 goroutine 可以并发调用。
func (q *Queue) Dequeue(ctx context.Context) (*Message, error) {
	if q.name == "" {
		return nil, ErrInvalidQueue
	}

	values, err := q.client.RunScript(ctx, internal.DequeueScript,
		[]string{q.weightsKey, q.stateKey}, q.queuePrefix).Slice()
	if err != nil {
		return nil, err
	}
	if len(values) == 0 {
		return nil, nil
	}
	if len(values) != 2 {
		return nil, fmt.Errorf("smoothweighted: invalid dequeue result length %d", len(values))
	}

	return &Message{
		Priority: scriptString(values[0]),
		Body:     scriptString(values[1]),
	}, nil
}

func scriptString(value any) string {
	switch raw := value.(type) {
	case string:
		return raw
	case []byte:
		return string(raw)
	case nil:
		return ""
	default:
		return fmt.Sprint(raw)
	}
}

func scriptInt64(value any) (int64, bool) {
	switch raw := value.(type) {
	case int64:
		return raw, true
	case int:
		return int64(raw), true
	case string:
		n, err := strconv.ParseInt(raw, 10, 64)
		return n, err == nil
	default:
		return 0, false
	}
}
