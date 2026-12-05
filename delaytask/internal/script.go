package internal

import (
	_ "embed"

	"github.com/redis/go-redis/v9"
)

//go:embed schedule.lua
var scheduleScriptSource string

// ScheduleScript 调度消息：写入消息内容并加入待触发集合。
var ScheduleScript = redis.NewScript(scheduleScriptSource)

//go:embed cancel.lua
var cancelScriptSource string

// CancelScript 取消消息：清理待触发、inflight、死信中的所有痕迹。
var CancelScript = redis.NewScript(cancelScriptSource)

//go:embed acquire.lua
var acquireScriptSource string

// AcquireScript 领取到期消息，并给每个消息发放租约。
var AcquireScript = redis.NewScript(acquireScriptSource)

//go:embed ack.lua
var ackScriptSource string

// AckScript 确认消息完成：彻底删除消息。
var AckScript = redis.NewScript(ackScriptSource)

//go:embed nack.lua
var nackScriptSource string

// NackScript 消息失败：按退避时间重新投递，或送入死信队列。
var NackScript = redis.NewScript(nackScriptSource)

//go:embed requeue.lua
var requeueScriptSource string

// RequeueScript 回收租约过期的消息，重新放回待触发集合。
var RequeueScript = redis.NewScript(requeueScriptSource)

//go:embed renew.lua
var renewScriptSource string

// RenewScript 延长仍在处理中的消息的租约。
var RenewScript = redis.NewScript(renewScriptSource)

//go:embed retry_dead.lua
var retryDeadScriptSource string

// RetryDeadScript 把死信消息重新放回待触发集合。
var RetryDeadScript = redis.NewScript(retryDeadScriptSource)

//go:embed purge_dead.lua
var purgeDeadScriptSource string

// PurgeDeadScript 清理指定时间之前的死信消息。
var PurgeDeadScript = redis.NewScript(purgeDeadScriptSource)

//go:embed purge.lua
var purgeScriptSource string

// PurgeScript 清空整个队列：索引集合与所有消息自己的 key。
var PurgeScript = redis.NewScript(purgeScriptSource)
