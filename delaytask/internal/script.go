package internal

import _ "embed"

// ScheduleScript 调度消息：写入消息内容并加入待触发集合。
//
//go:embed schedule.lua
var ScheduleScript string

// CancelScript 取消消息：清理待触发、inflight、死信中的所有痕迹。
//
//go:embed cancel.lua
var CancelScript string

// AcquireScript 领取到期消息，并给每个消息发放租约。
//
//go:embed acquire.lua
var AcquireScript string

// AckScript 确认消息完成：彻底删除消息。
//
//go:embed ack.lua
var AckScript string

// NackScript 消息失败：按退避时间重新投递，或送入死信队列。
//
//go:embed nack.lua
var NackScript string

// RequeueScript 回收租约过期的消息，重新放回待触发集合。
//
//go:embed requeue.lua
var RequeueScript string

// RenewScript 延长仍在处理中的消息的租约。
//
//go:embed renew.lua
var RenewScript string

// RetryDeadScript 把死信消息重新放回待触发集合。
//
//go:embed retry_dead.lua
var RetryDeadScript string

// PurgeDeadScript 清理指定时间之前的死信消息。
//
//go:embed purge_dead.lua
var PurgeDeadScript string

// PurgeScript 清空整个队列：索引集合与所有消息自己的 key。
//
//go:embed purge.lua
var PurgeScript string

// StatsScript 一次返回队列的待触发、inflight、死信三个计数。
//
//go:embed stats.lua
var StatsScript string

// DeadMessagesScript 返回死信队列前 limit 条消息的 id、body、attempts。
//
//go:embed dead_list.lua
var DeadMessagesScript string
