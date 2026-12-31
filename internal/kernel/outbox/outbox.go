// Package outbox 保存与 Event 或删除记录同事务提交的信封。
// 核心类型直接别名至公开 spi/storage 契约，零转换开销。
package outbox

import "github.com/ruipengliu/yanshi/spi/storage"

type (
	Kind     = storage.OutboxKind
	Envelope = storage.OutboxEnvelope
	Store    = storage.OutboxStore
)

const (
	ExecutionCompleted         = storage.OutboxExecutionCompleted
	ExecutionFailed            = storage.OutboxExecutionFailed
	ApprovalRequested          = storage.OutboxApprovalRequested
	SessionClosed              = storage.OutboxSessionClosed
	SessionDeleted             = storage.OutboxSessionDeleted
	InteractionPending         = storage.OutboxInteractionPending
	EffectUnknown              = storage.OutboxEffectUnknown
	EffectReconciled           = storage.OutboxEffectReconciled
	EffectReconciledAfterClose = storage.OutboxEffectReconciledAfterClose
	OutputDelivered            = storage.OutboxOutputDelivered
	OutputBlocked              = storage.OutboxOutputBlocked
)

// ID 不消耗执行路径的 ID 生成器，故新增出站存储不改变模拟种子的轨迹。
// 删除使用独立命名空间，不冒充 seq=0 的 Event。
func ID(sessionID string, seq uint64, kind Kind) string {
	return storage.OutboxID(sessionID, seq, kind)
}

func Deleted(businessLine, sessionID, reason, requestID string) Envelope {
	return Envelope{
		EnvelopeID:        ID(sessionID, 0, SessionDeleted),
		BusinessLine:      businessLine,
		SessionID:         sessionID,
		Kind:              SessionDeleted,
		Reason:            reason,
		DeletionRequestID: requestID,
	}
}

func Validate(e Envelope) error { return storage.ValidateOutboxEnvelope(e) }
