package outbox

import (
	"context"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// PartitionKey 将单库恢复轮次与同句柄的多库恢复轮次隔离。
type PartitionKey struct {
	Handle string
	Single bool
}

type Phase string

const (
	Scan    Phase = "scan"
	Confirm Phase = "confirm"
	Follow  Phase = "follow"
)

// Checkpoint 按分区持久化。空 Phase 表示下一步应取新的安全起点。
type Checkpoint struct {
	Revision uint64
	Round    uint64
	Phase    Phase
	Head     string
	Cursor   string

	Owner         string
	OwnerCursor   string
	SessionCursor string
	Pending       []string
	NextSession   string
	KnownCursor   string
	SnapshotSeq   uint64
}

type SessionCheckpoint struct {
	ThroughSeq       uint64
	SingleSeenRound  uint64
	SingleSeenHandle string
	Gone             bool
}

// Accounts 依应用的账号目录按不可变键顺序列举，包括仍需恢复的注销账号。
// NextAccount 返回严格大于 after 的下一个账号。空字符串表示扫描完成。
type Accounts interface {
	NextAccount(ctx context.Context, after string) (string, error)
}

// CheckpointStore 的实例只服务一个业务线、过滤集与订阅者。已知 Session 和信封去重键跨分区共享。
// KnownSession 按不可变 ID 顺序返回严格大于 after 的下一个已知 Session，空字符串表示完成。
// Update 在一个可串行化事务中检查修订号，执行回调并提交。失败后 SDK 重新 Load，因此允许返回提交结果不明的错误。
// 回调只能产生同一事务内的业务写入。Load、Session 缺失时返回零值，且不得暴露可修改的存储引用。
type CheckpointStore interface {
	Partitions(context.Context) ([]PartitionKey, error)
	Load(context.Context, PartitionKey) (Checkpoint, error)
	Session(context.Context, string) (SessionCheckpoint, error)
	KnownSession(ctx context.Context, after string) (string, error)
	Update(ctx context.Context, key PartitionKey, revision uint64, apply func(Tx) error) error
}

type Tx interface {
	Save(Checkpoint) error
	Session(sessionID string) (SessionCheckpoint, error)
	SaveSession(sessionID string, state SessionCheckpoint) error
	// ClaimEnvelope 首次见到稳定 ID 返回 true。唯一性与 ApplyEnvelope、Save 同事务提交。
	ClaimEnvelope(envelopeID string) (bool, error)
	ApplyEnvelope(*v2.OutboxEnvelope) error
	ApplyFacts(sessionID string, facts []*v1.Event) error
	// ConfirmDeletion 只在逐 ID 确认 404 时调用。删除信封经 ApplyEnvelope 处理，可提供删除原因。
	ConfirmDeletion(sessionID string) error
}
