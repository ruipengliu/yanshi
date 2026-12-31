package storage

import (
	"context"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// ArchiveManifest 描述单个 Session 已封存到冷对象存储的前缀元数据。
type ArchiveManifest struct {
	SessionID          string
	ArchivedThroughSeq uint64
	BlobKey            string
	SHA256             string
	SizeBytes          int64
	SealedAt           time.Time
}

// ArchiveStore 管理 Session 的冷归档清单，并在单会话事务内原子提交快照、更新清单与裁剪热事件前缀。
// 裁剪始终保留 archived_through_seq 处的单条锚点事件，确保热路径 Load/Sync/Append 与零停机升级无感。
type ArchiveStore interface {
	GetManifest(ctx context.Context, sessionID string) (ArchiveManifest, bool, error)
	CommitArchiveAndPrune(ctx context.Context, manifest ArchiveManifest, sealedSnapshot *v1.SessionSnapshot) error
	DeleteSession(ctx context.Context, sessionID string) error
	HasSession(ctx context.Context, sessionID string) (bool, error)
}
