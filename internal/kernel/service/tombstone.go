package service

import (
	"context"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
)

// TombstoneLifecycle 是“物理删除墓碑、用户擦除屏障与清理入队”域的深模块句柄。
// 构造期 Fail-Closed 校验墓碑存储与核心日志依赖。
type TombstoneLifecycle struct {
	svc *Service
}

// NewTombstoneLifecycle 校验生命周期擦除域必需依赖后返回 TombstoneLifecycle。
func NewTombstoneLifecycle(svc *Service) (*TombstoneLifecycle, error) {
	if err := svc.ValidateCoreDependencies(); err != nil {
		return nil, err
	}
	if svc.Deletions == nil {
		return nil, ErrExecutionConfiguration
	}
	return &TombstoneLifecycle{svc: svc}, nil
}

func (l *TombstoneLifecycle) Delete(ctx context.Context, sessionID, reason, requestID string) error {
	return l.svc.Delete(ctx, sessionID, reason, requestID)
}

func (l *TombstoneLifecycle) DeleteEndUser(ctx context.Context, businessLine, endUser string, removers ...UserDataRemover) (string, error) {
	return l.svc.DeleteEndUser(ctx, businessLine, endUser, removers...)
}

func (l *TombstoneLifecycle) DeletionRequest(ctx context.Context, businessLine, id string) (*lifecycle.Request, error) {
	return l.svc.DeletionRequest(ctx, businessLine, id)
}
