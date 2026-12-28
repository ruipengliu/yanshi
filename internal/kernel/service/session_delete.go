package service

import (
	"context"
	"errors"
	"fmt"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
)

// enqueueJanitor 让 Janitor 清理 Session；清理不急，一律为 Background。
func (s *Service) enqueueJanitor(ctx context.Context, sessionID, businessLine string) error {
	if s.Janitor == nil {
		return nil
	}
	return s.Janitor.Enqueue(ctx, sessionID, workqueue.Class{BusinessLine: businessLine, Priority: workqueue.Background})
}

// Delete 删除 Session：写入删除记录（立即对外不可见），由 Janitor 在后台清除全部数据。
// 已删除时无操作。requestID 非空表示属于一次按 EndUser 的删除请求。
func (s *Service) Delete(ctx context.Context, sessionID, reason, requestID string) error {
	if s.Deletions == nil {
		return fmt.Errorf("%w: deletion is not configured", ErrInvalid)
	}
	businessLine := ""
	if st, err := s.Store.Load(ctx, sessionID); err == nil && st.Created != nil {
		businessLine = st.Created.GetBusinessLine()
	} else if s.Index != nil {
		if x, err := s.Index.LookupSession(ctx, sessionID); err == nil {
			businessLine = x.BusinessLine
		}
	}
	if businessLine == "" {
		return fmt.Errorf("%w: session %s", ErrNotFound, sessionID)
	}
	return s.markDeletion(ctx, sessionID, businessLine, reason, requestID)
}

func (s *Service) markDeletion(ctx context.Context, sessionID, businessLine, reason, requestID string) error {
	if _, err := s.Deletions.Mark(ctx, &lifecycle.Tombstone{SessionID: sessionID, BusinessLine: businessLine,
		Reason: reason, RequestID: requestID, RequestedAt: s.Store.Clock.Now()}); err != nil {
		return err
	}
	return s.afterDeletionMark(ctx, sessionID, businessLine)
}

func (s *Service) afterDeletionMark(ctx context.Context, sessionID, businessLine string) error {
	var blockErr error
	if artifacts, ok := s.Artifacts.(interface {
		BlockSession(context.Context, string) error
	}); ok {
		blockErr = artifacts.BlockSession(ctx, sessionID)
	}
	return errors.Join(blockErr, s.enqueueJanitor(ctx, sessionID, businessLine))
}

// DeleteEndUser 先写删除屏障，再清理该业务线下的 Session 与登记的 EndUser 数据，返回删除请求 ID。
func (s *Service) DeleteEndUser(ctx context.Context, businessLine, endUser string, removers ...UserDataRemover) (string, error) {
	if s.Index == nil || s.Deletions == nil {
		return "", fmt.Errorf("%w: deletion is not configured", ErrInvalid)
	}
	b, err := s.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: businessLine, EndUser: endUser,
		RequestID: "del_" + s.Store.IDs(), RequestedAt: s.Store.Clock.Now()})
	if err != nil {
		return "", err
	}
	req := &lifecycle.Request{ID: b.RequestID, BusinessLine: businessLine, CreatedAt: b.RequestedAt}
	if err := s.Deletions.CreateRequest(ctx, req); err != nil {
		return "", err
	}
	if b.Sealed {
		return req.ID, nil
	}
	ids, err := s.Index.IDsOf(ctx, businessLine, endUser)
	if err != nil {
		return "", err
	}
	// 清除之前保存 ID；已单独删除过的 Session 也必须等到其 Janitor 完成。
	if err := s.Deletions.AddEndUserSessions(ctx, b, ids); err != nil {
		return "", err
	}
	for _, id := range ids {
		if err := s.Delete(ctx, id, "account_deletion", req.ID); err != nil && !errors.Is(err, ErrNotFound) {
			return "", err
		}
	}
	if s.EndUserData != nil {
		for _, h := range s.EndUserData() {
			if err := h.Delete(ctx, businessLine, endUser); err != nil {
				return "", fmt.Errorf("delete %s: %w", h.Name, err)
			}
			if h.Invalidate != nil {
				h.Invalidate(businessLine, endUser)
			}
		}
	} else {
		// 保留独立装配 Service 时的固定清理。
		if s.Tiers != nil {
			if err := s.Tiers.Delete(ctx, businessLine, endUser); err != nil {
				return "", err
			}
		}
		for _, r := range []UserDataRemover{s.Consents, s.Revocations, s.Budgets} {
			if r != nil {
				if err := r.DeleteEndUser(ctx, businessLine, endUser); err != nil {
					return "", err
				}
			}
		}
	}
	for _, r := range removers {
		if r != nil {
			if err := r.DeleteEndUser(ctx, businessLine, endUser); err != nil {
				return "", err
			}
		}
	}
	if err := s.Deletions.SealEndUser(ctx, b); err != nil {
		return "", err
	}
	return req.ID, nil
}

// UserDataRemover 删除 EndUser 在业务线下的一类数据（注销账号时调用）。
type UserDataRemover interface {
	DeleteEndUser(ctx context.Context, businessLine, endUser string) error
}
