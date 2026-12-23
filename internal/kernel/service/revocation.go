package service

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
)

// RevokeSourceRequest 为外部业务线登记或推进权威来源版本屏障的请求。
// Kind 必须使用带业务线命名空间的类型（如 starnook.memory、starnook.session），禁止使用内置保留 kind；
// 登记“已删除来源会话”的屏障时须将 SessionID 留空，避免物理删除来源会话时一并清除该屏障。
type RevokeSourceRequest struct {
	BusinessLine  string
	EndUser       string
	Kind          string
	ID            string
	MinValidEpoch uint64
	SessionID     string
	Reason        string
}

// RevocationRecord 为已持久化的权威来源版本屏障记录。
type RevocationRecord struct {
	BusinessLine  string    `json:"business_line"`
	EndUser       string    `json:"end_user"`
	Kind          string    `json:"kind"`
	ID            string    `json:"id"`
	MinValidEpoch uint64    `json:"min_valid_epoch"`
	SessionID     string    `json:"session_id,omitempty"`
	Reason        string    `json:"reason,omitempty"`
	RevokedAt     time.Time `json:"revoked_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}

func validateExternalSourceKind(kind string) error {
	if kind == "" || strings.TrimSpace(kind) != kind || strings.ContainsAny(kind, " \t\r\n") {
		return fmt.Errorf("%w: invalid source kind %q", ErrInvalid, kind)
	}
	switch kind {
	case "memory", "consent", "artifact", summary.ParentKind:
		return fmt.Errorf("%w: reserved source kind %q", ErrInvalid, kind)
	}
	return nil
}

// RevokeSource 在 EndUser 分片上的权威撤回存储中写入或单调推进版本屏障。
// 必须在无 Session 事务的上下文中调用，以遵守 ADR-0028 单键分片边界。
func (s *Service) RevokeSource(ctx context.Context, req RevokeSourceRequest) (*RevocationRecord, error) {
	if s == nil || s.Revocations == nil || s.Store == nil || s.Store.Clock == nil {
		return nil, ErrExecutionConfiguration
	}
	if pg.CheckPool(ctx, nil) != nil {
		return nil, fmt.Errorf("%w: revocations require a transaction-free context", ErrExecutionConfiguration)
	}
	if req.BusinessLine == "" || req.EndUser == "" || req.ID == "" || req.MinValidEpoch > math.MaxInt64 {
		return nil, fmt.Errorf("%w: business_line, end_user, id and non-negative int64 min_valid_epoch are required", ErrInvalid)
	}
	if err := validateExternalSourceKind(req.Kind); err != nil {
		return nil, err
	}
	now := s.Store.Clock.Now().UTC()
	row, err := s.Revocations.Revoke(ctx, revocation.Record{
		Key: revocation.Key{
			BusinessLine: req.BusinessLine,
			EndUser:      req.EndUser,
			Kind:         req.Kind,
			ID:           req.ID,
		},
		SessionID:     req.SessionID,
		MinValidEpoch: req.MinValidEpoch,
		RevokedAt:     now,
		UpdatedAt:     now,
		Reason:        req.Reason,
	})
	if err != nil {
		switch {
		case errors.Is(err, revocation.ErrDeleted):
			return nil, fmt.Errorf("%w: %w", ErrNotFound, err)
		case errors.Is(err, revocation.ErrInvalid):
			return nil, fmt.Errorf("%w: %w", ErrInvalid, err)
		default:
			return nil, err
		}
	}
	return &RevocationRecord{
		BusinessLine:  row.BusinessLine,
		EndUser:       row.EndUser,
		Kind:          row.Kind,
		ID:            row.ID,
		MinValidEpoch: row.MinValidEpoch,
		SessionID:     row.SessionID,
		Reason:        row.Reason,
		RevokedAt:     row.RevokedAt,
		UpdatedAt:     row.UpdatedAt,
	}, nil
}
