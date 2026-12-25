package service

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
)

// ConsentStatus 是 EndUser 在业务线中一类信息的单独同意。GrantedAt 是平台侧可出示的同意记录：业务线登记同意的时间，
// 重复登记保留最初的时间；撤回后为空。
type ConsentStatus struct {
	Kind      consent.Kind `json:"kind"`
	GrantedAt *time.Time   `json:"granted_at,omitempty"`
	// Purged 是撤回时一并删除的数据条数，只在请求清除时出现（DELETE ?purge=true）。
	Purged *int `json:"purged,omitempty"`
}

func (s *Service) checkConsent(bl, eu string, kind consent.Kind) error {
	if bl == "" || eu == "" {
		return fmt.Errorf("%w: business_line and end_user are required", ErrInvalid)
	}
	if !consent.Valid(kind) {
		return fmt.Errorf("%w: invalid consent kind %q", ErrInvalid, kind)
	}
	if s.Consents == nil || s.Deletions == nil {
		return fmt.Errorf("%w: consents or deletion protection are not configured", ErrInvalid)
	}
	return nil
}

// GetAuthoritativeConsent 在敏感披露前直读同意、撤回与 EndUser 删除屏障。零时间表示当前未授权。
func (s *Service) GetAuthoritativeConsent(ctx context.Context, bl, eu string, kind consent.Kind) (time.Time, error) {
	if err := s.checkConsent(bl, eu, kind); err != nil {
		return time.Time{}, err
	}
	if !s.consentEnabled(bl, kind) {
		return time.Time{}, nil
	}
	at, err := consent.GetAuthoritative(ctx, s.Consents, bl, eu, kind)
	if err != nil || at.IsZero() {
		return time.Time{}, err
	}
	revoked, err := s.consentRevoked(ctx, bl, eu, kind, at)
	if err != nil || revoked {
		return time.Time{}, err
	}
	return at, nil
}

func (s *Service) consentRevoked(ctx context.Context, bl, eu string, kind consent.Kind, at time.Time) (bool, error) {
	if s.Revocations == nil {
		return lifecycle.EndUserDeleted(ctx, s.Deletions, bl, eu)
	}
	checker := revocation.Checker{Store: s.Revocations, Deletions: s.Deletions}
	revoked, _, err := checker.IsRevoked(ctx, bl, eu, []summary.SourceVersion{{Kind: "consent", ID: string(kind), Epoch: consentEpoch(at)}})
	return revoked, err
}

func (s *Service) consentEnabled(bl string, kind consent.Kind) bool {
	if s.ConsentEnabled != nil {
		return s.ConsentEnabled(bl, kind)
	}
	return kind != "health"
}

// PutConsent 登记 EndUser 对一类信息的单独同意：业务线在自己的产品中取得同意之后调用。
// 登记须满足已注册的业务线约束。与 PutTier 相同，先查、后复查 EndUser 删除屏障。
// 即使写入回包丢失，也撤回可能已落盘的记录。
func (s *Service) PutConsent(ctx context.Context, bl, eu string, kind consent.Kind) (*ConsentStatus, error) {
	if err := s.checkConsent(bl, eu, kind); err != nil {
		return nil, err
	}
	if !s.consentEnabled(bl, kind) {
		return nil, fmt.Errorf("%w: consent kind %q is not enabled for this business line; a consent would have no effect", ErrInvalid, kind)
	}
	deleted, err := lifecycle.EndUserDeleted(ctx, s.Deletions, bl, eu)
	if err != nil {
		return nil, err
	}
	if deleted {
		return nil, ErrNotFound
	}
	grantAt := s.Store.Clock.Now()
	if s.Revocations != nil {
		rev, found, err := s.Revocations.Get(ctx, consentRevocationKey(bl, eu, kind))
		if err != nil {
			return nil, err
		}
		if found && rev.MinValidEpoch >= math.MaxInt64 {
			return nil, fmt.Errorf("%w: consent was permanently withdrawn", ErrConflict)
		}
		// 同一微秒内重授权和节点时钟回拨都不能使新同意落在撤回屏障之前。
		if found && consentEpoch(grantAt) < rev.MinValidEpoch {
			epoch := rev.MinValidEpoch
			if epoch > math.MaxInt64 {
				return nil, fmt.Errorf("%w: consent was permanently withdrawn", ErrConflict)
			}
			grantAt = time.UnixMicro(int64(epoch)).UTC()
		}
	}
	writeErr := s.Consents.Put(ctx, bl, eu, kind, grantAt)
	// 请求取消不代表没有提交；复查也不能依赖请求仍然存活。
	checkCtx := context.WithoutCancel(ctx)
	withdraw := func(ctx context.Context, _ *lifecycle.EndUserTombstone) error {
		return s.Consents.DeleteEndUser(ctx, bl, eu)
	}
	deleted, checkErr := lifecycle.RecheckEndUser(checkCtx, s.Deletions, bl, eu, withdraw)
	if checkErr != nil {
		// 无法确认屏障时保守撤回，注销重试必须能够继续清理。
		return nil, errors.Join(writeErr, checkErr, s.Consents.Delete(checkCtx, bl, eu, kind))
	}
	if deleted {
		return nil, errors.Join(ErrNotFound, writeErr)
	}
	if writeErr != nil {
		return nil, writeErr
	}
	at, err := consent.GetAuthoritative(ctx, s.Consents, bl, eu, kind)
	if err != nil {
		return nil, err
	}
	revoked := at.IsZero()
	if !revoked && s.Revocations != nil {
		revoked, err = s.consentRevoked(ctx, bl, eu, kind, at)
		if err != nil {
			return nil, err
		}
	}
	if revoked {
		// 与同时到达的撤回交错：以撤回为准，调用方重试即可。
		return nil, fmt.Errorf("%w: consent was withdrawn concurrently", ErrConflict)
	}
	return &ConsentStatus{Kind: kind, GrantedAt: &at}, nil
}

// DeleteConsent 撤回 EndUser 对一类信息的单独同意，权威屏障先于同意记录删除生效。
// 是否清除已有数据由调用方决定。关闭登记后仍允许撤回。
func (s *Service) DeleteConsent(ctx context.Context, bl, eu string, kind consent.Kind) (*ConsentStatus, error) {
	if err := s.checkConsent(bl, eu, kind); err != nil {
		return nil, err
	}

	if s.Revocations != nil {
		grantedAt, err := consent.GetAuthoritative(ctx, s.Consents, bl, eu, kind)
		if err != nil {
			return nil, err
		}
		now := s.Store.Clock.Now()
		_, err = s.Revocations.Revoke(ctx, revocation.Record{
			Key:           consentRevocationKey(bl, eu, kind),
			MinValidEpoch: min(max(consentEpoch(now), consentEpoch(grantedAt))+1, math.MaxInt64), RevokedAt: now, UpdatedAt: now, Reason: "consent_withdrawn",
		})
		if errors.Is(err, revocation.ErrDeleted) {
			return &ConsentStatus{Kind: kind}, nil
		}
		if err != nil {
			return nil, err
		}
	}
	if err := s.Consents.Delete(context.WithoutCancel(ctx), bl, eu, kind); err != nil {
		return nil, err
	}
	return &ConsentStatus{Kind: kind}, nil
}

func consentEpoch(at time.Time) uint64 { return uint64(max(0, at.UnixMicro())) }

func consentRevocationKey(bl, eu string, kind consent.Kind) revocation.Key {
	return revocation.Key{BusinessLine: bl, EndUser: eu, Kind: "consent", ID: string(kind)}
}
