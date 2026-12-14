package app

import (
	"context"
	"errors"
	"strings"
	"time"

	l1memory "yanshi/internal/agent/memory"
	"yanshi/internal/artifact"
	"yanshi/internal/consent"
	"yanshi/internal/pg"
	"yanshi/internal/policy"
	"yanshi/internal/revocation"
	"yanshi/internal/summary"
)

func (c *Core) initDisclosure() {
	stores, opts := &c.Stores, &c.opts
	c.Service.ConsentEnabled = func(bl string, kind consent.Kind) bool {
		return kind != l1memory.HealthConsent || c.Service.HealthEnabled != nil && c.Service.HealthEnabled(bl)
	}
	evaluator := &policy.Evaluator{Consents: disclosureConsents{Store: stores.Consents, enabled: c.Service.ConsentEnabled,
		synthetic: func(bl string, kind consent.Kind) bool {
			return opts.HealthEveryone && kind == l1memory.HealthConsent && c.Service.ConsentEnabled(bl, kind)
		}},
		Clock: opts.Clock, Hooks: opts.DisclosureHooks, CheckMemorySource: c.checkMemoryDisclosureSource,
		CheckContext: func(ctx context.Context) error { return pg.CheckPool(ctx, nil) }}
	if stores.ArtifactMeta != nil {
		evaluator.ArtifactBlocked = c.Artifacts.Stat
	}
	c.Service.Policy, c.Delegator.Policy, c.Memory.Disclosure = evaluator, evaluator, evaluator
	if stores.Revocations != nil {
		// 摘要恢复要检查同意代次。披露策略另有权威同意校验，不能在此重复套用。
		summaryCheck := revocation.Checker{
			Store: stores.Revocations, Deletions: stores.Deletions,
			Additional: opts.Revocations, CheckSource: c.checkSummarySource,
		}
		disclosureCheck := summaryCheck
		disclosureCheck.CheckSource = c.checkArtifactDisclosureSource
		c.Service.RevocationChecker = summaryCheck
		evaluator.Revocations = disclosureCheck
	}
}

func (c *Core) checkSummarySource(ctx context.Context, bl, eu string, src summary.SourceVersion) (bool, string, error) {
	if src.Kind == "consent" {
		at, err := c.Service.GetAuthoritativeConsent(ctx, bl, eu, consent.Kind(src.ID))
		return err == nil && (at.IsZero() || src.Epoch != uint64(max(0, at.UnixMicro()))), "consent_withdrawn", err
	}
	if src.Kind != "artifact" {
		return false, "", nil
	}
	id, ok := artifact.ParseURI(src.VersionRef)
	if !ok {
		id, ok = artifact.ParseURI(src.ID)
		if !ok {
			id = src.ID
		}
	}
	if !strings.HasPrefix(id, "art_v1_") {
		return false, "", nil
	}
	// 关联撤回行随来源 Session 清除，跨 Session 摘要仍须证实受管工件可读。
	err := c.Artifacts.CheckSource(ctx, id)
	if errors.Is(err, artifact.ErrNotFound) {
		return true, "source_erased", nil
	}
	return false, "", err
}

// disclosureConsents 对权威读应用已登记的业务线约束。
type disclosureConsents struct {
	consent.Store
	enabled   func(string, consent.Kind) bool
	synthetic func(string, consent.Kind) bool
}

func (s disclosureConsents) Get(ctx context.Context, bl, eu string, kind consent.Kind) (time.Time, error) {
	return s.GetAuthoritative(ctx, bl, eu, kind)
}

func (s disclosureConsents) GetAuthoritative(ctx context.Context, bl, eu string, kind consent.Kind) (time.Time, error) {
	if err := ctx.Err(); err != nil {
		return time.Time{}, err
	}
	if !s.enabled(bl, kind) {
		return time.Time{}, nil
	}
	if s.IsSyntheticConsent(bl, kind) {
		return time.Unix(0, 0), nil
	}
	if s.Store == nil {
		return time.Time{}, nil
	}
	return consent.GetAuthoritative(ctx, s.Store, bl, eu, kind)
}

func (s disclosureConsents) IsSyntheticConsent(bl string, kind consent.Kind) bool {
	return s.synthetic(bl, kind)
}

// healthAllowed 是 Memory 的健康信息闸门（ADR-0022）：业务线开启，且该 EndUser 已同意（或开发模式与评测视为都已同意）。
// 每次披露都经当前 Service 权威复核，撤回须跨进程立即生效。
func (c *Core) healthAllowed(ctx context.Context, businessLine, endUser string) (bool, error) {
	if !c.Service.ConsentEnabled(businessLine, l1memory.HealthConsent) {
		return false, nil
	}
	if c.opts.HealthEveryone {
		return true, nil
	}
	if c.Service.Consents == nil || endUser == "" {
		return false, nil
	}
	if c.Service.Deletions != nil {
		at, err := c.Service.GetAuthoritativeConsent(ctx, businessLine, endUser, l1memory.HealthConsent)
		return err == nil && !at.IsZero(), err
	}
	at, err := consent.GetAuthoritative(ctx, c.Service.Consents, businessLine, endUser, l1memory.HealthConsent)
	if err != nil || at.IsZero() {
		return false, err
	}
	if c.Service.Revocations != nil {
		checker := revocation.Checker{Store: c.Service.Revocations}
		revoked, _, err := checker.IsRevoked(ctx, businessLine, endUser, []summary.SourceVersion{{
			Kind: "consent", ID: string(l1memory.HealthConsent), Epoch: uint64(max(0, at.UnixMicro())),
		}})
		return err == nil && !revoked, err
	}
	return true, nil
}

func (c *Core) checkArtifactDisclosureSource(ctx context.Context, _, _ string, src summary.SourceVersion) (bool, string, error) {
	if src.Kind != "artifact" {
		return false, "", nil
	}
	if c.Artifacts.Meta == nil {
		return true, "source_erased", nil
	}
	id, ok := artifact.ParseURI(src.VersionRef)
	if !ok {
		id = src.ID
	}
	_, err := c.Artifacts.Lookup(ctx, id)
	if errors.Is(err, artifact.ErrNotFound) {
		return true, "source_erased", nil
	}
	return false, "", err
}

func (c *Core) checkMemoryDisclosureSource(ctx context.Context, bl, eu string, src summary.SourceVersion) (bool, string, error) {
	return c.Memory.Authority.CheckSource(ctx, bl, eu, src)
}
