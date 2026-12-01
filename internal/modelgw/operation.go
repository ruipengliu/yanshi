package modelgw

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	"yanshi/internal/auth"

	"yanshi/internal/metrics"
	"yanshi/internal/model"
	"yanshi/internal/model/operation"
	"yanshi/internal/moderation"
	"yanshi/internal/oneshotapi"
	"yanshi/internal/usage"
)

// OperationPolicy 保存具名版本的资源上界与审核所需的输出形态。
type OperationPolicy struct {
	AllowedModels                  []string
	Concurrency, MaxCalls          int
	WorkClass                      string
	MaxInputChars, MaxOutputTokens int
	ReviewJSON                     bool
	SystemDigests                  [][sha256.Size]byte
}

type OperationAccess interface {
	AllowsOneshot(businessLine, name string) bool
}

// OperationIssuer 由受信入口持有。不同版本共用业务线内同名操作的并发槽。
type OperationIssuer struct {
	Gateway         *Gateway
	Moderator       moderation.Moderator
	Auth            auth.Verifier
	Access          OperationAccess
	SelectVersion   func(name, endUser string) string
	Policies        map[string]map[string]OperationPolicy
	Max             int
	BusinessLineMax map[string]int
	Wait, TTL       time.Duration
}

const defaultOperationTTL = time.Minute

// Run 固定入口确认的身份和原始输入，只把本次请求的准入权限交给 L1。
func (i *OperationIssuer) Run(ctx context.Context, req oneshotapi.Request, process oneshotapi.Processor) (result *oneshotapi.Result, err error) {
	name, version := "", ""
	defer func() {
		metrics.OneshotCalls.WithLabelValues(name, version, operationOutcome(err)).Inc()
	}()
	b, err := i.bind(ctx, req)
	if err != nil {
		return nil, oneshotapi.AdmissionError(trustedOperationError(err))
	}
	defer b.close()
	name, version = b.selected.Name, b.selected.Version
	if req.BusinessLine == "" || req.EndUser == "" || req.EndUser == usage.Anonymous ||
		strings.TrimSpace(req.Input) == "" || !utf8.ValidString(req.Input) || utf8.RuneCountInString(req.Input) > b.policy.MaxInputChars {
		return nil, oneshotapi.ErrInvalid
	}
	result, err = process(b.ctx, req, operationAdmission{b: b})
	err = b.finalError(b.processorError(err))
	if err == nil {
		if result == nil {
			return nil, oneshotapi.ErrInternal
		}
		err = b.finalError(trustedOperationError(b.check()))
	}
	if result != nil {
		out := &oneshotapi.Result{Name: b.selected.Name, Version: b.selected.Version, Model: b.selected.Model, Usage: result.Usage}
		if err == nil {
			out.Output, err = b.acceptedOutput(result.Output)
		}
		result = out
	}
	return result, oneshotapi.AdmissionError(err)
}

func (i *OperationIssuer) bind(ctx context.Context, req oneshotapi.Request) (*operationBinding, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p, ok := auth.OperationPrincipal(ctx, i.Auth)
	if !ok || !p.Allows(req.BusinessLine, req.EndUser) || (i.Access == nil && !p.Unrestricted) ||
		(i.Access != nil && !i.Access.AllowsOneshot(req.BusinessLine, req.Name)) {
		return nil, operation.ErrDenied
	}
	if i.Gateway == nil || i.Gateway.Deletions == nil || i.SelectVersion == nil {
		return nil, operation.ErrNotConfigured
	}
	now := i.Gateway.Now()
	if !p.Expires.IsZero() && !now.Before(p.Expires) {
		return nil, operation.ErrIdentityExpired
	}
	version := i.SelectVersion(req.Name, req.EndUser)
	policy, ok := i.Policies[req.Name][version]
	if !ok || req.Name == "" || version == "" {
		return nil, operation.ErrDenied
	}
	if len(policy.AllowedModels) == 0 || policy.AllowedModels[0] == "" || policy.Concurrency <= 0 ||
		policy.MaxCalls < 1 || policy.MaxCalls > 2 || len(policy.SystemDigests) == 0 || i.Max <= 0 || policy.MaxInputChars <= 0 || policy.MaxOutputTokens <= 0 ||
		(policy.WorkClass != "interactive" && policy.WorkClass != "background") {
		return nil, operation.ErrNotConfigured
	}
	ttl := i.TTL
	if ttl <= 0 {
		ttl = defaultOperationTTL
	}
	// 父请求期限由 context 继承。身份有效期按验签得到的 exp 收口。
	expiryCause := context.DeadlineExceeded
	if !p.Expires.IsZero() && p.Expires.Sub(now) <= ttl {
		ttl, expiryCause = p.Expires.Sub(now), operation.ErrIdentityExpired
	}
	lifetime, cancel := context.WithTimeoutCause(ctx, ttl, expiryCause)
	deadline, _ := lifetime.Deadline()
	selected := operation.Request{BusinessLine: req.BusinessLine, EndUser: req.EndUser, Name: req.Name, Version: version, Model: policy.AllowedModels[0]}
	moderator := i.Moderator
	if moderator == nil {
		moderator = i.Gateway.Moderator
	}
	return &operationBinding{
		issuer: i, entry: ctx, ctx: lifetime, cancel: cancel, principal: p, expiry: now.Add(ttl),
		selected: selected, input: req.Input, policy: policy, moderator: moderator,
		a: Admission{
			Scope:         usage.Scope{BusinessLine: req.BusinessLine, EndUser: req.EndUser},
			AllowedModels: []string{selected.Model}, ExpiresAt: deadline,
			Background: policy.WorkClass == "background", oneshot: req.Name + "@" + version,
		},
	}, nil
}

type operationBinding struct {
	issuer     *OperationIssuer
	entry, ctx context.Context
	cancel     context.CancelFunc
	principal  auth.Principal
	expiry     time.Time
	selected   operation.Request
	input      string
	policy     OperationPolicy
	moderator  moderation.Moderator
	a          Admission

	mu            sync.Mutex
	release       func()
	reviewed      *string
	reviewFailure *operationFailure
	calls         int
	busy          bool
	generating    bool
}

func (b *operationBinding) close() {
	b.cancel()
	b.releaseOnExpiry()
}

func (b *operationBinding) releaseOnExpiry() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.releaseLocked()
}

func (b *operationBinding) releaseLocked() {
	if b.ctx.Err() != nil && !b.generating && b.release != nil {
		b.release()
		b.release = nil
	}
}

// 提供商退出后，计量与注销复查无需继续占用已到期请求的名额。
func (b *operationBinding) allowExpiryRelease() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.generating = false
	b.releaseLocked()
}

func (b *operationBinding) finishAttempt() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.busy, b.generating = false, false
	b.releaseLocked()
}

func (b *operationBinding) approve(text *string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.reviewed = text
}

func (b *operationBinding) acceptedOutput(output any) (any, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.reviewed == nil {
		return nil, oneshotapi.ErrProvider
	}
	if b.policy.ReviewJSON {
		value, ok := output.(json.RawMessage)
		if !ok || string(value) != *b.reviewed {
			return nil, oneshotapi.ErrProvider
		}
		approved := json.RawMessage(*b.reviewed)
		if !json.Valid(approved) {
			return nil, oneshotapi.ErrInternal
		}
		return approved, nil
	}
	value, ok := output.(string)
	if !ok || value != *b.reviewed {
		return nil, oneshotapi.ErrProvider
	}
	return *b.reviewed, nil
}

func (b *operationBinding) lifetimeErr() error {
	if err := b.entry.Err(); err != nil {
		return err
	}
	now := b.issuer.Gateway.Now()
	if !b.principal.Expires.IsZero() && !now.Before(b.principal.Expires) {
		return operation.ErrIdentityExpired
	}
	if err := context.Cause(b.ctx); err != nil {
		return err
	}
	if !now.Before(b.expiry) {
		return context.DeadlineExceeded
	}
	return nil
}

func (b *operationBinding) check() error {
	if err := b.lifetimeErr(); err != nil {
		return err
	}
	if err := b.issuer.Gateway.checkDeletion(b.ctx, b.a); err != nil {
		return err
	}
	return b.lifetimeErr()
}

// operationAdmission 不暴露入口上下文的所有权，L1 无法重新绑定身份或延长时间。
type operationAdmission struct{ b *operationBinding }

func (p operationAdmission) Selection() operation.Request { return p.b.selected }

func (p operationAdmission) Preflight(req operation.Request) error {
	return p.b.failure(p.checkRequest(req))
}

func (p operationAdmission) checkRequest(req operation.Request) error {
	if req != p.b.selected {
		return operation.ErrDenied
	}
	return p.b.check()
}

func (p operationAdmission) Begin(req operation.Request) (_ operation.Handle, err error) {
	b, i := p.b, p.b.issuer
	defer func() { err = b.failure(err) }()
	if err := p.checkRequest(req); err != nil {
		return nil, err
	}
	if !b.principal.ClaimOperation() {
		return nil, operation.ErrDenied
	}
	if err := b.moderate(moderation.Input, b.input); err != nil {
		return nil, err
	}
	if err := i.Gateway.quota(b.ctx, b.a, "oneshot"); err != nil {
		return nil, err
	}
	release, err := i.Gateway.Slots.AcquireAll(b.ctx, []model.SlotReq{
		{Key: "total", Limit: i.Max, Wait: i.Wait},
		{Key: "business_line:" + b.selected.BusinessLine, Limit: i.BusinessLineMax[b.selected.BusinessLine], Wait: i.Wait},
		{Key: "name:" + b.selected.BusinessLine + ":" + b.selected.Name, Limit: b.policy.Concurrency, Wait: i.Wait},
	})
	if err != nil {
		if expired := b.lifetimeErr(); expired != nil {
			return nil, expired
		}
		return nil, err
	}
	b.mu.Lock()
	b.release = release
	b.mu.Unlock()
	context.AfterFunc(b.ctx, b.releaseOnExpiry)
	if err := b.check(); err != nil {
		release()
		return nil, err
	}
	return &operationHandle{binding: b}, nil
}

type operationHandle struct{ binding *operationBinding }

func (b *operationBinding) claim(req *model.Request) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.reviewFailure != nil {
		return "", b.reviewFailure
	}
	if err := b.lifetimeErr(); err != nil {
		return "", err
	}
	if req == nil {
		return "", operation.ErrDenied
	}
	ref, system := req.Model, req.System
	if b.busy || b.calls >= b.policy.MaxCalls || ref != b.selected.Model || !slices.Contains(b.policy.SystemDigests, sha256.Sum256([]byte(system))) {
		return "", operation.ErrDenied
	}
	b.busy, b.generating = true, true
	b.calls++
	b.reviewed = nil
	return system, nil
}

func (h *operationHandle) Generate(req *model.Request) (_ *operation.Response, err error) {
	b := h.binding
	defer func() { err = b.failure(err) }()
	system, err := b.claim(req)
	if err != nil {
		return nil, err
	}
	defer b.finishAttempt()
	// 模板比对及派发使用同一个快照，用户消息、模型和输出上限由入口固定。
	in := model.Request{
		Model: b.selected.Model, System: system, MaxTokens: b.policy.MaxOutputTokens,
		Messages: []model.Message{{Role: model.RoleUser, Content: model.TextBlocks(b.input)}},
	}
	resp, err := b.issuer.Gateway.generate(b.ctx, b.a, &in, nil, b.allowExpiryRelease)
	if err = b.finalError(trustedOperationError(err)); err != nil {
		return operationUsage(resp), err
	}
	if resp == nil {
		return nil, oneshotapi.ErrProvider
	}
	out := operationUsage(resp)
	text := model.Text(resp.Content)
	if b.moderator != nil {
		if err := b.moderate(moderation.Output, operationReviewText(resp, b.policy.ReviewJSON)); err != nil {
			return out, b.rejectOutput(err)
		}
		if err := b.check(); err != nil {
			return out, err
		}
	}
	if len(resp.ToolCalls) != 0 {
		return out, oneshotapi.ErrProvider
	}
	b.approve(&text)
	out.Text = text
	return out, nil
}

func (b *operationBinding) rejectOutput(err error) error {
	if err != moderation.ErrRejected && err != moderation.ErrUnavailable {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.reviewFailure = &operationFailure{binding: b, category: err}
	return b.reviewFailure
}

func operationUsage(resp *model.Response) *operation.Response {
	if resp == nil {
		return nil
	}
	return &operation.Response{Usage: proto.CloneOf(resp.Usage)}
}

func (b *operationBinding) moderate(stage moderation.Stage, text string) error {
	v, err := moderation.Check(b.ctx, b.moderator, moderation.Request{
		Stage: stage, BusinessLine: b.selected.BusinessLine, Text: text,
	})
	if expired := b.lifetimeErr(); expired != nil {
		return expired
	}
	if err != nil {
		return moderation.ErrUnavailable
	}
	if v.Block {
		return moderation.ErrRejected
	}
	return nil
}

var _ operation.Admitter = operationAdmission{}
