package nodesdk

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

// ErrControlledRejected indicates that the invocation could not be authorized or matched.
var ErrControlledRejected = errors.New("nodesdk: controlled dispatch rejected")

// ControlledConfig supplies trusted receiver settings. Audience defaults to "node".
// Client uses its active authenticated connection for Checker and defaults Domain
// and NodeID to the configured business line and device ID.
type ControlledConfig struct {
	Domain, Audience, NodeID, PolicyVersion string
	Verifier                                adapter.ProofVerifier
	ExecutionVerifier                       adapter.ExecutionProofVerifier
	JWKS                                    *adapter.JWKSVerifier
	Checker                                 adapter.ExecutionChecker
	MaxCheckWindow                          time.Duration
	Deduper                                 adapter.ReceiptDeduper
	// AllowLegacyReadOnly permits legacy calls only for explicitly low-risk read-only capabilities.
	AllowLegacyReadOnly bool
}

// SetControlled configures authorization for direct calls to ExecuteControlled.
func (e *Executor) SetControlled(cfg ControlledConfig) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.controlled = cfg
}

// 绑定命令而非本次投递，重连补传时保留原始回执及投递号。
func controlledBindingSHA256(d *v2.ControlledDispatch) string {
	r, c := d.Request, d.Command
	raw, _ := json.Marshal([]string{
		r.EffectId, r.ParamsSha256, c.ProjectionSha256, r.CapabilityId, r.CapabilityVersion,
		c.Operation, c.Recipient, c.Resource, c.SessionId, c.BusinessLine, c.EndUser, c.ExecId,
		c.AdapterId, c.ReceiverId, c.CanonicalizerVersion, c.PolicyVersion,
	})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func controlledSpec(s *v2.CapabilitySpec, d *v2.ControlledDispatch) *v2.AdapterCapabilitySpec {
	if s.EffectSpec != nil {
		return s.EffectSpec
	}
	spec := &v2.AdapterCapabilitySpec{CapabilityId: d.Request.CapabilityId, CapabilityVersion: d.Request.CapabilityVersion,
		CanonicalizerVersion: d.Command.CanonicalizerVersion, IdempotencyMode: v2.IdempotencyMode_IDEMPOTENCY_MODE_NONE}
	if s.Idempotent {
		// 兼容仅声明幂等的旧能力，重试上限取本地默认账本保留期。
		spec.IdempotencyMode = v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
		spec.IdempotencyWindowSeconds = uint32(DefaultLedgerRetention / time.Second)
	}
	return spec
}

// ExecuteControlled returns a bound durable receipt or authorizes one new attempt.
// New attempts require an AtomicLedger. A duplicate in progress on a built-in ledger returns (nil, nil).
func (e *Executor) ExecuteControlled(ctx context.Context, call *v2.ControlledInvoke) (*v2.InvokeResult, error) {
	e.mu.Lock()
	cfg := e.controlled
	e.mu.Unlock()
	return e.executeControlled(ctx, call, cfg)
}

func (e *Executor) executeControlled(ctx context.Context, call *v2.ControlledInvoke, cfg ControlledConfig) (*v2.InvokeResult, error) {
	if call.GetCallId() == "" || v2.ValidateControlledDispatch(call.GetDispatch()) != nil {
		return nil, ErrControlledRejected
	}
	id, d := call.CallId, call.Dispatch
	cmd, req := d.Command, d.Request
	ctx, finish, gone, err := e.begin(ctx, id, cmd.SessionId)
	if err != nil {
		return nil, err
	}
	if gone {
		return nil, ErrControlledRejected
	}
	if finish == nil {
		return nil, nil
	}
	defer finish()
	binding := controlledBindingSHA256(d)
	rec, err := e.ledger.Get(id)
	if err != nil {
		return nil, err
	}
	if rec.State == StateDone {
		return historicalReceipt(rec, d, binding)
	}
	if rec.State != StateNew && rec.State != StateStarted {
		return nil, ErrControlledRejected
	}
	c, ok := e.caps[cmd.Operation]
	if !ok || c.Handler == nil || cmd.GetJson() == nil || cmd.Operation == ForgetCapability {
		return nil, ErrControlledRejected
	}
	initial := rec.State
	if initial == StateStarted && (rec.SessionID != cmd.SessionId || rec.EffectID != req.EffectId ||
		rec.CommandBindingSHA256 != binding || rec.FirstStartedAt.IsZero()) {
		return nil, ErrControlledRejected
	}
	al, ok := e.ledger.(AtomicLedger)
	if !ok {
		return nil, ErrControlledRejected
	}
	spec := controlledSpec(c.Spec, d)
	decision, err := e.authorizeControlled(ctx, cfg, d, c.Spec, spec)
	if err != nil {
		return nil, ErrControlledRejected
	}

	now := e.now()
	first := rec.FirstStartedAt
	if initial == StateNew {
		first = now
	}
	started := Record{
		State: StateStarted, SessionID: cmd.SessionId, UpdatedAt: now, FirstStartedAt: first,
		EffectID: req.EffectId, DispatchEpoch: req.DispatchEpoch, DeliveryNo: req.DeliveryNo,
		ExecutionJTI: decision.ExecutionJTI, ApprovalJTI: decision.ApprovalJTI, CommandBindingSHA256: binding,
	}
	defer func() {
		if e.wasForgotten(cmd.SessionId) {
			_ = e.ledger.Forget(cmd.SessionId)
		}
	}()
	done := func(res *v2.InvokeResult) (*v2.InvokeResult, error) {
		res.DispatchBinding = &v2.DispatchReceiptBinding{
			EffectId: req.EffectId, DispatchEpoch: req.DispatchEpoch, DeliveryNo: req.DeliveryNo,
			ParamsSha256: req.ParamsSha256, ExecutionJti: decision.ExecutionJTI,
		}
		saved := started
		saved.State, saved.UpdatedAt, saved.Result = StateDone, e.now(), proto.CloneOf(res)
		if err := al.CompleteStarted(id, &saved); err != nil {
			return nil, err
		}
		return res, nil
	}

	claimed, existing, err := al.ClaimStarted(id, &started)
	if err != nil {
		return nil, err
	}
	if !claimed {
		if existing != nil && existing.State == StateDone {
			return historicalReceipt(existing, d, binding)
		}
		return nil, ErrControlledRejected
	}
	// Get 与认领之间可能已有另一投递启动，恢复判断必须沿用首次启动时间。
	if existing != nil && existing.State == StateStarted {
		initial, first = StateStarted, existing.FirstStartedAt
		started.FirstStartedAt = first
		if first.IsZero() {
			return nil, ErrControlledRejected
		}
	}
	retryUntil := first.Add(time.Duration(spec.IdempotencyWindowSeconds) * time.Second)
	valid := func(at time.Time) bool {
		return ctx.Err() == nil && at.Before(decision.ValidUntil) && at.Before(req.Deadline.AsTime()) &&
			(initial != StateStarted || at.Before(retryUntil))
	}
	if initial == StateStarted {
		if !c.Spec.Idempotent || spec.IdempotencyMode != v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY {
			res := errorResult(id, "outcome unknown: unsafe to retry a started call")
			res.OutcomeKnowledge = v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN.Enum()
			return done(res)
		}
		if !valid(now) {
			return done(expiredResult(id, initial))
		}
	}
	inv := &v2.Invoke{
		CallId: id, SessionId: cmd.SessionId, ExecId: cmd.ExecId, Capability: cmd.Operation,
		ArgumentsJson: string(cmd.GetJson().ParamsJson), Deadline: proto.CloneOf(req.Deadline),
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !valid(e.now()) {
		return done(expiredResult(id, initial))
	}
	res, err := runHandler(ctx, c.Handler, inv)
	if err != nil {
		return nil, err
	}
	return done(res)
}

func (e *Executor) authorizeControlled(ctx context.Context, cfg ControlledConfig, d *v2.ControlledDispatch,
	local *v2.CapabilitySpec, spec *v2.AdapterCapabilitySpec) (adapter.ControlledDecision, error) {
	if cfg.Audience == "" {
		cfg.Audience = "node"
	}
	adapterID := "node"
	if cfg.Audience == "sandbox" {
		adapterID = "sandbox"
	}
	if cfg.JWKS != nil {
		cfg.Verifier = cfg.JWKS
		cfg.ExecutionVerifier = cfg.JWKS
	}
	guard := adapter.ProofGuard{
		Now: e.now, Verifier: cfg.Verifier, ExecutionVerifier: cfg.ExecutionVerifier,
		Checker: cfg.Checker, MaxCheckWindow: cfg.MaxCheckWindow, Deduper: cfg.Deduper,
	}
	return guard.AuthorizeControlled(ctx, d, adapter.ControlledExpectation{
		Domain: cfg.Domain, Audience: cfg.Audience, AdapterID: adapterID, ReceiverID: cfg.NodeID, ExpectedOperation: local.Name,
		PolicyVersion: cfg.PolicyVersion, Spec: spec, RequireApproval: local.Risk != v2.Risk_RISK_LOW, RequestID: rand.Text(),
	})
}

func historicalReceipt(rec *Record, d *v2.ControlledDispatch, binding string) (*v2.InvokeResult, error) {
	cmd, req := d.Command, d.Request

	if rec.SessionID != cmd.SessionId || rec.EffectID != req.EffectId || rec.CommandBindingSHA256 != binding {
		return nil, ErrControlledRejected
	}
	// 补传无需在线许可，但实际载荷仍须匹配原摘要。
	digests, err := adapter.ComputeDigestBinding(adapter.CommandInput{SessionID: cmd.SessionId, EffectID: req.EffectId,
		CapabilityID: req.CapabilityId, Recipient: cmd.Recipient, ParamsJSON: cmd.GetJson().GetParamsJson(), Projection: cmd.GetJson().GetSafetyProjection()})
	if err != nil || digests.ParamsSHA256 != req.ParamsSha256 || digests.ProjectionSHA256 != cmd.ProjectionSha256 {
		return nil, ErrControlledRejected
	}
	return proto.CloneOf(rec.Result), nil
}
