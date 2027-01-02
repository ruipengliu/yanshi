package node

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

// ErrControlledRejected indicates that the invocation could not be authorized or matched.
var ErrControlledRejected = errors.New("node: controlled dispatch rejected")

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
}

// SetControlled configures authorization for direct calls to ExecuteControlled.
func (e *Executor) SetControlled(cfg ControlledConfig) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.controlled = cfg
}

// Bind to the command rather than the current delivery so reconnect replay preserves the original receipt and delivery_no.
func controlledBindingSHA256(d *v1.ControlledDispatch) string {
	r, c := d.Request, d.Command
	raw, _ := json.Marshal([]string{
		r.EffectId, r.ParamsSha256, c.ProjectionSha256, r.CapabilityId, r.CapabilityVersion,
		c.Operation, c.Recipient, c.Resource, c.SessionId, c.BusinessLine, c.EndUser, c.ExecId,
		c.AdapterId, c.ReceiverId, c.CanonicalizerVersion, c.PolicyVersion,
	})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func controlledSpec(s *v1.CapabilitySpec, d *v1.ControlledDispatch) *v1.AdapterCapabilitySpec {
	if s.EffectSpec != nil {
		return s.EffectSpec
	}
	spec := &v1.AdapterCapabilitySpec{CapabilityId: d.Request.CapabilityId, CapabilityVersion: d.Request.CapabilityVersion,
		CanonicalizerVersion: d.Command.CanonicalizerVersion, IdempotencyMode: v1.IdempotencyMode_IDEMPOTENCY_MODE_NONE}
	if s.Idempotent {
		// For legacy capabilities declaring only idempotency, bound retries by the default local ledger retention.
		spec.IdempotencyMode = v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
		spec.IdempotencyWindowSeconds = uint32(DefaultLedgerRetention / time.Second)
	}
	return spec
}

// ExecuteControlled returns a bound durable receipt or authorizes one new attempt.
// New attempts require an AtomicLedger. A duplicate in progress on a built-in ledger returns (nil, nil).
func (e *Executor) ExecuteControlled(ctx context.Context, call *v1.DispatchInvoke) (*v1.InvokeResult, error) {
	e.mu.Lock()
	cfg := e.controlled
	e.mu.Unlock()
	return e.executeControlled(ctx, call, cfg)
}

func (e *Executor) executeControlled(ctx context.Context, call *v1.DispatchInvoke, cfg ControlledConfig) (*v1.InvokeResult, error) {
	if call.GetCallId() == "" || v1.ValidateControlledDispatch(call.GetDispatch()) != nil {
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
	if !ok || c.Handler == nil || cmd.GetJson() == nil {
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
	done := func(res *v1.InvokeResult) (*v1.InvokeResult, error) {
		res.DispatchBinding = &v1.DispatchReceiptBinding{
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
	// Another delivery may have started between Get and claim; recovery must still use the initial start time.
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
		if !c.Spec.Idempotent || spec.IdempotencyMode != v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY {
			res := errorResult(id, "outcome unknown: unsafe to retry a started call")
			res.OutcomeKnowledge = v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN.Enum()
			return done(res)
		}
		if !valid(now) {
			return done(expiredResult(id, initial))
		}
	}
	inv := &v1.DispatchInvoke{
		CallId: id, SessionId: cmd.SessionId, ExecId: cmd.ExecId, Capability: cmd.Operation,
		ParamsJson: cmd.GetJson().ParamsJson, Deadline: proto.CloneOf(req.Deadline),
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

func (e *Executor) authorizeControlled(ctx context.Context, cfg ControlledConfig, d *v1.ControlledDispatch,
	local *v1.CapabilitySpec, spec *v1.AdapterCapabilitySpec) (adapter.ControlledDecision, error) {
	if cfg.Audience == "" {
		cfg.Audience = "node"
	}
	adapterID := "node"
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
		PolicyVersion: cfg.PolicyVersion, Spec: spec, RequireApproval: local.Risk != v1.Risk_RISK_LOW, RequestID: rand.Text(),
	})
}

func historicalReceipt(rec *Record, d *v1.ControlledDispatch, binding string) (*v1.InvokeResult, error) {
	cmd, req := d.Command, d.Request

	if rec.SessionID != cmd.SessionId || rec.EffectID != req.EffectId || rec.CommandBindingSHA256 != binding {
		return nil, ErrControlledRejected
	}
	// Replaying a finished receipt needs no online check, but the payload must still match the original digest.
	digests, err := adapter.ComputeDigestBinding(adapter.CommandInput{SessionID: cmd.SessionId, EffectID: req.EffectId,
		CapabilityID: req.CapabilityId, Recipient: cmd.Recipient, ParamsJSON: cmd.GetJson().GetParamsJson(), Projection: cmd.GetJson().GetSafetyProjection()})
	if err != nil || digests.ParamsSHA256 != req.ParamsSha256 || digests.ProjectionSHA256 != cmd.ProjectionSha256 {
		return nil, ErrControlledRejected
	}
	return proto.CloneOf(rec.Result), nil
}
