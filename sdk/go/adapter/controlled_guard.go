package adapter

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// ErrExecutionDenied indicates a missing, negative or inconsistent online authorization.
var ErrExecutionDenied = errors.New("adapter: execution denied by authority")

// DefaultMaxCheckWindow bounds the time to start after an online authorization.
const DefaultMaxCheckWindow = 2 * time.Second

// ExecutionChecker contacts the authenticated authority to consume one delivery.
type ExecutionChecker interface {
	CheckExecution(ctx context.Context, req *v1.ExecutionCheckRequest) (*v1.ExecutionCheckResponse, error)
}

// ControlledExpectation supplies trusted receiver configuration independent of the envelope.
// PolicyVersion, ExpectedOperation, ExpectedRecipient and AllowedBusinessLines are optional filters.
type ControlledExpectation struct {
	Domain, Audience, AdapterID, ReceiverID             string
	PolicyVersion, ExpectedOperation, ExpectedRecipient string
	AllowedBusinessLines                                []string
	Spec                                                *v1.AdapterCapabilitySpec
	RequireApproval                                     bool
	RequestID                                           string
}

// ControlledDecision permits starting this delivery strictly before ValidUntil.
// Replay requires reusing the keyed effect record, never repeating the side effect.
type ControlledDecision struct {
	Replay                    bool
	ExecutionJTI, ApprovalJTI string
	RevocationEpoch           uint64
	ValidUntil                time.Time
}

func hasUnknownFields(messages ...proto.Message) bool {
	for _, m := range messages {
		if m != nil && m.ProtoReflect().IsValid() && len(m.ProtoReflect().GetUnknown()) != 0 {
			return true
		}
	}
	return false
}

func (e ControlledExpectation) binding(d *v1.ControlledDispatch) (ExecutionProofBinding, error) {
	r, c, a := d.Request, d.Command, d.Authorization
	spec := e.Spec
	if !validText(e.Domain, e.Audience, e.AdapterID, e.ReceiverID) || spec == nil ||
		hasUnknownFields(d, r, r.Deadline, c, c.GetJson(), c.GetJson().GetSafetyProjection(),
			c.GetPrepared(), c.GetPrepared().GetSafetyProjection(), a, a.GetApproved(), a.GetExempt(), spec) ||
		e.AdapterID != c.AdapterId || e.ReceiverID != c.ReceiverId ||
		spec.CapabilityId != r.CapabilityId || spec.CapabilityVersion != r.CapabilityVersion ||
		spec.CanonicalizerVersion != c.CanonicalizerVersion || !validIdempotencyMode(spec.IdempotencyMode) ||
		spec.RequiresPrepare != (c.GetPrepared() != nil) ||
		(e.PolicyVersion != "" && e.PolicyVersion != c.PolicyVersion) ||
		(e.ExpectedOperation != "" && e.ExpectedOperation != c.Operation) ||
		(e.ExpectedRecipient != "" && e.ExpectedRecipient != c.Recipient) ||
		(len(e.AllowedBusinessLines) > 0 && !slices.Contains(e.AllowedBusinessLines, c.BusinessLine)) ||
		(e.RequireApproval && a.GetApproved() == nil) {
		return ExecutionProofBinding{}, ErrInvalidToken
	}
	digests, err := ComputeDigestBinding(CommandInput{
		SessionID: c.SessionId, EffectID: r.EffectId, CapabilityID: r.CapabilityId, Recipient: c.Recipient,
		RequiresPrepare: spec.RequiresPrepare, Prepared: c.GetPrepared(),
		ParamsJSON: c.GetJson().GetParamsJson(), Projection: c.GetJson().GetSafetyProjection(),
	})
	if err != nil {
		return ExecutionProofBinding{}, err
	}
	if digests.ParamsSHA256 != r.ParamsSha256 || digests.ProjectionSHA256 != c.ProjectionSha256 {
		return ExecutionProofBinding{}, ErrInvalidBinding
	}
	labels, err := ComputeDataLabelsSHA256(c.DataLabels)
	if err != nil {
		return ExecutionProofBinding{}, err
	}
	return ExecutionProofBinding{
		ProtocolVersion: d.ProtocolVersion, Audience: e.Audience, BusinessLine: c.BusinessLine, EndUser: c.EndUser,
		SessionID: c.SessionId, ExecID: c.ExecId, EffectID: r.EffectId, AdapterID: c.AdapterId, ReceiverID: c.ReceiverId,
		Recipient: c.Recipient, Resource: c.Resource, Operation: c.Operation, CapabilityID: r.CapabilityId,
		CapabilityVersion: r.CapabilityVersion, CanonicalizerVersion: c.CanonicalizerVersion,
		ParamsSHA256: digests.ParamsSHA256, ProjectionSHA256: digests.ProjectionSHA256,
		PolicyVersion: c.PolicyVersion, DataLabelsSHA256: labels, DispatchEpoch: r.DispatchEpoch,
		DeliveryNo: r.DeliveryNo, SessionSeq: c.SessionSeq, RevocationEpoch: a.RevocationEpoch,
		Deadline: r.Deadline.AsTime(), ApprovalRequired: a.GetApproved() != nil,
	}, nil
}

// AuthorizeControlled checks both proof layers and consumes the delivery online before
// making any local replay claims. Callers must use the strict v2 envelope decoders.
// When Deduper is nil, callers must deduplicate by effect_id in their own durable ledger
// rather than relying on ControlledDecision.Replay.
func (g ProofGuard) AuthorizeControlled(ctx context.Context, dispatch *v1.ControlledDispatch, expected ControlledExpectation) (ControlledDecision, error) {
	if err := v1.ValidateControlledDispatch(dispatch); err != nil {
		return ControlledDecision{}, ErrInvalidToken
	}
	b, err := expected.binding(dispatch)
	if err != nil {
		return ControlledDecision{}, err
	}
	now := g.Now
	if now == nil {
		now = time.Now
	}
	if ctx.Err() != nil || !now().Before(b.Deadline) {
		return ControlledDecision{}, ErrDispatchDeadline
	}
	if g.Checker == nil || g.MaxCheckWindow < 0 {
		return ControlledDecision{}, ErrExecutionDenied
	}
	verifier := g.ExecutionVerifier
	if verifier == nil {
		verifier, _ = g.Verifier.(ExecutionProofVerifier)
	}
	if verifier == nil {
		return ControlledDecision{}, ErrInvalidToken
	}

	a := dispatch.Authorization
	var approval TokenLifetime
	if approved := a.GetApproved(); approved != nil {
		if g.Verifier == nil {
			return ControlledDecision{}, ErrInvalidToken
		}
		approval, err = g.Verifier.VerifyApprovalProof(approved.ApprovalProof, expected.Domain, ApprovalProofBinding{
			Audience: b.Audience, EffectID: b.EffectID, CapabilityVersion: b.CapabilityVersion, Resource: b.Resource,
			ParamsSHA256: b.ParamsSHA256, ProjectionSHA256: b.ProjectionSHA256, Approver: approved.Approver, RevocationEpoch: b.RevocationEpoch,
		})
		if err != nil {
			return ControlledDecision{}, err
		}
		if !now().Before(approval.ExpiresAt) {
			return ControlledDecision{}, ErrApprovalExpired
		}
		b.ApprovalJTI = approval.JTI
	}
	if !b.valid() {
		return ControlledDecision{}, ErrInvalidToken
	}
	exec, err := verifier.VerifyExecutionProof(a.ExecutionProof, expected.Domain, b)
	if err != nil {
		return ControlledDecision{}, err
	}
	if !validText(exec.JTI) || exec.ExpiresAt.After(b.Deadline) || (b.ApprovalRequired && exec.ExpiresAt.After(approval.ExpiresAt)) {
		return ControlledDecision{}, ErrInvalidToken
	}
	if ctx.Err() != nil || !now().Before(exec.ExpiresAt) {
		return ControlledDecision{}, ErrDispatchDeadline
	}

	requestID := expected.RequestID
	if requestID == "" {
		requestID = "chk:" + b.EffectID + ":" + strconv.FormatUint(b.DeliveryNo, 10)
	}
	resp, err := g.Checker.CheckExecution(ctx, &v1.ExecutionCheckRequest{
		RequestId: requestID, SessionId: b.SessionID, EffectId: b.EffectID, DispatchEpoch: b.DispatchEpoch,
		DeliveryNo: b.DeliveryNo, ExecutionProof: a.ExecutionProof,
	})
	if err != nil {
		return ControlledDecision{}, err
	}
	checkedAt := now()
	if resp == nil || resp.RequestId != requestID || !resp.Authorized || resp.RejectionCode != "" ||
		resp.RevocationEpoch != b.RevocationEpoch || resp.ValidUntil.CheckValid() != nil ||
		hasUnknownFields(resp, resp.ValidUntil) || !checkedAt.Before(resp.ValidUntil.AsTime()) {
		return ControlledDecision{}, ErrExecutionDenied
	}
	window := g.MaxCheckWindow
	if window == 0 {
		window = DefaultMaxCheckWindow
	}
	// Execution permission is already bounded by the command and original approval deadlines; online verification can only shorten the window.
	until := exec.ExpiresAt
	for _, limit := range []time.Time{resp.ValidUntil.AsTime(), checkedAt.Add(window)} {
		if limit.Before(until) {
			until = limit
		}
	}
	if ctx.Err() != nil || !checkedAt.Before(until) {
		return ControlledDecision{}, ErrDispatchDeadline
	}
	decision := ControlledDecision{ExecutionJTI: exec.JTI, ApprovalJTI: b.ApprovalJTI, RevocationEpoch: b.RevocationEpoch, ValidUntil: until}
	if g.Deduper != nil {
		// Claim the single-delivery exec.JTI before approval.JTI; if approval.JTI conflicts,
		// online CheckExecution already consumed this delivery_no, so a leftover exec.JTI will not block a legitimate new delivery.
		replay, err := g.Deduper.Claim(ctx, b.EffectID, exec.JTI, v1.IdempotencyMode_IDEMPOTENCY_MODE_NONE)
		if err != nil {
			return ControlledDecision{}, err
		}
		if replay {
			return ControlledDecision{}, ErrReplayConflict
		}
		if b.ApprovalRequired {
			decision.Replay, err = g.Deduper.Claim(ctx, b.EffectID, b.ApprovalJTI, expected.Spec.GetIdempotencyMode())
			if err != nil {
				return ControlledDecision{}, err
			}
		} else if expected.Spec.GetIdempotencyMode() == v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY {
			decision.Replay, err = g.Deduper.Claim(ctx, b.EffectID, "effect:"+b.SessionID+":"+b.EffectID, v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY)
			if err != nil {
				return ControlledDecision{}, err
			}
		}
	}
	if ctx.Err() != nil || !now().Before(until) {
		return ControlledDecision{}, ErrDispatchDeadline
	}
	return decision, nil
}
