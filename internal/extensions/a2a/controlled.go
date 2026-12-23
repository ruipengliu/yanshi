package a2a

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

type ControlledConfig struct {
	Verifier          adapter.ProofVerifier
	ExecutionVerifier adapter.ExecutionProofVerifier
	Checker           adapter.ExecutionChecker
	MaxCheckWindow    time.Duration
}

type Descriptor struct {
	AdapterID     string                    `json:"adapter_id"`
	ReceiverID    string                    `json:"receiver_id"`
	Recipient     string                    `json:"recipient"`
	Resource      string                    `json:"resource"`
	BusinessLines []string                  `json:"business_lines,omitempty"`
	Spec          *v2.AdapterCapabilitySpec `json:"spec"`
}

func (a *Adapter) Descriptors(ctx context.Context) ([]Descriptor, error) {
	specs, err := a.Specs(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]Descriptor, 0, len(specs))
	for _, spec := range specs {
		p := a.peers[capabilityKey{spec.CapabilityId, spec.CapabilityVersion}]
		out = append(out, Descriptor{AdapterID: AdapterID, ReceiverID: p.ReceiverID, Recipient: p.Recipient,
			Resource: p.Resource, BusinessLines: slices.Clone(p.BusinessLines), Spec: spec})
	}
	return out, nil
}

func (a *Adapter) DispatchControlledObservations(ctx context.Context, d *v2.ControlledDispatch) ([]Observation, error) {
	if v2.ValidateControlledDispatch(d) != nil || d.Command.GetJson() == nil {
		metrics.RecordControlledRejection("a2a", "binding_mismatch")
		return nil, effect.ErrInvalid
	}
	req, cmd := d.Request, d.Command
	p, ok := a.peers[capabilityKey{req.CapabilityId, req.CapabilityVersion}]
	if !ok || cmd.AdapterId != AdapterID || cmd.ReceiverId != p.ReceiverID || cmd.Recipient != p.Recipient ||
		cmd.Resource != p.Resource || req.DeliveryNo == 0 || req.DispatchEpoch == 0 ||
		len(p.BusinessLines) > 0 && !slices.Contains(p.BusinessLines, cmd.BusinessLine) {
		metrics.RecordControlledRejection("a2a", "binding_mismatch")
		return nil, adapter.ErrInvalidBinding
	}
	_, canonical, projection, err := project(cmd.GetJson().GetParamsJson(), p.Recipient)
	if err != nil || !proto.Equal(projection, cmd.GetJson().GetSafetyProjection()) {
		metrics.RecordControlledRejection("a2a", "binding_mismatch")
		return nil, adapter.ErrInvalidBinding
	}

	// L0 原子消费投递序号。私有表每个效果只认领审批 JTI，不能同时认领执行 JTI。
	guard := adapter.ProofGuard{Now: a.clock.Now, Verifier: a.verifier, ExecutionVerifier: a.execVerifier,
		Checker: a.checker, MaxCheckWindow: a.maxCheckWindow, Deduper: nil}
	decision, err := guard.AuthorizeControlled(ctx, d, adapter.ControlledExpectation{
		Domain: cmd.BusinessLine, Audience: AdapterID, AdapterID: AdapterID, ReceiverID: p.ReceiverID,
		ExpectedRecipient: p.Recipient, AllowedBusinessLines: p.BusinessLines, Spec: p.Spec, RequireApproval: true,
	})
	if err != nil {
		reason := "denied"
		switch {
		case errors.Is(err, adapter.ErrApprovalExpired), errors.Is(err, adapter.ErrExecutionExpired), errors.Is(err, adapter.ErrDispatchDeadline):
			reason = "expired"
		case errors.Is(err, adapter.ErrInvalidBinding):
			reason = "binding_mismatch"
		case errors.Is(err, adapter.ErrInvalidToken):
			reason = "invalid_proof"
		}
		metrics.RecordControlledRejection("a2a", reason)
		return nil, err
	}
	claim := &deliveryClaim{a: a, peer: p, delivery: req.DeliveryNo, deadline: req.Deadline.AsTime()}
	if _, err := claim.Claim(ctx, req.EffectId, decision.ApprovalJTI, p.Spec.GetIdempotencyMode()); err != nil {
		switch {
		case errors.Is(err, adapter.ErrReplayConflict):
			metrics.RecordControlledRejection("a2a", "replay")
		case errors.Is(err, adapter.ErrDispatchDeadline):
			metrics.RecordControlledRejection("a2a", "expired")
		}
		return nil, err
	}
	if !a.clock.Now().Before(decision.ValidUntil) {
		metrics.RecordControlledRejection("a2a", "expired")
		return nil, adapter.ErrExecutionDenied
	}
	remaining := claim.deadline.Sub(a.clock.Now())
	if remaining <= 0 {
		metrics.RecordControlledRejection("a2a", "expired")
		return nil, adapter.ErrDispatchDeadline
	}
	callCtx, cancel := context.WithTimeout(ctx, remaining)
	defer cancel()
	response, err := p.rpc(callCtx, a.http, req.EffectId+"/"+strconv.FormatUint(req.DeliveryNo, 10), "message/send", map[string]any{
		"message": message{Kind: "message", Role: "user", MessageID: req.EffectId,
			Parts: []part{{Kind: "text", Text: string(canonical)}}},
		"configuration": map[string]bool{"blocking": false},
		"metadata":      map[string]receiptMetadata{receiptProfile: {EffectID: req.EffectId, NotAfter: &claim.deadline}},
	})
	if err != nil {
		return nil, err
	}
	return a.observe(ctx, req.EffectId, response)
}
