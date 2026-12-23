package a2a

import (
	"context"

	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
)

// RecordObservations 以 L0 已派发的效果绑定回执。受理、终态、取消证明分别入账，
// 失败时可重放整批，账本按回执 ID 去重。
func RecordObservations(ctx context.Context, row effect.Effect, observations []Observation, record func(context.Context, effect.Evidence) error) error {
	if row.AdapterID != AdapterID || record == nil {
		return effect.ErrInvalid
	}
	for _, item := range observations {
		ev, err := item.bind(row)
		if err != nil {
			return err
		}
		if err := record(ctx, *ev); err != nil {
			return err
		}
	}
	return nil
}

func (item Observation) bind(row effect.Effect) (*effect.Evidence, error) {
	evidence := item.Evidence
	var outcome effect.OutcomeKnowledge
	switch evidence.GetOutcomeKnowledge() {
	case v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING:
		outcome = effect.Pending
	case v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED:
		outcome = effect.Succeeded
	case v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED:
		outcome = effect.FailedConfirmed
	case v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN:
		outcome = effect.Unknown
	default:
		return nil, effect.ErrInvalid
	}
	return &effect.Evidence{
		Key: row.Key, AdapterID: row.AdapterID, Recipient: row.Recipient, ParamsSHA256: row.ParamsSHA256,
		DispatchEpoch: row.DispatchEpoch, ReceiverReceiptID: evidence.GetReceiverReceiptId(),
		EvidenceRef: evidence.GetEvidenceRef(), Outcome: outcome,
		CancellationVerified: evidence.GetCancelDisposition() == v2.CancelDisposition_CANCEL_DISPOSITION_CANCELLATION_ACKNOWLEDGED,
	}, nil
}

type Receiver interface {
	DispatchObservations(context.Context, *v2.DispatchRequest) ([]Observation, error)
	ReconcileObservations(context.Context, *v2.ReconcileRequest) ([]Observation, error)
	CancelObservations(context.Context, *v2.CancelEffectRequest) ([]Observation, error)
}

// EffectClient 由 L0 装配。首笔派发可把 Send 交给 Service.DispatchEffect，对账器使用本客户端。
// 重投所需的原命令与批准由 L0 提供，适配器私有库无权读取。
type EffectClient struct {
	Receiver       Receiver
	RecordEvidence func(context.Context, effect.Evidence) error
	RestoreCommand func(context.Context, effect.Effect) (effect.ApprovalInput, effect.ApprovalProof, error)
}

var _ effect.AdapterClient = EffectClient{}

func (c EffectClient) Send(ctx context.Context, row effect.Effect, command effect.ApprovalInput, proof effect.ApprovalProof) (*effect.Evidence, error) {
	if c.Receiver == nil || row.AdapterID != AdapterID || row.DispatchStage != effect.DispatchStarted {
		return nil, effect.ErrInvalid
	}
	deadline := row.ReconcileUntil
	if row.DeliveryNo > 1 {
		deadline = row.RetryDeadline()
	}
	out, err := c.Receiver.DispatchObservations(WithCommand(ctx, command), &v2.DispatchRequest{
		EffectId: row.EffectID, CapabilityId: row.CapabilityID, CapabilityVersion: row.CapabilityVersion,
		CapabilityProof: proof.Token, ParamsSha256: row.ParamsSHA256, Deadline: timestamppb.New(deadline),
		DeliveryNo: uint64(row.DeliveryNo), DispatchEpoch: uint64(row.DispatchEpoch),
	})
	return c.evidence(ctx, row, out, err)
}

func (c EffectClient) Dispatch(ctx context.Context, row effect.Effect) (*effect.Evidence, error) {
	if c.RestoreCommand == nil {
		return nil, effect.ErrInvalid
	}
	command, proof, err := c.RestoreCommand(ctx, row)
	if err != nil {
		return nil, err
	}
	return c.Send(ctx, row, command, proof)
}

func (c EffectClient) Reconcile(ctx context.Context, row effect.Effect) (*effect.Evidence, error) {
	if c.Receiver == nil || row.AdapterID != AdapterID || row.DispatchStage != effect.DispatchStarted {
		return nil, effect.ErrInvalid
	}
	out, err := c.Receiver.ReconcileObservations(ctx, &v2.ReconcileRequest{
		EffectId: row.EffectID, CapabilityId: row.CapabilityID, CapabilityVersion: row.CapabilityVersion,
		DispatchEpoch: uint64(row.DispatchEpoch),
	})
	return c.evidence(ctx, row, out, err)
}

func (c EffectClient) Cancel(ctx context.Context, row effect.Effect) (*effect.Evidence, error) {
	if c.Receiver == nil || row.AdapterID != AdapterID || row.DispatchStage != effect.DispatchStarted {
		return nil, effect.ErrInvalid
	}
	out, err := c.Receiver.CancelObservations(ctx, &v2.CancelEffectRequest{
		EffectId: row.EffectID, CapabilityId: row.CapabilityID, CapabilityVersion: row.CapabilityVersion,
		DispatchEpoch: uint64(row.DispatchEpoch),
	})
	return c.evidence(ctx, row, out, err)
}

func (c EffectClient) evidence(ctx context.Context, row effect.Effect, observations []Observation, err error) (*effect.Evidence, error) {
	if err != nil || len(observations) == 0 {
		return nil, err
	}
	// 最后一条交给现有派发入口或对账器，先提交同一响应中的独立回执。
	if len(observations) > 1 {
		if err := RecordObservations(ctx, row, observations[:len(observations)-1], c.RecordEvidence); err != nil {
			return nil, err
		}
	}
	return observations[len(observations)-1].bind(row)
}
