package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

type InteractionOpenRequest struct {
	EffectID, InteractionID, Kind string
	Version                       uint64
	ResponderScope                []string
	Deadline                      time.Time
	PayloadRef                    string
}

type InteractionResponse struct {
	EffectID, InteractionID, ResponseID, Responder, ResponseSHA256, ResponseRef string
	Version                                                                     uint64
	Provenance                                                                  v2.Provenance
	DataLabels                                                                  []string
}

// FindInteractionResponse 查询已落盘的同幂等键交互响应，供 HTTP 内联重试复用已有响应工件引用而不重复写入工件。
func (s *Service) FindInteractionResponse(ctx context.Context, sid, interactionID, responseID, responseSHA256 string) (InteractionResponse, bool, error) {
	index := s.interactionIndex()
	if s == nil || index == nil || s.Store == nil || s.Store.Log == nil {
		return InteractionResponse{}, false, nil
	}
	st, err := s.Load(ctx, sid)
	if err != nil {
		return InteractionResponse{}, false, err
	}
	indexed, err := index.Lookup(ctx, sid, interactionID, st.Seq)
	if err != nil {
		if errors.Is(err, interaction.ErrNotReady) {
			return InteractionResponse{}, false, nil
		}
		return InteractionResponse{}, false, err
	}
	if indexed.RespondedSeq == 0 || indexed.ResponseID != responseID || indexed.ResponseDigest != responseSHA256 {
		return InteractionResponse{}, false, nil
	}
	prior, err := readInteractionEvent(ctx, s.Store.Log, sid, indexed.RespondedSeq)
	if err != nil {
		return InteractionResponse{}, false, err
	}
	r := prior.GetInteractionResponded()
	if r == nil {
		return InteractionResponse{}, false, nil
	}
	return InteractionResponse{
		EffectID:       r.GetInteractionId(),
		InteractionID:  r.GetInteractionId(),
		ResponseID:     r.GetResponseId(),
		Responder:      r.GetResponder(),
		ResponseSHA256: r.GetResponseSha256(),
		ResponseRef:    r.GetResponseRef(),
		Version:        r.GetVersion(),
	}, true, nil
}

// OpenInteraction 将端侧可见的开启事件与开始派发的账本记录原子提交。
func (s *Service) OpenInteraction(ctx context.Context, sid string, req InteractionOpenRequest) (err error) {
	defer func() { err = interactionEffectError(err) }()
	if req.EffectID == "" || req.Version == 0 || (req.InteractionID != "" && req.InteractionID != req.EffectID) {
		return ErrInvalid
	}
	var deadline *timestamppb.Timestamp
	if !req.Deadline.IsZero() {
		deadline = timestamppb.New(req.Deadline)
		if err := deadline.CheckValid(); err != nil {
			return ErrInvalid
		}
	}
	if err := s.checkExecutionDeletion(ctx, sid); err != nil {
		return err
	}
	key := effect.Key{SessionID: sid, EffectID: req.EffectID}
	if isBudgetedEffect(req.EffectID) {
		if _, err := s.checkEffectBudgetForDispatch(ctx, key); err != nil {
			return err
		}
	}
	if s.Effects == nil {
		return ErrExecutionConfiguration
	}
	row, err := s.Effects.Get(ctx, key)
	if err != nil {
		return err
	}
	command := effect.ApprovalInput{}
	if req.PayloadRef != "" {
		if err := s.checkExecutionArtifact(ctx, sid, req.PayloadRef); err != nil {
			return err
		}
		command.Projection = &v2.SafetyProjection{ArtifactRefs: []string{req.PayloadRef}}
	}
	var proofPtr *effect.ApprovalProof
	if row.ApprovalProofID != "" {
		p := ApprovalProofFromEffect(row)
		proofPtr = &p
	}
	checkedAt, err := s.checkEffectDisclosure(ctx, key, row.AdapterID, command, proofPtr)
	if err != nil {
		return err
	}
	span := s.Tracer.Start(tracing.InteractionOpen, tracing.Session(sid), tracing.EffectID(req.EffectID))
	defer func() { span.End(model.TraceOutcome(err)) }()
	return s.updateInteraction(ctx, sid, key.EffectID, func(ctx context.Context, stores ExecutionStores, st *session.State, indexed interaction.Row) (session.Decision, error) {
		track, ok := st.EffectStates.Lookup(key.EffectID)
		if st.Closed != nil || indexed.OpenedSeq != 0 || track.Dispatched || st.Seq != checkedAt {
			return session.Decision{}, ErrConflict
		}
		if !ok {
			return session.Decision{}, ErrNotFound
		}
		if track.CancelDisposition != v2.CancelDisposition_CANCEL_DISPOSITION_NONE {
			return session.Decision{}, ErrConflict
		}
		row, err := interactionEffect(ctx, stores, st, key)
		if err != nil {
			return session.Decision{}, err
		}
		exec := st.Executions.Get(row.ExecID)
		setExecutionTrace(span, exec)
		if exec != nil && !executionSourceRunOpen(st, exec) {
			return session.Decision{}, ErrConflict
		}
		reconcileAt := row.ReconcileUntil
		if deadline != nil {
			if !req.Deadline.After(stores.Store.Clock.Now()) || req.Deadline.After(row.ReconcileUntil) {
				return session.Decision{}, ErrInvalid
			}
			reconcileAt = req.Deadline
		}
		if req.PayloadRef != "" {
			if err := s.checkExecutionArtifact(ctx, sid, req.PayloadRef); err != nil {
				return session.Decision{}, err
			}
		}
		var verified effect.VerifiedApproval
		if row.ApprovalProofID != "" {
			cmd, cmdErr := ApprovalInputFromEffect(st, row)
			if cmdErr != nil {
				return session.Decision{}, cmdErr
			}
			verified, err = s.authorizeEffectDispatch(ctx, stores.Effects, row, cmd, ApprovalProofFromEffect(row))
			if err != nil {
				return session.Decision{}, err
			}
		}
		row, err = stores.Effects.MarkDispatchStarted(ctx, key, effect.Dispatch{Proof: verified, ReconcileAt: reconcileAt})
		if err != nil {
			return session.Decision{}, err
		}
		if row.DeliveryNo < 0 || row.DispatchEpoch < 0 {
			return session.Decision{}, effect.ErrInvalid
		}
		return session.Decision{Events: []*v2.Event{
			{Envelope: executionEnvelope(st, exec), Payload: &v2.Event_EffectDispatched{EffectDispatched: &v2.EffectDispatched{
				EffectId: row.EffectID, AdapterId: row.AdapterID, CapabilityVersion: row.CapabilityVersion,
				DeliveryNo: uint64(row.DeliveryNo), DispatchEpoch: uint64(row.DispatchEpoch),
				ParamsSha256: row.ParamsSHA256, ApprovalProofId: row.ApprovalProofID, Recipient: row.Recipient,
			}}},
			{Envelope: executionEnvelope(st, exec), Payload: &v2.Event_InteractionOpened{InteractionOpened: &v2.InteractionOpened{
				InteractionId: key.EffectID, ExecId: row.ExecID, Kind: req.Kind, Version: req.Version,
				ResponderScope: slices.Clone(req.ResponderScope), Deadline: deadline, PayloadRef: req.PayloadRef,
			}}},
		}}, nil
	})
}

// RespondInteraction 只允许首个有效设备响应完成效果，随后用日志核对重放。
func (s *Service) RespondInteraction(ctx context.Context, sid string, resp InteractionResponse) (err error) {
	defer func() { err = interactionEffectError(err) }()
	digest, digestErr := hex.DecodeString(resp.ResponseSHA256)
	if resp.EffectID == "" || resp.ResponseID == "" || resp.Responder == "" || resp.Version == 0 ||
		(resp.InteractionID != "" && resp.InteractionID != resp.EffectID) ||
		digestErr != nil || len(digest) != sha256.Size || hex.EncodeToString(digest) != resp.ResponseSHA256 {
		return ErrInvalid
	}
	if _, ok := v2.Provenance_name[int32(resp.Provenance)]; !ok {
		return policy.ErrDenied
	}
	labels, err := policy.NormalizeLabels(resp.DataLabels)
	if err != nil {
		return err
	}
	if err := s.checkExecutionDeletion(ctx, sid); err != nil {
		return err
	}
	key := effect.Key{SessionID: sid, EffectID: resp.EffectID}
	span := s.Tracer.Start(tracing.InteractionRespond, tracing.Session(sid), tracing.EffectID(resp.EffectID))
	defer func() { span.End(model.TraceOutcome(err)) }()
	var budget effectSettlement
	err = s.updateInteraction(ctx, sid, key.EffectID, func(ctx context.Context, stores ExecutionStores, st *session.State, indexed interaction.Row) (session.Decision, error) {
		budget = effectSettlement{}
		if st.Closed != nil && indexed.RespondedSeq == 0 {
			return session.Decision{}, ErrConflict
		}
		row, err := interactionEffect(ctx, stores, st, key)
		if err != nil {
			return session.Decision{}, err
		}
		user := st.Created.GetEndUser()
		userDevice := user != "" && (resp.Responder == user || strings.HasPrefix(resp.Responder, user+"/"))
		if !userDevice && resp.Responder != row.Recipient {
			return session.Decision{}, policy.ErrDenied
		}
		provenance := resp.Provenance
		if provenance == v2.Provenance_PROVENANCE_UNSPECIFIED {
			provenance = v2.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED
			if userDevice {
				provenance = v2.Provenance_PROVENANCE_USER_DIRECT
			}
		}
		if !userDevice && !policy.ExternalProvenance(provenance) {
			return session.Decision{}, policy.ErrDenied
		}
		exec := st.Executions.Get(row.ExecID)
		setExecutionTrace(span, exec)
		response := &v2.InteractionResponded{InteractionId: key.EffectID, Version: resp.Version,
			ResponseId: resp.ResponseID, Responder: resp.Responder, ResponseSha256: resp.ResponseSHA256, ResponseRef: resp.ResponseRef}
		if indexed.OpenedSeq == 0 || indexed.ExecID != row.ExecID {
			return session.Decision{}, ErrConflict
		}
		if scope := indexed.ResponderScope; len(scope) > 0 &&
			!slices.Contains(scope, resp.Responder) && (!userDevice || !slices.Contains(scope, user)) {
			return session.Decision{}, policy.ErrDenied
		}
		if indexed.RespondedSeq != 0 {
			if indexed.ResponseDigest != resp.ResponseSHA256 || indexed.ResponseID != resp.ResponseID {
				return session.Decision{}, ErrConflict
			}
			prior, err := readInteractionEvent(ctx, stores.Store.Log, sid, indexed.RespondedSeq)
			if err != nil {
				return session.Decision{}, err
			}
			if !proto.Equal(prior.GetInteractionResponded(), response) ||
				!interactionResponseTaintMatches(prior.GetEnvelope(), provenance, labels) {
				return session.Decision{}, ErrConflict
			}
			return session.Decision{}, budget.capture(st, row)
		}
		track, ok := st.EffectStates.Lookup(key.EffectID)
		if !ok || !track.Dispatched ||
			track.CancelDisposition != v2.CancelDisposition_CANCEL_DISPOSITION_NONE ||
			track.OutcomeKnowledge != v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING ||
			indexed.InvalidatedSeq != 0 || st.SupersededExecs[indexed.ExecID] || indexed.Version != resp.Version {
			return session.Decision{}, ErrConflict
		}
		if resp.ResponseRef != "" {
			meta, err := s.executionArtifact(ctx, sid, resp.ResponseRef)
			if err != nil {
				return session.Decision{}, err
			}
			if meta.SHA256 != resp.ResponseSHA256 {
				return session.Decision{}, ErrInvalid
			}
		}
		deadline := indexed.Deadline
		if deadline.IsZero() {
			deadline = row.ReconcileUntil
		}
		if !stores.Store.Clock.Now().Before(deadline) {
			return session.Decision{}, ErrConflict
		}
		row, inserted, err := stores.Effects.RecordEvidence(ctx, effect.Evidence{
			Key: key, ReceiverReceiptID: resp.ResponseID, AdapterID: row.AdapterID, Recipient: row.Recipient,
			ParamsSHA256: row.ParamsSHA256, DispatchEpoch: row.DispatchEpoch, Outcome: effect.Succeeded, EvidenceRef: resp.ResponseRef,
		})
		if err != nil {
			return session.Decision{}, err
		}
		if !inserted || row.OutcomeKnowledge != effect.Succeeded || row.CancelDisposition != effect.CancelNone {
			return session.Decision{}, ErrConflict
		}
		if err := budget.capture(st, row); err != nil {
			return session.Decision{}, err
		}
		var envelope *v2.EventEnvelope
		if len(labels) > 0 || provenance != v2.Provenance_PROVENANCE_USER_DIRECT {
			envelope = executionEnvelope(st, exec)
			declared := session.TaintEnvelope(st, policy.DeclareConsentLabels(labels, st.Created.GetBusinessLine()))
			envelope.Provenance, envelope.DataLabels, envelope.Mandatory = provenance, declared.DataLabels, declared.Mandatory
		}
		if row.DispatchEpoch < 0 {
			return session.Decision{}, effect.ErrInvalid
		}
		return session.Decision{Wake: true, Events: []*v2.Event{
			{Envelope: envelope, Payload: &v2.Event_InteractionResponded{InteractionResponded: response}},
			{Envelope: executionEnvelope(st, exec), Payload: &v2.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v2.EffectEvidenceRecorded{
				EffectId: key.EffectID, FactId: resp.ResponseID, ReceiverReceiptId: resp.ResponseID,
				DispatchEpoch: uint64(row.DispatchEpoch), OutcomeKnowledge: v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
				CancelDisposition: v2.CancelDisposition_CANCEL_DISPOSITION_NONE, EvidenceRef: resp.ResponseRef,
			}}},
		}}, nil
	})
	return s.settleEvidence(ctx, &budget, nil, err)
}

func interactionEffectError(err error) error {
	if errors.Is(err, effect.ErrNotFound) {
		return errors.Join(ErrNotFound, err)
	}
	return err
}

func interactionResponseTaintMatches(prior *v2.EventEnvelope, provenance v2.Provenance, labels []string) bool {
	// 用户直源且无标签的旧事件省略信封。执行代次属于派发上下文。
	priorProvenance := prior.GetProvenance()
	if prior == nil {
		priorProvenance = v2.Provenance_PROVENANCE_USER_DIRECT
	}
	priorLabels, err := policy.NormalizeLabels(prior.GetDataLabels())
	return err == nil && priorProvenance == provenance && slices.Equal(priorLabels, labels)
}

func isInteractionEffect(st *session.State, id string) bool {
	var binding disclosureBinding
	return json.Unmarshal(st.EffectStates.Get(id).Disclosure, &binding) == nil && binding.Kind == v2.EffectKind_EFFECT_KIND_INTERACTION
}

func interactionEffect(ctx context.Context, stores ExecutionStores, st *session.State, key effect.Key) (effect.Effect, error) {
	row, err := stores.Effects.Get(ctx, key)
	if err != nil {
		return effect.Effect{}, err
	}
	if row.Key != key || st.Executions.Get(row.ExecID) == nil {
		return effect.Effect{}, ErrExecutionConfiguration
	}
	if !isInteractionEffect(st, key.EffectID) {
		return effect.Effect{}, ErrInvalid
	}
	return row, nil
}
