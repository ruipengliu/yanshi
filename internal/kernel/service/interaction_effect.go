package service

import (
	"bytes"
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

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/transition"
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
	Provenance                                                                  v1.Provenance
	DataLabels                                                                  []string
}

// InteractionSubmission 只接收传输层可声明的响应内容，身份取自认证主体。
type InteractionSubmission struct {
	InteractionID, ResponseID, ResponseRef, ResponseSHA256 string
	Version                                                uint64
	Inline                                                 []byte
	DataLabels                                             []string
	LegacyVersion                                          bool
}

// SubmitInteractionResponse 在写入工件前统一校验归属、策略和交互版本。提交时事务内再次核对索引与证据。
func (s *Service) SubmitInteractionResponse(ctx context.Context, sid string, actor auth.Principal, req InteractionSubmission) (*v1.RespondInteractionResponse, error) {
	if s == nil || s.Effects == nil {
		return nil, ErrExecutionConfiguration
	}
	st, err := s.Load(ctx, sid)
	if err != nil {
		return nil, err
	}
	if !actor.Allows(st.Created.GetBusinessLine(), st.Created.GetEndUser()) {
		return nil, ErrNotFound
	}
	id := req.InteractionID
	if id == "" || req.ResponseID == "" || (req.Version == 0 && !req.LegacyVersion) {
		return nil, ErrInvalid
	}
	body := bytes.TrimSpace(req.Inline)
	if len(body) > 64<<10 {
		return nil, artifact.ErrTooLarge
	}
	if len(body) > 0 {
		if req.ResponseRef != "" || req.ResponseSHA256 != "" || !json.Valid(body) {
			return nil, ErrInvalid
		}
		req.ResponseSHA256 = sha256Hex(body)
	} else if req.ResponseRef == "" || req.ResponseSHA256 == "" {
		return nil, ErrInvalid
	}
	if err := s.CheckInputPolicy(ctx, st); err != nil {
		return nil, err
	}
	idx, err := s.lookupInteraction(ctx, st, id)
	if err != nil {
		return nil, err
	}
	if idx.OpenedSeq == 0 {
		return nil, ErrNotFound
	}
	// 无版本的旧帧只可回答首版，不能自动升级到新的交互。
	if req.Version == 0 && idx.Version == 1 {
		req.Version = idx.Version
	}
	if req.Version != idx.Version {
		return nil, ErrConflict
	}
	responder, source := actor.EndUser, v1.Provenance_PROVENANCE_USER_DIRECT
	if responder == "" {
		row, err := s.Effects.Get(ctx, effect.Key{SessionID: sid, EffectID: id})
		if err != nil {
			return nil, interactionEffectError(err)
		}
		responder, source = row.Recipient, v1.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED
	}
	if !responderAllowed(idx.ResponderScope, st.Created.GetEndUser(), responder) {
		return nil, policy.ErrDenied
	}
	if _, err := policy.NormalizeLabels(req.DataLabels); err != nil {
		return nil, err
	}
	if len(body) > 0 {
		if idx.RespondedSeq != 0 {
			if idx.ResponseID != req.ResponseID || idx.ResponseDigest != req.ResponseSHA256 {
				return nil, ErrConflict
			}
			prior, err := readInteractionEvent(ctx, s.Store, sid, idx.RespondedSeq)
			if err != nil {
				return nil, err
			}
			req.ResponseRef = prior.GetInteractionResponded().GetResponseRef()
			if req.ResponseRef == "" {
				return nil, ErrConflict
			}
		} else {
			if st.Closed != nil || idx.InvalidatedSeq != 0 || !interactionSourceOpen(st, idx.ExecID) || (!idx.Deadline.IsZero() && !s.Store.Clock.Now().Before(idx.Deadline)) {
				return nil, ErrConflict
			}
			if s.Artifacts == nil {
				return nil, artifact.ErrUnavailable
			}
			meta, err := s.Artifacts.PutImmutable(ctx, sid, "interaction.json", "application/json", body)
			if err != nil {
				return nil, err
			}
			req.ResponseRef = artifact.URI(meta.ID)
		}
	}
	err = s.RespondInteraction(ctx, sid, InteractionResponse{EffectID: id, InteractionID: id, Version: req.Version, ResponseID: req.ResponseID,
		Responder: responder, Provenance: source, ResponseRef: req.ResponseRef, ResponseSHA256: req.ResponseSHA256, DataLabels: req.DataLabels})
	if err != nil {
		return nil, err
	}
	return &v1.RespondInteractionResponse{InteractionId: id, ResponseId: req.ResponseID, ResponseRef: req.ResponseRef, ResponseSha256: req.ResponseSHA256}, nil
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
		command.Projection = &v1.SafetyProjection{ArtifactRefs: []string{req.PayloadRef}}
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
	defer func() { span.End(tracing.OutcomeFromError(err)) }()
	return s.updateInteraction(ctx, sid, key.EffectID, func(ctx context.Context, stores ExecutionStores, st *session.State, indexed interaction.Row) (session.Decision, error) {
		track, ok := st.EffectStates.Lookup(key.EffectID)
		if st.Closed != nil || indexed.OpenedSeq != 0 || track.Dispatched || st.Seq != checkedAt {
			return session.Decision{}, ErrConflict
		}
		if !ok {
			return session.Decision{}, ErrNotFound
		}
		if track.CancelDisposition != v1.CancelDisposition_CANCEL_DISPOSITION_NONE {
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
		event, err := dispatchEvent(transition.ExecutionEnvelope(st, exec), row)
		if err != nil {
			return session.Decision{}, err
		}
		return session.Decision{Events: []*v1.Event{event,
			{Envelope: transition.ExecutionEnvelope(st, exec), Payload: &v1.Event_InteractionOpened{InteractionOpened: &v1.InteractionOpened{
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
	if _, ok := v1.Provenance_name[int32(resp.Provenance)]; !ok {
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
	defer func() { span.End(tracing.OutcomeFromError(err)) }()
	return s.updateInteraction(ctx, sid, key.EffectID, func(ctx context.Context, stores ExecutionStores, st *session.State, indexed interaction.Row) (session.Decision, error) {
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
		if provenance == v1.Provenance_PROVENANCE_UNSPECIFIED {
			provenance = v1.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED
			if userDevice {
				provenance = v1.Provenance_PROVENANCE_USER_DIRECT
			}
		}
		if !userDevice && !policy.ExternalProvenance(provenance) {
			return session.Decision{}, policy.ErrDenied
		}
		exec := st.Executions.Get(row.ExecID)
		setExecutionTrace(span, exec)
		response := &v1.InteractionResponded{InteractionId: key.EffectID, Version: resp.Version,
			ResponseId: resp.ResponseID, Responder: resp.Responder, ResponseSha256: resp.ResponseSHA256, ResponseRef: resp.ResponseRef}
		if indexed.OpenedSeq == 0 || indexed.ExecID != row.ExecID {
			return session.Decision{}, ErrConflict
		}
		if !responderAllowed(indexed.ResponderScope, user, resp.Responder) {
			return session.Decision{}, policy.ErrDenied
		}
		if indexed.RespondedSeq != 0 {
			if indexed.ResponseDigest != resp.ResponseSHA256 || indexed.ResponseID != resp.ResponseID {
				return session.Decision{}, ErrConflict
			}
			prior, err := readInteractionEvent(ctx, stores.Store, sid, indexed.RespondedSeq)
			if err != nil {
				return session.Decision{}, err
			}
			if !proto.Equal(prior.GetInteractionResponded(), response) ||
				!interactionResponseTaintMatches(prior.GetEnvelope(), provenance, labels) {
				return session.Decision{}, ErrConflict
			}
			return session.Decision{}, nil
		}
		track, ok := st.EffectStates.Lookup(key.EffectID)
		if !ok || !track.Dispatched ||
			track.CancelDisposition != v1.CancelDisposition_CANCEL_DISPOSITION_NONE ||
			track.OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING ||
			indexed.InvalidatedSeq != 0 || !interactionSourceOpen(st, indexed.ExecID) || indexed.Version != resp.Version {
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
			ParamsSHA256: row.ParamsSHA256, DispatchEpoch: row.DispatchEpoch, Outcome: effect.Succeeded, EvidenceRef: resp.ResponseRef, EvidenceSHA256: resp.ResponseSHA256,
		})
		if err != nil {
			return session.Decision{}, err
		}
		if !inserted || row.OutcomeKnowledge != effect.Succeeded || row.CancelDisposition != effect.CancelNone {
			return session.Decision{}, ErrConflict
		}
		var envelope *v1.EventEnvelope
		if len(labels) > 0 || provenance != v1.Provenance_PROVENANCE_USER_DIRECT {
			envelope = transition.ExecutionEnvelope(st, exec)
			declared := session.TaintEnvelope(st, policy.TaintContext{Labels: labels})
			envelope.Provenance, envelope.DataLabels, envelope.Mandatory = provenance, declared.DataLabels, declared.Mandatory
		}
		if row.DispatchEpoch < 0 {
			return session.Decision{}, effect.ErrInvalid
		}
		return session.Decision{Wake: true, Events: []*v1.Event{
			{Envelope: envelope, Payload: &v1.Event_InteractionResponded{InteractionResponded: response}},
			{Envelope: transition.ExecutionEnvelope(st, exec), Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
				EffectId: key.EffectID, FactId: resp.ResponseID, ReceiverReceiptId: resp.ResponseID,
				DispatchEpoch: uint64(row.DispatchEpoch), OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
				CancelDisposition: v1.CancelDisposition_CANCEL_DISPOSITION_NONE, EvidenceRef: resp.ResponseRef, EvidenceSha256: resp.ResponseSHA256,
			}}},
		}}, nil
	})
}

func responderAllowed(scope []string, user, responder string) bool {
	return responder != "" && (len(scope) == 0 || slices.Contains(scope, responder) || (user != "" && strings.HasPrefix(responder, user+"/") && slices.Contains(scope, user)))
}

func interactionEffectError(err error) error {
	if errors.Is(err, effect.ErrNotFound) {
		return errors.Join(ErrNotFound, err)
	}
	return err
}

func interactionSourceOpen(st *session.State, execID string) bool {
	if st == nil {
		return false
	}
	if execID == "" {
		return true
	}
	if st.SupersededExecs[execID] {
		return false
	}
	if exec := st.Executions.Get(execID); exec != nil {
		return transition.ExecutionSourceRunOpen(st, exec)
	}
	return true
}

func interactionResponseTaintMatches(prior *v1.EventEnvelope, provenance v1.Provenance, labels []string) bool {
	// 用户直源且无标签的旧事件省略信封。执行代次属于派发上下文。
	priorProvenance := prior.GetProvenance()
	if prior == nil {
		priorProvenance = v1.Provenance_PROVENANCE_USER_DIRECT
	}
	priorLabels, err := policy.NormalizeLabels(prior.GetDataLabels())
	return err == nil && priorProvenance == provenance && slices.Equal(priorLabels, labels)
}

func interactionEffect(ctx context.Context, stores ExecutionStores, st *session.State, key effect.Key) (effect.Effect, error) {
	row, err := stores.Effects.Get(ctx, key)
	if err != nil {
		return effect.Effect{}, err
	}
	if row.Key != key || st.Executions.Get(row.ExecID) == nil {
		return effect.Effect{}, ErrExecutionConfiguration
	}
	binding, err := effectDisclosure(ctx, stores.Store, st, key.EffectID)
	if err != nil {
		return effect.Effect{}, err
	}
	if binding.Kind != v1.EffectKind_EFFECT_KIND_INTERACTION {
		return effect.Effect{}, ErrInvalid
	}
	return row, nil
}
