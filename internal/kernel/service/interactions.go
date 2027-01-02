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

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/core"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/spi/storage"
)

var ErrInteractionIndexNotReady = eventlog.ErrInteractionIndexNotReady

func (s *Service) interactionIndex() storage.InteractionIndexStore {
	return s.Interactions
}

func (s *Service) lookupInteraction(ctx context.Context, st *session.State, id string) (storage.InteractionRecord, error) {
	index := s.interactionIndex()
	if index == nil {
		return storage.InteractionRecord{}, eventlog.ErrInteractionIndexNotReady
	}
	row, err := index.Lookup(ctx, st.SessionID, id, st.Seq)
	if !errors.Is(err, eventlog.ErrInteractionIndexNotReady) && !errors.Is(err, storage.ErrNotReady) {
		return row, err
	}
	if err := s.backfillInteractions(ctx, index, st.SessionID, st.Seq); err != nil {
		return storage.InteractionRecord{}, err
	}
	row, err = index.Lookup(ctx, st.SessionID, id, st.Seq)
	if errors.Is(err, storage.ErrNotReady) && !errors.Is(err, eventlog.ErrInteractionIndexNotReady) {
		return row, errors.Join(eventlog.ErrInteractionIndexNotReady, err)
	}
	return row, err
}

func (s *Service) backfillInteractions(ctx context.Context, index storage.InteractionIndexStore, sid string, through uint64) error {
	if index == nil {
		return eventlog.ErrInteractionIndexNotReady
	}
	after, err := index.Watermark(ctx, sid)
	if err != nil {
		return err
	}
	if err := s.backfillDerived(ctx, index, sid, after, through, eventlog.ErrInteractionIndexGap); err != nil {
		if errors.Is(err, eventlog.ErrInteractionIndexGap) || errors.Is(err, storage.ErrGap) {
			return errors.Join(eventlog.ErrInteractionIndexNotReady, err)
		}
		return err
	}
	return nil
}

func readInteractionEvent(ctx context.Context, store *session.Store, sid string, seq uint64) (*v1.Event, error) {
	events, err := store.ReadHistoryPage(ctx, sid, seq-1, 1)
	if err != nil {
		return nil, err
	}
	if len(events) != 1 || events[0].GetSessionId() != sid || events[0].GetSeq() != seq {
		return nil, eventlog.ErrInteractionIndexNotReady
	}
	return events[0], nil
}

// updateInteraction 补齐冷索引后重开提交事务，以便回填写后能在事务外复查墓碑。
func (s *Service) updateInteraction(ctx context.Context, sid, id string,
	decide func(context.Context, storage.SessionView, *session.State, storage.InteractionRecord) (txPlan, error)) error {
	var through uint64
	try := func() error {
		return s.updateExecution(ctx, sid, func(ctx context.Context, view storage.SessionView, st *session.State) (txPlan, error) {
			row, err := view.LookupInteraction(ctx, id, st.Seq)
			if err != nil {
				through = st.Seq
				return txPlan{}, err
			}
			return decide(ctx, view, st, row)
		})
	}
	err := try()
	if (!errors.Is(err, eventlog.ErrInteractionIndexNotReady) && !errors.Is(err, storage.ErrNotReady)) || errors.Is(err, session.ErrGone) || through == 0 {
		return err
	}
	if err := s.backfillInteractions(ctx, s.interactionIndex(), sid, through); err != nil {
		return err
	}
	err = try()
	if errors.Is(err, storage.ErrNotReady) && !errors.Is(err, eventlog.ErrInteractionIndexNotReady) {
		return errors.Join(eventlog.ErrInteractionIndexNotReady, err)
	}
	return err
}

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
	if !core.ResponderAllowed(idx.ResponderScope, st.Created.GetEndUser(), responder) {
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
			req.ResponseRef = prior.GetEffectEvidenceRecorded().GetEvidenceRef()
			if req.ResponseRef == "" {
				return nil, ErrConflict
			}
		} else {
			if st.Closed != nil || idx.InvalidatedSeq != 0 || !core.InteractionSourceOpen(st, idx.ExecID) || (!idx.Deadline.IsZero() && !s.Store.Clock.Now().Before(idx.Deadline)) {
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
	return s.updateInteraction(ctx, sid, key.EffectID, func(ctx context.Context, view storage.SessionView, st *session.State, indexed storage.InteractionRecord) (txPlan, error) {
		track, ok := st.EffectStates.Lookup(key.EffectID)
		if st.Closed != nil || indexed.OpenedSeq != 0 || track.Dispatched || st.Seq != checkedAt {
			return txPlan{}, ErrConflict
		}
		if !ok {
			return txPlan{}, ErrNotFound
		}
		if track.CancelDisposition != v1.CancelDisposition_CANCEL_DISPOSITION_NONE {
			return txPlan{}, ErrConflict
		}
		row, err := interactionEffectInTx(ctx, s.Store, view, st, key)
		if err != nil {
			return txPlan{}, err
		}
		exec := st.Executions.Get(row.ExecID)
		setExecutionTrace(span, exec)
		if exec != nil && !executionSourceRunOpen(st, exec) {
			return txPlan{}, ErrConflict
		}
		reconcileAt := row.ReconcileUntil
		if deadline != nil {
			if !req.Deadline.After(s.Store.Clock.Now()) || req.Deadline.After(row.ReconcileUntil) {
				return txPlan{}, ErrInvalid
			}
			reconcileAt = req.Deadline
		}
		if req.PayloadRef != "" {
			if err := checkExecutionArtifactInTx(ctx, view, req.PayloadRef); err != nil {
				return txPlan{}, err
			}
		}
		var (
			verified    effect.VerifiedApproval
			needApprove *effect.VerifiedApproval
		)
		if row.ApprovalProofID != "" {
			cmd, cmdErr := ApprovalInputFromEffect(st, row)
			if cmdErr != nil {
				return txPlan{}, cmdErr
			}
			verified, needApprove, err = s.authorizeEffectDispatchPlan(ctx, view, row, cmd, ApprovalProofFromEffect(row))
			if err != nil {
				return txPlan{}, err
			}
		}
		now := s.Store.Clock.Now().UTC().Truncate(time.Microsecond)
		preview := row
		if needApprove != nil {
			if err := effect.ApplyApprove(&preview, *needApprove, now); err != nil {
				return txPlan{}, err
			}
		}
		if err := effect.ApplyDispatchStarted(&preview, effect.Dispatch{Proof: verified, ReconcileAt: reconcileAt}, now); err != nil {
			return txPlan{}, err
		}
		dec, err := core.PlanInteractionOpen(st, exec, effectRecord(preview), &v1.InteractionDisclosure{
			ExecId: row.ExecID, Kind: req.Kind, Version: req.Version,
			ResponderScope: slices.Clone(req.ResponderScope), Deadline: deadline, PayloadRef: req.PayloadRef,
		})
		if err != nil {
			if errors.Is(err, core.ErrInvalid) {
				return txPlan{}, effect.ErrInvalid
			}
			return txPlan{}, err
		}
		mut := storage.EffectMutation{
			EffectID: key.EffectID,
			Apply: func(e *storage.Effect, _ storage.PutEffectReceipt) error {
				at := s.Store.Clock.Now().UTC().Truncate(time.Microsecond)
				before := *e
				if needApprove != nil {
					if err := effect.ApplyApprove(e, *needApprove, at); err != nil {
						return err
					}
				}
				if err := effect.ApplyDispatchStarted(e, effect.Dispatch{Proof: verified, ReconcileAt: reconcileAt}, at); err != nil {
					return err
				}
				if *e != before {
					e.UpdatedAt = at
				}
				return nil
			},
		}
		return txPlan{Decision: session.DecisionFromCore(dec), Effects: []storage.EffectMutation{mut}}, nil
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
	return s.updateInteraction(ctx, sid, key.EffectID, func(ctx context.Context, view storage.SessionView, st *session.State, indexed storage.InteractionRecord) (txPlan, error) {
		if st.Closed != nil && indexed.RespondedSeq == 0 {
			return txPlan{}, ErrConflict
		}
		row, err := interactionEffectInTx(ctx, s.Store, view, st, key)
		if err != nil {
			return txPlan{}, err
		}
		user := st.Created.GetEndUser()
		userDevice := user != "" && (resp.Responder == user || strings.HasPrefix(resp.Responder, user+"/"))
		if !userDevice && resp.Responder != row.Recipient {
			return txPlan{}, policy.ErrDenied
		}
		provenance := resp.Provenance
		if provenance == v1.Provenance_PROVENANCE_UNSPECIFIED {
			provenance = v1.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED
			if userDevice {
				provenance = v1.Provenance_PROVENANCE_USER_DIRECT
			}
		}
		if !userDevice && !policy.ExternalProvenance(provenance) {
			return txPlan{}, policy.ErrDenied
		}
		exec := st.Executions.Get(row.ExecID)
		setExecutionTrace(span, exec)
		if indexed.OpenedSeq == 0 || indexed.ExecID != row.ExecID {
			return txPlan{}, ErrConflict
		}
		if !core.ResponderAllowed(indexed.ResponderScope, user, resp.Responder) {
			return txPlan{}, policy.ErrDenied
		}
		if indexed.RespondedSeq != 0 {
			if indexed.Version != resp.Version || indexed.ResponseDigest != resp.ResponseSHA256 || indexed.ResponseID != resp.ResponseID {
				return txPlan{}, ErrConflict
			}
			events, err := s.Store.ReadHistoryPageInTx(ctx, sid, view, indexed.RespondedSeq-1, 1)
			if err != nil {
				return txPlan{}, err
			}
			if len(events) != 1 || events[0].GetSessionId() != sid || events[0].GetSeq() != indexed.RespondedSeq {
				return txPlan{}, eventlog.ErrInteractionIndexNotReady
			}
			prior := events[0]
			priorEv := prior.GetEffectEvidenceRecorded()
			if priorEv.GetKind() != v1.EffectKind_EFFECT_KIND_INTERACTION || priorEv.GetEffectId() != key.EffectID ||
				priorEv.GetInteractionVersion() != resp.Version || priorEv.GetReceiverReceiptId() != resp.ResponseID ||
				priorEv.GetReportedBy() != resp.Responder || priorEv.GetEvidenceSha256() != resp.ResponseSHA256 ||
				priorEv.GetEvidenceRef() != resp.ResponseRef || !core.InteractionResponseTaintMatches(prior.GetEnvelope(), provenance, labels) {
				return txPlan{}, ErrConflict
			}
			return txPlan{}, nil
		}
		track, ok := st.EffectStates.Lookup(key.EffectID)
		if !ok || !track.Dispatched ||
			track.CancelDisposition != v1.CancelDisposition_CANCEL_DISPOSITION_NONE ||
			track.OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING ||
			indexed.InvalidatedSeq != 0 || !core.InteractionSourceOpen(st, indexed.ExecID) || indexed.Version != resp.Version {
			return txPlan{}, ErrConflict
		}
		if resp.ResponseRef != "" {
			meta, err := executionArtifactInTx(ctx, view, resp.ResponseRef)
			if err != nil {
				return txPlan{}, err
			}
			if meta.SHA256 != resp.ResponseSHA256 {
				return txPlan{}, ErrInvalid
			}
		}
		deadline := indexed.Deadline
		if deadline.IsZero() {
			deadline = row.ReconcileUntil
		}
		if !s.Store.Clock.Now().Before(deadline) {
			return txPlan{}, ErrConflict
		}
		ev := effect.Evidence{
			Key: key, ReceiverReceiptID: resp.ResponseID, AdapterID: row.AdapterID, Recipient: row.Recipient,
			ParamsSHA256: row.ParamsSHA256, DispatchEpoch: row.DispatchEpoch, Outcome: effect.Succeeded, EvidenceRef: resp.ResponseRef, EvidenceSHA256: resp.ResponseSHA256,
		}
		var existingPtr *storage.EffectReceipt
		if existing, found, err := view.GetEffectReceipt(ctx, key.EffectID, resp.ResponseID); err != nil {
			return txPlan{}, err
		} else if found {
			existingPtr = &existing
		}
		now := s.Store.Clock.Now().UTC().Truncate(time.Microsecond)
		preview, _, inserted, err := effect.PreviewEvidence(row, existingPtr, ev, now)
		if err != nil {
			return txPlan{}, err
		}
		if !inserted || preview.OutcomeKnowledge != effect.Succeeded || preview.CancelDisposition != effect.CancelNone {
			return txPlan{}, ErrConflict
		}
		dec, err := core.PlanInteractionRespond(st, exec, effectRecord(preview), core.InteractionRespondSpec{
			Version: resp.Version, ResponseID: resp.ResponseID, Responder: resp.Responder,
			ResponseSHA256: resp.ResponseSHA256, Ref: resp.ResponseRef, Provenance: provenance, Labels: labels,
		})
		if err != nil {
			if errors.Is(err, core.ErrInvalid) {
				return txPlan{}, effect.ErrInvalid
			}
			return txPlan{}, err
		}
		mut := storage.EffectMutation{
			EffectID: key.EffectID,
			Apply: func(e *storage.Effect, put storage.PutEffectReceipt) error {
				at := s.Store.Clock.Now().UTC().Truncate(time.Microsecond)
				before := *e
				ok, err := effect.ApplyRecordEvidence(e, ev, put, at)
				if err != nil {
					return err
				}
				if !ok || e.OutcomeKnowledge != effect.Succeeded || e.CancelDisposition != effect.CancelNone {
					return ErrConflict
				}
				if *e != before {
					e.UpdatedAt = at
				}
				return nil
			},
		}
		return txPlan{Decision: session.DecisionFromCore(dec), Effects: []storage.EffectMutation{mut}}, nil
	})
}

func interactionEffectError(err error) error {
	if errors.Is(err, effect.ErrNotFound) {
		return errors.Join(ErrNotFound, err)
	}
	return err
}

func interactionEffectInTx(ctx context.Context, store *session.Store, view storage.SessionView, st *session.State, key effect.Key) (effect.Effect, error) {
	row, err := view.GetEffect(ctx, key.EffectID)
	if err != nil {
		return effect.Effect{}, err
	}
	if row.Key != key || st.Executions.Get(row.ExecID) == nil {
		return effect.Effect{}, ErrExecutionConfiguration
	}
	binding, err := effectDisclosureInTx(ctx, store, view, st, key.EffectID)
	if err != nil {
		return effect.Effect{}, err
	}
	if binding.Kind != v1.EffectKind_EFFECT_KIND_INTERACTION {
		return effect.Effect{}, ErrInvalid
	}
	return row, nil
}
