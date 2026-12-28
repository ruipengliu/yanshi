// Package effect 保存外部效果的投递、证据与取消状态。
package effect

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

var (
	ErrInvalid                = tracing.NewError("effect_invalid", "effect: invalid input")
	ErrNotFound               = tracing.NewError("effect_not_found", "effect: not found")
	ErrConflict               = tracing.NewError("effect_conflict", "effect: conflicting identity")
	ErrProposalDigestConflict = fmt.Errorf("%w: proposal digest mismatch", ErrConflict)
	ErrTransition             = tracing.NewError("effect_transition", "effect: invalid transition")
	ErrClaimLost              = tracing.NewError("effect_claim_lost", "effect: reconciliation claim lost")
	ErrDeleted                = tracing.NewError("effect_deleted", "effect: session deleted")
	ErrReplay                 = tracing.NewError("effect_replay", "effect: approval proof already consumed")
	ErrDeliveryConsumed       = fmt.Errorf("%w: delivery already consumed", ErrReplay)
)

// ThirdPartyA2AAdapterID 固定第三方 Agent 的受信出口类别。
const ThirdPartyA2AAdapterID = "a2a"

// L0 内置效果派发器标识。
const (
	OutputAdapterID         = "output"
	CapabilityAdapterID     = "capability"
	InteractionAdapterID    = "interaction"
	ScheduleAdapterID       = "schedule"
	ChildExecutionAdapterID = "child_execution"
	CancelAdapterID         = "cancel"
	NodeAdapterID           = "node"
	SandboxAdapterID        = "sandbox"
)

type DispatchStage string

const (
	Planned          DispatchStage = "planned"
	AwaitingApproval DispatchStage = "awaiting_approval"
	Ready            DispatchStage = "ready"
	DispatchStarted  DispatchStage = "dispatch_started"
)

// DispatchPlan 是派发准备阶段的输入事实，可用于固定水位重放。
type DispatchPlan struct {
	Bound                bool
	AllowWithoutApproval bool
	RequiresApproval     bool
}

// InitialDispatchStage 计算绑定完成时是否需要显式审批。
func InitialDispatchStage(plan DispatchPlan) DispatchStage {
	switch {
	case !plan.Bound:
		return Planned
	case plan.AllowWithoutApproval && !plan.RequiresApproval:
		return Ready
	default:
		return AwaitingApproval
	}
}

// ApproveDispatchStage 在验证审批证据后推进尚未派发的阶段。
func ApproveDispatchStage(stage DispatchStage) (DispatchStage, error) {
	if stage != AwaitingApproval && stage != Planned {
		return stage, ErrTransition
	}
	return Ready, nil
}

type OutcomeKnowledge string

const (
	Pending          OutcomeKnowledge = "pending"
	Succeeded        OutcomeKnowledge = "succeeded"
	FailedConfirmed  OutcomeKnowledge = "failed_confirmed"
	Unknown          OutcomeKnowledge = "unknown"
	ConflictedReview OutcomeKnowledge = "conflicted_review"
)

func (o OutcomeKnowledge) terminal() bool {
	return o == Succeeded || o == FailedConfirmed || o == ConflictedReview
}

type CancelDisposition string

const (
	CancelNone               CancelDisposition = "none"
	CancelRequested          CancelDisposition = "cancel_requested"
	CancelledBeforeDispatch  CancelDisposition = "cancelled_before_dispatch"
	CancellationAcknowledged CancelDisposition = "cancellation_acknowledged"
)

type Key struct {
	SessionID string
	EffectID  string
}

func NewKey(gen ids.Generator, sessionID string) (Key, error) {
	id, err := gen.ForSession("eff", sessionID)
	return Key{SessionID: sessionID, EffectID: id}, err
}

type Effect struct {
	Key
	ExecID, AdapterID, CapabilityID, CapabilityVersion string
	IdempotencyMode                                    v2.IdempotencyMode
	IdempotencyWindowSeconds                           uint32
	ReconcileMode                                      v2.ReconcileMode
	CancelMode                                         v2.CancelMode
	DispatchStage                                      DispatchStage
	OutcomeKnowledge                                   OutcomeKnowledge
	CancelDisposition                                  CancelDisposition
	ParamsSHA256, ProjectionSHA256, ApprovalProofID    string
	ApprovalProofToken, ApprovalApprover               string
	ApprovalRevocationEpoch                            uint64
	ApprovalConsumed                                   bool
	DeliveryNo, DispatchEpoch                          int64
	Recipient, Resource, CompensationOf                string
	TargetEffectID                                     string
	NextReconcileAt, ReconcileUntil                    time.Time
	LastRetryClaim                                     int64
	ReconcileClaim                                     int64
	ReconcileLeaseUntil                                time.Time
	AcceptsLateEvidence                                bool
	DispatchedAt, UpdatedAt, CreatedAt                 time.Time
	ProposalID                                         string
	ParamsJSON                                         string
	SafetyProjectionProto                              string
	AuthorizationEpoch                                 uint64
	ExecutionProofID                                   string
	ExecutionProofExpiresAt                            time.Time
	ConsumedDeliveryNo                                 int64
	// 与 SafetyProjectionProto 一样，以字符串保留原始字节，使账本行可比较。
	PreparedCommand, DisplayManifestJCS string
	ResourceVersion                     string
}

func sameSlot(sid, id string) bool {
	sessionSlot, err := ids.SessionSlotOf(sid)
	slot, idErr := ids.SlotOf(id)
	return err == nil && idErr == nil && slot == sessionSlot
}

func validDigest(s string) bool {
	_, err := hex.DecodeString(s)
	return len(s) == 64 && err == nil
}

func (e Effect) validateNew(now time.Time) error {
	if !sameSlot(e.SessionID, e.EffectID) || e.ExecID == "" || e.AdapterID == "" ||
		e.CapabilityID == "" || e.CapabilityVersion == "" || e.Recipient == "" || e.Resource == "" ||
		!validDigest(e.ParamsSHA256) || !validDigest(e.ProjectionSHA256) || !e.ReconcileUntil.After(now) {
		return ErrInvalid
	}
	if e.CompensationOf != "" && (!sameSlot(e.SessionID, e.CompensationOf) || e.CompensationOf == e.EffectID) {
		return ErrInvalid
	}
	if e.IdempotencyMode < 0 || e.IdempotencyMode > v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY ||
		e.ReconcileMode < 0 || e.ReconcileMode > v2.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID ||
		e.CancelMode < 0 || e.CancelMode > v2.CancelMode_CANCEL_MODE_REQUEST ||
		(e.IdempotencyMode == v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY) != (e.IdempotencyWindowSeconds > 0) {
		return ErrInvalid
	}
	switch e.DispatchStage {
	case Planned, AwaitingApproval, Ready:
		return nil
	default:
		return ErrInvalid
	}
}

func (e Effect) canRetry(now time.Time) bool {
	return e.IdempotencyMode == v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY &&
		e.CancelDisposition == CancelNone && e.OutcomeKnowledge == Pending &&
		now.Before(e.RetryDeadline())
}

// RetryDeadline 是重投请求可被接收方执行的最后边界。接收方应在开始执行前复查。
func (e Effect) RetryDeadline() time.Time {
	return minTime(e.ReconcileUntil, e.DispatchedAt.Add(time.Duration(e.IdempotencyWindowSeconds)*time.Second))
}

type ProposalReceipt struct {
	SessionID, ProposalID, ProposalDigest string
	AcceptedSeq                           int64
	ResultJSON                            json.RawMessage
	CreatedAt                             time.Time
}

// Evidence 由已认证的适配器入口构造。取消证明须先由该入口验证。
type Evidence struct {
	Key
	ReceiverReceiptID, AdapterID, Recipient, ParamsSHA256 string
	DispatchEpoch                                         int64
	Outcome                                               OutcomeKnowledge
	CancellationVerified                                  bool
	EvidenceRef                                           string
	EvidenceSHA256                                        string
	EvidenceMediaType                                     string
	Labels                                                []string
	Untrusted                                             bool
	AfterClose                                            bool
}

// Receipt 只保存已核对归属的证据。AfterClose 属于接收时上下文，可以在重复回执之间改变。
type Receipt struct {
	DispatchEpoch  int64
	Outcome        OutcomeKnowledge
	Cancel         CancelDisposition
	EvidenceRef    string
	MetadataSHA256 string
}

// 标签按集合比较。元数据只保存用于判等的摘要，避免在回执表复制用户标签。
// 缺少全部元数据时保留空串，使本地输出的原子写入与通用转移路径一致。
func (ev Evidence) receipt(cancel CancelDisposition) (Receipt, error) {
	r := Receipt{DispatchEpoch: ev.DispatchEpoch, Outcome: ev.Outcome, Cancel: cancel, EvidenceRef: ev.EvidenceRef}
	if ev.EvidenceSHA256 == "" && ev.EvidenceMediaType == "" && !ev.Untrusted && len(ev.Labels) == 0 {
		return r, nil
	}
	if ev.EvidenceSHA256 != "" && !validDigest(ev.EvidenceSHA256) || !utf8.ValidString(ev.EvidenceMediaType) {
		return Receipt{}, ErrInvalid
	}
	labels, err := policy.NormalizeLabels(ev.Labels)
	if err != nil {
		return Receipt{}, errors.Join(ErrInvalid, err)
	}
	payload, err := json.Marshal(struct {
		SHA256    string   `json:"sha256"`
		MediaType string   `json:"media_type"`
		Untrusted bool     `json:"untrusted"`
		Labels    []string `json:"labels,omitempty"`
	}{ev.EvidenceSHA256, ev.EvidenceMediaType, ev.Untrusted, labels})
	if err != nil {
		return Receipt{}, err
	}
	r.MetadataSHA256 = digest(payload)
	return r, nil
}

type Dispatch struct {
	Claim       int64
	Proof       VerifiedApproval
	ReconcileAt time.Time
}
