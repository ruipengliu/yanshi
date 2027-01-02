package kernel

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// LastUserText extracts the latest plain-text user input from a DecideRequest's new_facts.
// It scans new_facts in reverse order and returns the newline-joined non-empty text blocks
// from the most recent InputAccepted event that contains at least one non-empty text block.
func LastUserText(req *v1.DecideRequest) string {
	facts := req.GetNewFacts()
	for i := len(facts) - 1; i >= 0; i-- {
		acc := facts[i].GetInputAccepted()
		if acc == nil {
			continue
		}
		var parts []string
		for _, block := range acc.GetInput() {
			if t := block.GetText().GetText(); len(t) > 0 {
				parts = append(parts, t)
			}
		}
		if len(parts) > 0 {
			return strings.Join(parts, "\n")
		}
	}
	return ""
}

// CapabilityVersion returns the advertised version for capabilityID in req, or "" if absent.
func CapabilityVersion(req *v1.DecideRequest, capabilityID string) string {
	if capabilityID == "" {
		return ""
	}
	for _, c := range req.GetCapabilities() {
		if c.GetCapabilityId() == capabilityID {
			return c.GetCapabilityVersion()
		}
	}
	return ""
}

// EffectOutcome summarizes the latest recorded evidence and matched inline result
// for an effect within a DecideRequest, surfacing UNKNOWN and FAILED_CONFIRMED
// explicitly so Deciders never conflate ambiguity with confirmed failure.
type EffectOutcome struct {
	EffectID          string
	Knowledge         v1.OutcomeKnowledge
	CancelDisposition v1.CancelDisposition
	ReceiverReceiptID string
	DispatchEpoch     uint64
	EvidenceRef       string
	EvidenceSHA256    string
	EvidenceMediaType string
	InlineOmitted     bool
	InlineBody        *v1.EffectResultBody
}

func (o EffectOutcome) Pending() bool {
	return o.Knowledge == v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING
}
func (o EffectOutcome) Succeeded() bool {
	return o.Knowledge == v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED
}
func (o EffectOutcome) FailedConfirmed() bool {
	return o.Knowledge == v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED
}
func (o EffectOutcome) Unknown() bool {
	return o.Knowledge == v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN
}
func (o EffectOutcome) ConflictedReview() bool {
	return o.Knowledge == v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW
}

// EffectOutcomeMatcher defines exhaustive handlers for every known OutcomeKnowledge variant.
// All five handlers are required; MatchEffectOutcome fails closed if any handler is nil or
// the outcome knowledge is unspecified/unrecognized.
type EffectOutcomeMatcher[T any] struct {
	Pending          func(EffectOutcome) T
	Succeeded        func(EffectOutcome, *v1.EffectResultBody) T
	FailedConfirmed  func(EffectOutcome) T
	Unknown          func(EffectOutcome) T
	ConflictedReview func(EffectOutcome) T
}

// MatchEffectOutcome performs exhaustive fail-closed dispatch over o.Knowledge.
func MatchEffectOutcome[T any](o EffectOutcome, m EffectOutcomeMatcher[T]) (T, error) {
	var zero T
	if m.Pending == nil || m.Succeeded == nil || m.FailedConfirmed == nil || m.Unknown == nil || m.ConflictedReview == nil {
		return zero, errors.New("sdk/go/kernel: EffectOutcomeMatcher requires all five outcome handlers")
	}
	switch o.Knowledge {
	case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING:
		return m.Pending(o), nil
	case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED:
		return m.Succeeded(o, o.CompleteInlineBody()), nil
	case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED:
		return m.FailedConfirmed(o), nil
	case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN:
		return m.Unknown(o), nil
	case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW:
		return m.ConflictedReview(o), nil
	default:
		return zero, fmt.Errorf("sdk/go/kernel: unrecognized outcome knowledge %s", o.Knowledge)
	}
}

// ProposalControl is a sealed algebraic sum type representing valid WaitOrDone transitions.
type ProposalControl interface {
	sealProposalControl()
	toProto() *v1.WaitOrDone
}

// ContinueControl requests another execution revision immediately.
type ContinueControl struct{}

func (ContinueControl) sealProposalControl() {}
func (ContinueControl) toProto() *v1.WaitOrDone {
	return &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE}
}

// WaitEffectsControl suspends execution until the named effects report evidence.
type WaitEffectsControl struct{ EffectIDs []string }

func (WaitEffectsControl) sealProposalControl() {}
func (c WaitEffectsControl) toProto() *v1.WaitOrDone {
	return &v1.WaitOrDone{
		Kind:      v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS,
		EffectIds: c.EffectIDs,
	}
}

// WaitTimerControl suspends execution until ResumeAt.
type WaitTimerControl struct{ ResumeAt time.Time }

func (WaitTimerControl) sealProposalControl() {}
func (c WaitTimerControl) toProto() *v1.WaitOrDone {
	return &v1.WaitOrDone{
		Kind:     v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER,
		ResumeAt: timestamppb.New(c.ResumeAt.UTC()),
	}
}

// DoneControl marks the execution complete.
type DoneControl struct{}

func (DoneControl) sealProposalControl() {}
func (DoneControl) toProto() *v1.WaitOrDone {
	return &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE}
}

// FailControl terminates the execution with a controlled failure code.
type FailControl struct{ FailureCode string }

func (FailControl) sealProposalControl() {}
func (c FailControl) toProto() *v1.WaitOrDone {
	return &v1.WaitOrDone{
		Kind:        v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL,
		FailureCode: c.FailureCode,
	}
}

// Control sets the proposal's WaitOrDone transition using the sealed ProposalControl sum type.
func (b *ProposalBuilder) Control(c ProposalControl) *ProposalBuilder {
	if b.err != nil {
		return b
	}
	if c == nil {
		b.err = errors.New("sdk/go/kernel: nil proposal control")
		return b
	}
	b.proposal.Control = c.toProto()
	return b
}

// CompleteInlineBody returns the inline result body only when the effect succeeded
// with an unambiguous, non-omitted, non-error, non-truncated payload.
func (o EffectOutcome) CompleteInlineBody() *v1.EffectResultBody {
	if !o.Succeeded() || o.EvidenceRef == "" || o.EvidenceSHA256 == "" ||
		o.InlineOmitted || o.InlineBody == nil || o.InlineBody.IsError || o.InlineBody.Truncated {
		return nil
	}
	return o.InlineBody
}

// LatestEffectOutcome returns the latest recorded evidence for effectID in req
// along with its uniquely matched inline result view, if present.
func LatestEffectOutcome(req *v1.DecideRequest, effectID string) (EffectOutcome, bool) {
	if effectID == "" {
		return EffectOutcome{}, false
	}
	var latest *v1.EffectEvidenceRecorded
	for _, fact := range req.GetNewFacts() {
		if ev := fact.GetEffectEvidenceRecorded(); ev.GetEffectId() == effectID {
			latest = ev
		}
	}
	if latest == nil {
		return EffectOutcome{}, false
	}
	out := EffectOutcome{
		EffectID:          effectID,
		Knowledge:         latest.GetOutcomeKnowledge(),
		CancelDisposition: latest.GetCancelDisposition(),
		ReceiverReceiptID: latest.GetReceiverReceiptId(),
		DispatchEpoch:     latest.GetDispatchEpoch(),
		EvidenceRef:       latest.GetEvidenceRef(),
		EvidenceSHA256:    latest.GetEvidenceSha256(),
		EvidenceMediaType: latest.GetEvidenceMediaType(),
	}
	if out.EvidenceRef != "" && out.EvidenceSHA256 != "" {
		var matched *v1.EffectResultView
		count := 0
		for _, result := range req.GetEffectResults() {
			if result.GetEffectId() != effectID || result.GetEvidenceRef() != out.EvidenceRef || result.GetEvidenceSha256() != out.EvidenceSHA256 {
				continue
			}
			matched = result
			count++
		}
		if count == 1 && matched != nil {
			out.InlineOmitted = matched.GetInlineOmitted()
			if !out.InlineOmitted {
				out.InlineBody = matched.GetInlineBody()
			}
		} else if count > 1 {
			out.InlineOmitted = true
		}
	}
	return out, true
}

// SuccessfulInlineResult returns a complete inline body for the latest successful
// evidence of effectID in this request. A nil result requires further inspection.
// The caller must still validate the business meaning of the returned content.
func SuccessfulInlineResult(req *v1.DecideRequest, effectID string) *v1.EffectResultBody {
	outcome, ok := LatestEffectOutcome(req, effectID)
	if !ok {
		return nil
	}
	return outcome.CompleteInlineBody()
}

// NewCapabilityIntent builds an EFFECT_KIND_CAPABILITY intent with an RFC 8785 JCS SHA-256 digest.
func NewCapabilityIntent(intentID, capabilityID, capabilityVersion, recipient, resource string, params any, projection *v1.SafetyProjection) (*v1.EffectIntent, error) {
	if intentID == "" || capabilityID == "" || capabilityVersion == "" {
		return nil, errors.New("sdk/go/kernel: intentID, capabilityID, and capabilityVersion are required")
	}
	raw, err := marshalParams(params)
	if err != nil {
		return nil, err
	}
	sha, err := jcs.ParamsSHA256(raw)
	if err != nil {
		return nil, err
	}
	proj := projection
	if proj == nil {
		proj = &v1.SafetyProjection{Recipient: recipient}
	}
	if proj.PayloadSha256 == "" {
		proj.PayloadSha256 = sha
	}
	if proj.Recipient == "" {
		proj.Recipient = recipient
	}
	return &v1.EffectIntent{
		IntentId:          intentID,
		Kind:              v1.EffectKind_EFFECT_KIND_CAPABILITY,
		CapabilityId:      capabilityID,
		CapabilityVersion: capabilityVersion,
		Recipient:         recipient,
		Resource:          resource,
		ParamsJson:        raw,
		SafetyProjection:  proj,
	}, nil
}

// NewCancelIntent builds an EFFECT_KIND_CANCEL intent targeting an existing effect ID,
// populated with the full capability, recipient, resource, and JCS SafetyProjection binding
// required by the L0 kernel authority resolver.
func NewCancelIntent(intentID, targetEffectID string) (*v1.EffectIntent, error) {
	if intentID == "" || targetEffectID == "" {
		return nil, errors.New("sdk/go/kernel: intentID and targetEffectID are required")
	}
	params := []byte("{}")
	sha, err := jcs.ParamsSHA256(params)
	if err != nil {
		return nil, err
	}
	return &v1.EffectIntent{
		IntentId:          intentID,
		Kind:              v1.EffectKind_EFFECT_KIND_CANCEL,
		CapabilityId:      "cancel",
		CapabilityVersion: "v1",
		TargetEffectId:    targetEffectID,
		Recipient:         "cancel",
		Resource:          targetEffectID,
		ParamsJson:        params,
		SafetyProjection: &v1.SafetyProjection{
			Recipient:     "cancel",
			PayloadSha256: sha,
		},
	}, nil
}

func newBoundIntent(kind v1.EffectKind, intentID, capabilityID, capabilityVersion, recipient, resource string, params any, projection *v1.SafetyProjection) (*v1.EffectIntent, error) {
	if intentID == "" {
		return nil, errors.New("sdk/go/kernel: intentID is required")
	}
	raw, err := marshalParams(params)
	if err != nil {
		return nil, err
	}
	sha, err := jcs.ParamsSHA256(raw)
	if err != nil {
		return nil, err
	}
	proj := projection
	if proj == nil {
		proj = &v1.SafetyProjection{Recipient: recipient}
	}
	if proj.PayloadSha256 == "" {
		proj.PayloadSha256 = sha
	}
	if proj.Recipient == "" {
		proj.Recipient = recipient
	}
	return &v1.EffectIntent{
		IntentId:          intentID,
		Kind:              kind,
		CapabilityId:      capabilityID,
		CapabilityVersion: capabilityVersion,
		Recipient:         recipient,
		Resource:          resource,
		ParamsJson:        raw,
		SafetyProjection:  proj,
	}, nil
}

// NewInteractionIntent builds an EFFECT_KIND_INTERACTION intent with an RFC 8785 JCS SHA-256 digest.
func NewInteractionIntent(intentID, recipient, resource string, params any, projection *v1.SafetyProjection) (*v1.EffectIntent, error) {
	if recipient == "" {
		recipient = "end_user"
	}
	if resource == "" {
		resource = "interaction://user"
	}
	return newBoundIntent(v1.EffectKind_EFFECT_KIND_INTERACTION, intentID, "interaction", "v1", recipient, resource, params, projection)
}

// NewScheduleIntent builds an EFFECT_KIND_SCHEDULE intent with an RFC 8785 JCS SHA-256 digest.
func NewScheduleIntent(intentID, recipient, resource string, params any, projection *v1.SafetyProjection) (*v1.EffectIntent, error) {
	if recipient == "" {
		recipient = "schedule"
	}
	if resource == "" {
		resource = "schedule://session"
	}
	return newBoundIntent(v1.EffectKind_EFFECT_KIND_SCHEDULE, intentID, "schedule", "v1", recipient, resource, params, projection)
}

// NewChildExecutionIntent builds an EFFECT_KIND_CHILD_EXECUTION intent targeting targetID.
func NewChildExecutionIntent(intentID, targetID string, params any, projection *v1.SafetyProjection) (*v1.EffectIntent, error) {
	if targetID == "" {
		return nil, errors.New("sdk/go/kernel: targetID is required")
	}
	return newBoundIntent(v1.EffectKind_EFFECT_KIND_CHILD_EXECUTION, intentID, "child_execution", "v1", targetID, targetID, params, projection)
}

func marshalParams(params any) ([]byte, error) {
	switch v := params.(type) {
	case nil:
		return []byte("{}"), nil
	case []byte:
		if len(v) == 0 {
			return []byte("{}"), nil
		}
		return jcs.Canonicalize(v)
	case json.RawMessage:
		if len(v) == 0 {
			return []byte("{}"), nil
		}
		return jcs.Canonicalize(v)
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		return jcs.Canonicalize(raw)
	}
}

func deterministicProposalID(req *v1.DecideRequest) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s:%d:%d", req.GetExecId(), req.GetExecEpoch(), req.GetStateRev())))
	return "go_" + hex.EncodeToString(sum[:12])
}

// ProposalBuilder provides an ergonomic, chainable builder for v1 Proposals
// matching the Python and TypeScript SDK Decider ergonomics.
type ProposalBuilder struct {
	proposal *v1.Proposal
	err      error
}

// NewProposal starts a ProposalBuilder bound to req's exec_id, exec_epoch, state_rev, and facts_through.
func NewProposal(req *v1.DecideRequest) *ProposalBuilder {
	return &ProposalBuilder{
		proposal: &v1.Proposal{
			ProposalId:       deterministicProposalID(req),
			ExecId:           req.GetExecId(),
			ExecEpoch:        req.GetExecEpoch(),
			ExpectedStateRev: req.GetStateRev(),
			ConsumedSeq:      req.GetFactsThrough(),
			Barrier:          v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_CONTROL_FACTS,
		},
	}
}

func (b *ProposalBuilder) ProposalID(id string) *ProposalBuilder {
	b.proposal.ProposalId = id
	return b
}

func (b *ProposalBuilder) Barrier(barrier v1.CommitBarrier) *ProposalBuilder {
	b.proposal.Barrier = barrier
	return b
}

func (b *ProposalBuilder) Snapshot(data []byte, bizStateVersion string) *ProposalBuilder {
	b.proposal.NewExactSnapshot = data
	b.proposal.NewExactSnapshotArtifactRef = ""
	b.proposal.BizStateVersion = bizStateVersion
	return b
}

func (b *ProposalBuilder) SnapshotArtifactRef(ref, bizStateVersion string) *ProposalBuilder {
	b.proposal.NewExactSnapshot = nil
	b.proposal.NewExactSnapshotArtifactRef = ref
	b.proposal.BizStateVersion = bizStateVersion
	return b
}

// ExactSnapshotSpill stores data inline when len(data) <= v1.MaxExactSnapshotBytes,
// otherwise invokes spill(ctx, proposalID, data) to upload an immutable artifact reference.
func (b *ProposalBuilder) ExactSnapshotSpill(
	ctx context.Context,
	data []byte,
	bizStateVersion string,
	spill func(ctx context.Context, proposalID string, data []byte) (string, error),
) *ProposalBuilder {
	if b.err != nil {
		return b
	}
	if len(data) <= v1.MaxExactSnapshotBytes {
		return b.Snapshot(data, bizStateVersion)
	}
	if spill == nil {
		b.err = errors.New("sdk/go/kernel: exact snapshot exceeds 64 KiB and no artifact uploader is configured")
		return b
	}
	ref, err := spill(ctx, b.proposal.GetProposalId(), data)
	if err != nil {
		b.err = err
		return b
	}
	if !strings.HasPrefix(ref, "artifact://") || ref == "artifact://" {
		b.err = errors.New("sdk/go/kernel: invalid snapshot artifact reference")
		return b
	}
	return b.SnapshotArtifactRef(ref, bizStateVersion)
}

func (b *ProposalBuilder) AddIntent(intent *v1.EffectIntent) *ProposalBuilder {
	if b.err != nil {
		return b
	}
	if intent == nil {
		b.err = errors.New("sdk/go/kernel: nil effect intent")
		return b
	}
	b.proposal.Intents = append(b.proposal.Intents, intent)
	return b
}

func (b *ProposalBuilder) Output(intentID, recipient, text string) *ProposalBuilder {
	if b.err != nil {
		return b
	}
	intent, err := NewOutputIntent(intentID, recipient, text)
	if err != nil {
		b.err = err
		return b
	}
	b.proposal.Intents = append(b.proposal.Intents, intent)
	return b
}

func (b *ProposalBuilder) Capability(intentID, capabilityID, capabilityVersion, recipient, resource string, params any, projection *v1.SafetyProjection) *ProposalBuilder {
	if b.err != nil {
		return b
	}
	intent, err := NewCapabilityIntent(intentID, capabilityID, capabilityVersion, recipient, resource, params, projection)
	if err != nil {
		b.err = err
		return b
	}
	b.proposal.Intents = append(b.proposal.Intents, intent)
	return b
}

func (b *ProposalBuilder) Cancel(intentID, targetEffectID string) *ProposalBuilder {
	if b.err != nil {
		return b
	}
	intent, err := NewCancelIntent(intentID, targetEffectID)
	if err != nil {
		b.err = err
		return b
	}
	b.proposal.Intents = append(b.proposal.Intents, intent)
	return b
}

func (b *ProposalBuilder) Continue() *ProposalBuilder {
	b.proposal.Control = &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE}
	return b
}

func (b *ProposalBuilder) WaitEffects(effectIDs ...string) *ProposalBuilder {
	b.proposal.Control = &v1.WaitOrDone{
		Kind:      v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS,
		EffectIds: effectIDs,
	}
	return b
}

func (b *ProposalBuilder) WaitTimer(resumeAt time.Time) *ProposalBuilder {
	b.proposal.Control = &v1.WaitOrDone{
		Kind:     v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER,
		ResumeAt: timestamppb.New(resumeAt.UTC()),
	}
	return b
}

func (b *ProposalBuilder) Done() *ProposalBuilder {
	b.proposal.Control = &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE}
	return b
}

func (b *ProposalBuilder) Fail(code string) *ProposalBuilder {
	b.proposal.Control = &v1.WaitOrDone{
		Kind:        v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL,
		FailureCode: code,
	}
	return b
}

// Build validates and returns the finalized v1.Proposal.
func (b *ProposalBuilder) Build() (*v1.Proposal, error) {
	if b.err != nil {
		return nil, b.err
	}
	if b.proposal.Control == nil {
		return nil, errors.New("sdk/go/kernel: proposal control is required (call Done, Continue, WaitEffects, WaitTimer, or Fail)")
	}
	return b.proposal, nil
}
