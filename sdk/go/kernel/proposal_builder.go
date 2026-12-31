package kernel

import (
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
func LastUserText(req *v1.DecideRequest) string {
	facts := req.GetNewFacts()
	for i := len(facts) - 1; i >= 0; i-- {
		acc := facts[i].GetInputAccepted()
		if acc == nil {
			continue
		}
		var text strings.Builder
		for _, block := range acc.GetInput() {
			text.WriteString(block.GetText().GetText())
		}
		if text.Len() > 0 {
			return text.String()
		}
	}
	return ""
}

// SuccessfulInlineResult returns a complete inline body for the latest successful
// evidence of effectID in this request. A nil result requires further inspection.
// The caller must still validate the business meaning of the returned content.
func SuccessfulInlineResult(req *v1.DecideRequest, effectID string) *v1.EffectResultBody {
	if effectID == "" {
		return nil
	}
	var latest *v1.EffectEvidenceRecorded
	for _, fact := range req.GetNewFacts() {
		if ev := fact.GetEffectEvidenceRecorded(); ev.GetEffectId() == effectID {
			latest = ev
		}
	}
	if latest.GetOutcomeKnowledge() != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED ||
		latest.EvidenceRef == "" || latest.EvidenceSha256 == "" {
		return nil
	}
	var body *v1.EffectResultBody
	for _, result := range req.GetEffectResults() {
		if result.GetEffectId() != effectID || result.EvidenceRef != latest.EvidenceRef || result.EvidenceSha256 != latest.EvidenceSha256 {
			continue
		}
		if body != nil || result.InlineOmitted || result.InlineBody == nil || result.InlineBody.IsError || result.InlineBody.Truncated {
			return nil
		}
		body = result.InlineBody
	}
	return body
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

// NewCancelIntent builds an EFFECT_KIND_CANCEL intent targeting an existing effect ID.
func NewCancelIntent(intentID, targetEffectID string) (*v1.EffectIntent, error) {
	if intentID == "" || targetEffectID == "" {
		return nil, errors.New("sdk/go/kernel: intentID and targetEffectID are required")
	}
	return &v1.EffectIntent{
		IntentId:       intentID,
		Kind:           v1.EffectKind_EFFECT_KIND_CANCEL,
		TargetEffectId: targetEffectID,
	}, nil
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
