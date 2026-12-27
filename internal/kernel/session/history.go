package session

import (
	"context"
	"errors"
	"slices"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
)

// 只有单纯的可信来源可以折叠。带工件、强制约束或外部来源的输出保留原始
// 授权上下文，包含尚未识别的约束。需要正文的调用方按固定水位读取原日志。
func (s *State) recordOutput(e *v2.Event) {
	t := historyEventTaint(e)
	provenance := t.Provenance
	t.Provenance = v2.Provenance_PROVENANCE_UNSPECIFIED
	if !isEmptyTaint(t) || len(EventArtifactRefs(e)) > 0 || hasDisclosureConstraint(policy.TaintContext{Provenance: provenance}) {
		s.ContextFacts = append(s.ContextFacts, e)
		return
	}
	previous := s.compactedDisclosure.GetProvenance()
	if provenance == previous || provenance == v2.Provenance_PROVENANCE_UNSPECIFIED {
		return
	}
	combined := policy.Merge(policy.TaintContext{Provenance: previous}, policy.TaintContext{Provenance: provenance}).Provenance
	if combined != previous {
		if s.compactedDisclosure == nil {
			s.compactedDisclosure = &v2.EventEnvelope{}
		} else {
			s.compactedDisclosure = proto.CloneOf(s.compactedDisclosure)
		}
		s.compactedDisclosure.Provenance = combined
	}
}

func (tr EffectTrack) archiveDisclosure() bool {
	return tr.disclosureSeq != 0 && tr.OutcomeSeq > tr.disclosureSeq &&
		(tr.OutcomeKnowledge == v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED ||
			tr.OutcomeKnowledge == v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED ||
			tr.OutcomeKnowledge == v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW)
}

// EffectDisclosure 沿提案位置读取已结算效果的披露证据。位置只用于定位，
// 还须核对会话、执行、效果与声明的批次，调用方继续校验摘要和来源。
func (s *State) EffectDisclosure(ctx context.Context, log eventlog.Log, id string) ([]byte, error) {
	track := s.EffectStates.Get(id)
	if len(track.disclosure) > 0 || track.disclosureSeq == 0 {
		return track.disclosure, nil
	}
	seq := track.disclosureSeq
	if seq > s.Seq || log == nil || track.ownerID == "" {
		return nil, errors.New("session: invalid disclosure reference")
	}
	rows, err := log.Read(ctx, s.SessionID, seq-1, 1)
	if err != nil {
		return nil, err
	}
	if len(rows) != 1 || rows[0].GetSessionId() != s.SessionID || rows[0].GetSeq() != seq {
		return nil, errors.New("session: missing disclosure proposal")
	}
	e := rows[0]
	proposal := e.GetProposalAccepted()
	if proposal.GetExecId() != track.ownerID || !slices.Contains(proposal.GetEffectIds(), id) {
		return nil, errors.New("session: mismatched disclosure proposal")
	}
	records, err := proposalDisclosures(e, proposal)
	if err != nil || len(records[id]) == 0 {
		return nil, errors.New("session: missing disclosure")
	}
	return records[id], nil
}
