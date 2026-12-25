// Package workflow20 提供 crash_recovery_matrix_test 使用的 20 步确定性测试工作流。
// 受管读取由调用方注入，所有写入均由 L0 内核裁决。
package workflow20

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
)

const (
	Version             = "claims/v1"
	StepCount           = 20
	InheritedDisclosure = "kernel.inherited_disclosure"
)

type Config struct {
	Recipient, ScheduleID, SourceRef, SummaryRef string
	ResumeAt                                     time.Time
	ReadArtifact                                 func(context.Context, *v2.DecideRequest, string) ([]byte, error)
}

type flow struct {
	config Config
	runner orchestrator.Runner
}

func (*flow) SupportedMandatoryKinds() []string { return []string{InheritedDisclosure} }

// ValidateMandatory 识别此流程用到的定时权限上界。所有派发仍由内核校验继承权限。
func ValidateMandatory(c *v2.MandatoryConstraint) bool {
	if c.GetKind() != InheritedDisclosure || c.GetVersion() != 1 {
		return false
	}
	decoder := json.NewDecoder(bytes.NewReader(c.GetValue()))
	decoder.DisallowUnknownFields()
	var scope struct {
		RestrictCapabilities bool `json:"restrict_capabilities"`
		Sources              []struct {
			Kind string `json:"kind"`
			ID   string `json:"id"`
		} `json:"sources"`
	}
	if decoder.Decode(&scope) != nil || !scope.RestrictCapabilities || decoder.Decode(new(any)) != io.EOF {
		return false
	}
	for _, source := range scope.Sources {
		if source.Kind != "input" || source.ID == "" {
			return false
		}
	}
	return true
}

func New(config Config) orchestrator.Decider {
	f := &flow{config: config}
	target := orchestrator.EffectTarget{Recipient: config.Recipient, Resource: "claims"}
	capability := func(name string) orchestrator.StepFunc {
		return func(s *orchestrator.StepContext) error {
			_, err := s.Capability(name, name, "v1", target, []byte("{}"))
			return err
		}
	}
	f.runner.Workflow = (&orchestrator.Workflow{BizVersion: Version, BizStateVersion: "1"}).
		Step("input", acceptInput).
		Step("read_source", func(s *orchestrator.StepContext) error {
			if err := s.Set("source_read_ref", config.SourceRef); err != nil {
				return err
			}
			return recordDigest(s, "source_digest")
		}).
		Step("source_version", func(s *orchestrator.StepContext) error {
			var readRef string
			if ok, err := s.Get("source_read_ref", &readRef); !ok || err != nil || readRef != config.SourceRef {
				return errors.New("已读取的来源版本与当前授权不一致")
			}
			return s.Set("source_version", f.source())
		}).
		Step("model_reservation", func(s *orchestrator.StepContext) error {
			if err := capability("model")(s); err != nil {
				return err
			}
			return s.WaitEffects()
		}).
		Step("model_result", func(s *orchestrator.StepContext) error {
			return recordDigest(s, "model_digest")
		}).
		Parallel("fork", map[string]orchestrator.StepFunc{"coverage": capability("coverage"), "eligibility": capability("eligibility")}).
		Step("child", func(s *orchestrator.StepContext) error {
			if _, err := s.SpawnChild("review", target, []byte(`{"task":"review"}`)); err != nil {
				return err
			}
			return s.WaitEffects()
		}).
		Step("schedule", func(s *orchestrator.StepContext) error {
			if _, err := s.Schedule("deadline", target, []byte(fmt.Sprintf(`{"schedule_id":%q}`, config.ScheduleID))); err != nil {
				return err
			}
			return s.WaitTimer(config.ResumeAt)
		}).
		Step("interaction", func(s *orchestrator.StepContext) error {
			id, err := s.Interaction("confirm", target, []byte(`{"form":"confirm_claim"}`))
			if err != nil {
				return err
			}
			if err := s.Set("interaction", id); err != nil {
				return err
			}
			return s.WaitEffects()
		}).
		Step("single_answer", consumeAnswer).
		Step("timer_fact", func(s *orchestrator.StepContext) error {
			for _, fact := range s.Request.GetNewFacts() {
				if fired := fact.GetScheduleFired(); fired.GetScheduleId() == config.ScheduleID {
					return s.Set("schedule_seq", fact.GetSeq())
				}
			}
			return errors.New("缺少到期事实")
		}).
		Step("join", func(s *orchestrator.StepContext) error {
			return requireSteps(s, "fork", "child", "single_answer", "timer_fact")
		}).
		Step("prepare", func(s *orchestrator.StepContext) error {
			intent, err := payment(target, "transfer")
			if err != nil {
				return err
			}
			id, err := s.Emit("transfer", intent)
			if err != nil {
				return err
			}
			return s.Set("transfer", id)
		}).
		Step("approval", func(s *orchestrator.StepContext) error {
			_, err := effectID(s, "transfer")
			return err
		}).
		Step("dispatch_started", consumeDispatch).
		Step("receiver", func(s *orchestrator.StepContext) error {
			return requireSteps(s, "dispatch_started")
		}).
		Step("cancel", func(s *orchestrator.StepContext) error {
			id, err := effectID(s, "transfer")
			if err != nil {
				return err
			}
			for _, fact := range s.Request.GetNewFacts() {
				if fact.GetEffectCancelRequested().GetEffectId() == id {
					return s.WaitEffects(id)
				}
			}
			return errors.New("缺少取消事实")
		}).
		Step("takeover", consumeOutcome).
		Step("compensate", func(s *orchestrator.StepContext) error {
			return compensate(s, target)
		}).
		Step("done", closeClaim)
	return f
}

func (f *flow) HandleDecide(ctx context.Context, req *v2.DecideRequest) (*v2.Proposal, error) {
	if err := orchestrator.ValidateDecide(req); err != nil {
		return nil, err
	}
	if req.GetBizVersion() != Version {
		return nil, errors.New("不支持的流程版本")
	}
	var digestKey, readRef string
	switch req.GetStateRev() {
	case 1:
		if !strings.HasPrefix(f.config.SourceRef, "artifact://") || f.config.SourceRef == "artifact://" {
			return nil, errors.New("来源必须是受管工件")
		}
		digestKey, readRef = "source_digest", f.config.SourceRef
	case 4:
		var modelEffect string
		for _, fact := range req.GetNewFacts() {
			accepted := fact.GetProposalAccepted()
			if accepted.GetExecId() == req.GetExecId() && accepted.GetStateRev() == req.GetStateRev() &&
				len(accepted.GetEffectIds()) == 1 {
				modelEffect = accepted.GetEffectIds()[0]
			}
			ev := fact.GetEffectEvidenceRecorded()
			if modelEffect != "" && ev.GetEffectId() == modelEffect &&
				ev.GetOutcomeKnowledge() == v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED && ev.GetEvidenceRef() != "" {
				digestKey, readRef = "model_digest", ev.GetEvidenceRef()
			}
		}
	}
	if digestKey != "" && readRef != "" && f.config.ReadArtifact != nil {
		body, err := f.config.ReadArtifact(ctx, req, readRef)
		if err != nil {
			return nil, err
		}
		req = proto.CloneOf(req)
		if req.OptionalMeta == nil {
			req.OptionalMeta = make(map[string]string)
		}
		req.OptionalMeta[digestKey] = fmt.Sprintf("%x", sha256.Sum256(body))
	} else if req.GetStateRev() == 1 || req.GetStateRev() == 4 {
		return nil, errors.New("缺少受管工件或读取授权")
	}
	p, err := f.runner.HandleDecide(ctx, req)
	if err != nil {
		return nil, err
	}
	if req.GetStateRev() == 2 {
		p.Summaries = []*v2.SummaryProposal{{
			SummaryId: p.GetProposalId(), StrategyVersion: Version, FromSeq: 1, ThroughSeq: req.GetFactsThrough(),
			SummaryRef: f.config.SummaryRef, SourceDependencies: []*v2.SourceVersion{f.source()},
		}}
	}
	return p, nil
}

func (f *flow) source() *v2.SourceVersion {
	return &v2.SourceVersion{SourceKind: "artifact", SourceId: strings.TrimPrefix(f.config.SourceRef, "artifact://"),
		SourceEpoch: 1, VersionRef: f.config.SourceRef}
}

func acceptInput(s *orchestrator.StepContext) error {
	for _, fact := range s.Request.GetNewFacts() {
		if input := fact.GetInputAccepted().GetInputId(); input != "" {
			return s.Set("input_id", input)
		}
	}
	return errors.New("缺少已接受的输入 ID")
}

func recordDigest(s *orchestrator.StepContext, key string) error {
	return s.Set(key, s.Request.GetOptionalMeta()[key])
}

func requireSteps(s *orchestrator.StepContext, keys ...string) error {
	for _, key := range keys {
		if !s.Completed(key) {
			return fmt.Errorf("缺少已完成步骤 %s", key)
		}
	}
	return nil
}

func effectID(s *orchestrator.StepContext, key string) (string, error) {
	var intentID string
	ok, err := s.Get(key, &intentID)
	if err != nil || !ok || s.EffectID(intentID) == "" {
		return "", fmt.Errorf("缺少已提交的效果 %s", key)
	}
	return s.EffectID(intentID), nil
}

func consumeAnswer(s *orchestrator.StepContext) error {
	id, err := effectID(s, "interaction")
	if err != nil {
		return err
	}
	for _, fact := range s.Request.GetNewFacts() {
		if response := fact.GetInteractionResponded(); response.GetInteractionId() == id {
			return s.Set("answer", response.GetResponseId())
		}
	}
	return errors.New("缺少胜出的交互响应")
}

func payment(target orchestrator.EffectTarget, name string) (*v2.EffectIntent, error) {
	target.Resource = "claims/" + name
	target.Texts = []string{name + " CAD 100.00"}
	intent := &v2.EffectIntent{Kind: v2.EffectKind_EFFECT_KIND_CAPABILITY, CapabilityId: name, CapabilityVersion: "v1",
		ParamsJson: []byte(`{"amount":"100.00","currency":"CAD","recipient":"claimant"}`)}
	return intent, orchestrator.BindIntent(intent, target)
}

func consumeDispatch(s *orchestrator.StepContext) error {
	id, err := effectID(s, "transfer")
	if err != nil {
		return err
	}
	for _, fact := range s.Request.GetNewFacts() {
		if dispatch := fact.GetEffectDispatched(); dispatch.GetEffectId() == id && dispatch.GetApprovalProofId() != "" {
			return s.Set("dispatch_epoch", dispatch.GetDispatchEpoch())
		}
	}
	return errors.New("缺少已审批的派发事实")
}

func consumeOutcome(s *orchestrator.StepContext) error {
	id, err := effectID(s, "transfer")
	if err != nil {
		return err
	}
	for _, fact := range s.Request.GetNewFacts() {
		ev := fact.GetEffectEvidenceRecorded()
		if ev.GetEffectId() == id {
			switch ev.GetOutcomeKnowledge() {
			case v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED, v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN:
				return s.Set("transfer_outcome", ev.GetOutcomeKnowledge())
			}
		}
	}
	return errors.New("缺少原效果的对账事实")
}

func compensate(s *orchestrator.StepContext, target orchestrator.EffectTarget) error {
	id, err := effectID(s, "transfer")
	if err != nil {
		return err
	}
	var outcome v2.OutcomeKnowledge
	if ok, err := s.Get("transfer_outcome", &outcome); !ok || err != nil {
		return errors.New("缺少已消费的对账结论")
	}
	for _, fact := range s.Request.GetNewFacts() {
		if ev := fact.GetEffectEvidenceRecorded(); ev.GetEffectId() == id {
			outcome = ev.GetOutcomeKnowledge()
		}
	}
	if outcome != v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED {
		return s.Fail("manual_review_required")
	}
	refund, err := payment(target, "refund")
	if err != nil {
		return err
	}
	refundID, err := s.Compensate("refund", id, refund)
	if err != nil {
		return err
	}
	if err := s.Set("refund", refundID); err != nil {
		return err
	}
	outputID, err := s.Output("decision", target, []byte(`{"decision":"compensated"}`))
	if err != nil {
		return err
	}
	if err := s.Set("output", outputID); err != nil {
		return err
	}
	return s.WaitEffects()
}

func closeClaim(s *orchestrator.StepContext) error {
	for _, key := range []string{"refund", "output"} {
		id, err := effectID(s, key)
		if err != nil {
			return err
		}
		succeeded := false
		for _, fact := range s.Request.GetNewFacts() {
			if ev := fact.GetEffectEvidenceRecorded(); ev.GetEffectId() == id {
				succeeded = ev.GetOutcomeKnowledge() == v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED
			}
		}
		if !succeeded {
			return s.Fail("manual_review_required")
		}
	}
	return s.Done()
}
