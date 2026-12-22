package stdloop_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/stdloop"
	"yanshi/internal/model"
	"yanshi/internal/modelgw"
	"yanshi/internal/runtime/decisionstep"
	"yanshi/internal/usage"
)

type modelFunc func(context.Context, *model.Request, func(model.Delta)) (*model.Response, error)

func (f modelFunc) Generate(ctx context.Context, req *model.Request, delta func(model.Delta)) (*model.Response, error) {
	return f(ctx, req, delta)
}

type summaryIO struct {
	ref, body string
}

func (s *summaryIO) Read(_ context.Context, _, ref string) ([]byte, error) {
	if ref != s.ref {
		return nil, errors.New("unknown summary")
	}
	return []byte(s.body), nil
}

func (s *summaryIO) Publish(_ context.Context, _ *v1.DecideRequest, id string, through uint64, body []byte) (*v1.SummaryProposal, error) {
	s.ref, s.body = "artifact://summary", string(body)
	return &v1.SummaryProposal{SummaryId: id, StrategyVersion: "stdloop.v1", FromSeq: 1, ThroughSeq: through, SummaryRef: s.ref}, nil
}

func managedSummaryRequest() *v1.DecideRequest {
	return &v1.DecideRequest{SessionId: "s", ExecId: "e", BizVersion: "v1", ExecEpoch: 1, FactsThrough: 2, AllowedModels: []string{"test/model"},
		OptionalMeta: map[string]string{"end_user": "user"}, NewFacts: []*v1.Event{
			{SessionId: "s", Seq: 1, Payload: &v1.Event_Steered{Steered: &v1.Steered{Input: model.TextBlocks("older input")}}},
			{SessionId: "s", Seq: 2, Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: "e", Input: model.TextBlocks("active input")}}},
		}}
}

func TestInvalidSummaryCannotAdvanceManagedCheckpoint(t *testing.T) {
	summaries := &summaryIO{}
	run := stdloop.Loop{Summaries: summaries,
		Model: modelFunc(func(_ context.Context, _ *model.Request, _ func(model.Delta)) (*model.Response, error) {
			return &model.Response{Content: model.TextBlocks("我先核对数据。"), ToolCalls: []*v1.ToolCall{{Capability: "calc"}}}, nil
		}),
		Resolve: func(_ context.Context, req *v1.DecideRequest) (decisionstep.Step, error) {
			step := stdloop.FactStep(req, "instructions", agentdef.Context{Window: 8192, CompactAt: 0.75, KeepRecent: 32})
			step.ForceCompact = true
			return step, nil
		}}
	if p, err := run.HandleDecide(t.Context(), managedSummaryRequest()); err == nil || len(p.GetSummaries()) != 0 || summaries.ref != "" {
		t.Fatalf("未完成的摘要不能发布: %+v, %v", p, err)
	}
}

func TestStdloopManagedSummaryKeepsExactStateSeparate(t *testing.T) {
	summaries := &summaryIO{}
	cfg := agentdef.Context{Window: 8192, CompactAt: 0.75, KeepRecent: 32}
	uses := usage.NewMem()
	gw := &modelgw.Gateway{
		Meter: &usage.Meter{Store: uses, Prices: &usage.PriceList{}},
		Model: modelFunc(func(_ context.Context, req *model.Request, _ func(model.Delta)) (*model.Response, error) {
			if strings.Contains(model.Text(req.Messages[len(req.Messages)-1].Content), "【上下文压缩】") {
				return &model.Response{Content: model.TextBlocks("summary text"), Usage: &v1.Usage{InputTokens: 2}}, nil
			}
			if len(req.Messages) != 2 || !strings.Contains(model.Text(req.Messages[0].Content), "summary text") ||
				model.Text(req.Messages[1].Content) != "active input" {
				t.Fatalf("restored model context = %v", req.Messages)
			}
			return &model.Response{Content: model.TextBlocks("complete"), Usage: &v1.Usage{InputTokens: 3}}, nil
		}),
	}
	run := stdloop.Loop{Summaries: summaries,
		Resolve: func(_ context.Context, req *v1.DecideRequest) (decisionstep.Step, error) {
			step := stdloop.FactStep(req, "instructions", cfg)
			step.ForceCompact = req.GetStateRev() == 0
			step.Model = modelFunc(func(ctx context.Context, req *model.Request, d func(model.Delta)) (*model.Response, error) {
				return gw.Generate(ctx, modelgw.Admission{
					Scope:         usage.Scope{BusinessLine: "biz", SessionID: "s", EndUser: "user"},
					AllowedModels: []string{"test/model"},
				}, req, d)
			})
			return step, nil
		}}

	req := managedSummaryRequest()
	p, err := run.HandleDecide(t.Context(), req)
	if err != nil || p.GetControl().GetKind() != v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_CONTINUE ||
		len(p.GetSummaries()) != 1 || p.GetSummaries()[0].GetThroughSeq() != 1 || len(p.GetNewExactSnapshot()) != 0 {
		t.Fatalf("summary proposal = %v, %v", p, err)
	}
	now := time.Now()
	query := usage.Query{BusinessLine: "biz", GroupBy: usage.ByModel, From: now.Add(-time.Hour), To: now.Add(time.Hour)}
	rows, err := uses.Report(t.Context(), query)
	if err != nil || len(rows) != 1 || rows[0].Calls != 1 || rows[0].InputTokens != 2 {
		t.Fatalf("摘要用量 %v，错误 %v", rows, err)
	}
	req.StateRev = 1
	req.ValidSummaries = []*v1.SummaryCheckpointMeta{{
		SummaryId: p.GetSummaries()[0].GetSummaryId(), BizVersion: "v1", StrategyVersion: "stdloop.v1",
		SummaryRef: p.GetSummaries()[0].GetSummaryRef(), FromSeq: 1, ThroughSeq: 1,
	}}
	p, err = run.HandleDecide(t.Context(), req)
	if err != nil || p.GetControl().GetKind() != v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE ||
		len(p.GetIntents()) != 1 || p.GetIntents()[0].GetSafetyProjection().GetPayloadSha256() == "" {
		t.Fatalf("restored proposal = %v, %v", p, err)
	}
	rows, err = uses.Report(t.Context(), query)
	if err != nil || len(rows) != 1 || rows[0].Calls != 2 || rows[0].InputTokens != 5 {
		t.Fatalf("摘要与主模型用量 %v，错误 %v", rows, err)
	}

}

func TestStdloopSummaryDeduplicatesToolCheckpointAfterRecovery(t *testing.T) {
	summaries := &summaryIO{}
	cfg := agentdef.Context{Window: 8192, CompactAt: 0.75}
	calls := 0
	run := stdloop.Loop{Summaries: summaries,
		Resolve: func(_ context.Context, req *v1.DecideRequest) (decisionstep.Step, error) {
			step := stdloop.FactStep(req, "instructions", cfg)
			step.ForceCompact = req.GetStateRev() == 2
			return step, nil
		},
		Model: modelFunc(func(_ context.Context, req *model.Request, _ func(model.Delta)) (*model.Response, error) {
			calls++
			switch calls {
			case 1, 2:
				return &model.Response{ToolCalls: []*v1.ToolCall{{Capability: "lookup", ArgumentsJson: "{}"}}}, nil
			case 3:
				msgs := req.Messages
				if len(msgs) != 6 || model.Text(msgs[0].Content) != "old input" ||
					!strings.Contains(model.Text(msgs[2].Content), "effect-1") ||
					!strings.Contains(model.Text(msgs[4].Content), "effect-2") ||
					!strings.Contains(model.Text(msgs[5].Content), "【上下文压缩】") {
					t.Fatalf("summary model context = %v", msgs)
				}
				return &model.Response{Content: model.TextBlocks("summary of both calls")}, nil
			case 4:
				msgs := req.Messages
				if len(msgs) != 2 || !strings.Contains(model.Text(msgs[0].Content), "summary of both calls") ||
					model.Text(msgs[1].Content) != "uncovered input" {
					t.Fatalf("resumed model context = %v", msgs)
				}
				return &model.Response{Content: model.TextBlocks("complete")}, nil
			default:
				return nil, errors.New("unexpected extra model call")
			}
		})}
	req := &v1.DecideRequest{SessionId: "s", ExecId: "e", BizVersion: "v1", ExecEpoch: 1, FactsThrough: 1, AllowedModels: []string{"test/model"},
		OptionalMeta: map[string]string{"end_user": "user", "recipient.lookup": "adapter", "resource.lookup": "records"},
		Capabilities: []*v1.CapabilitySummary{{CapabilityId: "lookup", CapabilityVersion: "v1", ParamsSchemaJson: []byte("{}")}},
		NewFacts: []*v1.Event{{SessionId: "s", Seq: 1, Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{
			RunId: "e", Input: model.TextBlocks("old input"),
		}}}},
	}
	for turn := 1; turn <= 2; turn++ {
		p, err := run.HandleDecide(t.Context(), req)
		if err != nil || p.GetControl().GetKind() != v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS || len(p.GetNewExactSnapshot()) == 0 {
			t.Fatalf("tool proposal %d = %v, %v", turn, p, err)
		}
		effectID := fmt.Sprintf("effect-%d", turn)
		req.StateRev = uint64(turn)
		req.BizStateVersion, req.ExactSnapshot, req.ConsumedSeq = p.GetBizStateVersion(), p.GetNewExactSnapshot(), p.GetConsumedSeq()
		req.FactsThrough = req.ConsumedSeq + 2
		req.NewFacts = []*v1.Event{
			{SessionId: "s", Seq: req.ConsumedSeq + 1, Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
				ExecId: "e", ProposalId: p.GetProposalId(), WaitEffectIds: []string{effectID},
			}}},
			{SessionId: "s", Seq: req.FactsThrough, Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
				EffectId: effectID, OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
			}}},
		}
	}

	through := req.GetFactsThrough()
	req.FactsThrough++
	req.NewFacts = append(req.NewFacts, &v1.Event{SessionId: "s", Seq: req.FactsThrough, Payload: &v1.Event_Steered{
		Steered: &v1.Steered{RunId: "e", Input: model.TextBlocks("uncovered input")},
	}})
	compacted, err := run.HandleDecide(t.Context(), req)
	if err != nil || len(compacted.GetSummaries()) != 1 ||
		compacted.GetSummaries()[0].GetThroughSeq() != through ||
		compacted.GetConsumedSeq() != req.GetConsumedSeq() || !bytes.Equal(compacted.GetNewExactSnapshot(), req.GetExactSnapshot()) {
		t.Fatalf("compaction did not preserve the exact checkpoint: %v, %v", compacted, err)
	}

	req.StateRev++
	record := compacted.GetSummaries()[0]
	req.ValidSummaries = []*v1.SummaryCheckpointMeta{{
		SummaryId: record.GetSummaryId(), BizVersion: req.GetBizVersion(), StrategyVersion: record.GetStrategyVersion(),
		SummaryRef: record.GetSummaryRef(), FromSeq: record.GetFromSeq(), ThroughSeq: record.GetThroughSeq(),
	}}
	p, err := run.HandleDecide(t.Context(), req)
	if err != nil || p.GetControl().GetKind() != v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE || calls != 4 {
		t.Fatalf("resumed proposal = %v, %v, model calls = %d", p, err, calls)
	}
}

func TestStdloopRejectsUnknownVersionWithEmptySnapshot(t *testing.T) {
	modelCalls := 0
	loop := stdloop.Loop{
		Resolve: func(_ context.Context, req *v1.DecideRequest) (decisionstep.Step, error) {
			return decisionstep.Step{Request: req}, nil
		},
		Model: modelFunc(func(context.Context, *model.Request, func(model.Delta)) (*model.Response, error) {
			modelCalls++
			return &model.Response{}, nil
		}),
	}
	req := &v1.DecideRequest{BizStateVersion: "unknown", AllowedModels: []string{"test/model"}}
	if _, err := loop.HandleDecide(t.Context(), req); err == nil || modelCalls != 0 {
		t.Fatalf("unknown state version: error = %v, model calls = %d", err, modelCalls)
	}
	req.BizStateVersion = "stdloop.v1"
	if _, err := loop.HandleDecide(t.Context(), req); err != nil || modelCalls != 1 {
		t.Fatalf("known version with empty state: error = %v, model calls = %d", err, modelCalls)
	}
}

func memoryRequest(raw, redo string) *v1.DecideRequest {
	return &v1.DecideRequest{SessionId: "sid", ExecId: "exec", ExecEpoch: 1, FactsThrough: 2, AllowedModels: []string{"test/model"},
		OptionalMeta: map[string]string{"end_user": "u", "recipient.lookup": "adapter", "resource.lookup": "file",
			"recipient.memory_save": "memory", "resource.memory_save": "user"},
		Capabilities: []*v1.CapabilitySummary{{CapabilityId: "lookup", CapabilityVersion: "v1"}, {CapabilityId: "memory_save", CapabilityVersion: "v1"}},
		NewFacts: []*v1.Event{
			{Seq: 1, Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: "run", RedoOf: redo, Input: model.TextBlocks(raw)}}},
			{Seq: 2, Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "exec", RunId: "run"}}},
		},
	}
}

func advanceMemoryRequest(req *v1.DecideRequest, p *v1.Proposal) {
	req.StateRev++
	req.BizStateVersion, req.ExactSnapshot, req.ConsumedSeq = p.GetBizStateVersion(), p.GetNewExactSnapshot(), p.GetConsumedSeq()
	req.FactsThrough = req.ConsumedSeq + 2
	req.NewFacts = []*v1.Event{
		{Seq: req.ConsumedSeq + 1, Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
			ExecId: "exec", ProposalId: p.GetProposalId(), WaitEffectIds: []string{"effect"},
		}}},
		{Seq: req.FactsThrough, Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
			EffectId: "effect", OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
		}}},
	}
}

func TestDeclinedMemorySurvivesToolCheckpoint(t *testing.T) {
	for _, redo := range []string{"", "old"} {
		t.Run("redo="+redo, func(t *testing.T) {
			var turn int
			l := stdloop.Loop{
				Resolve: func(_ context.Context, req *v1.DecideRequest) (decisionstep.Step, error) {
					return stdloop.FactStep(req, "", agentdef.Context{}), nil
				},
				Model: modelFunc(func(_ context.Context, req *model.Request, _ func(model.Delta)) (*model.Response, error) {
					turn++
					if len(req.Tools) != 1 || req.Tools[0].Name != "lookup" {
						t.Errorf("turn %d: declined tool advertised", turn)
					}
					if turn == 1 {
						return &model.Response{ToolCalls: []*v1.ToolCall{{Capability: "lookup", ArgumentsJson: "{}"}}}, nil
					}
					return &model.Response{ToolCalls: []*v1.ToolCall{{Capability: "memory_save", ArgumentsJson: `{"category":"preference","content":"热茶"}`}}}, nil
				}),
			}
			req := memoryRequest("查询热茶，不保存任何信息。", redo)
			first, err := l.HandleDecide(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			advanceMemoryRequest(req, first)
			second, err := l.HandleDecide(t.Context(), req)
			if err != nil || turn != 2 || second.GetControl().GetKind() != v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE ||
				len(second.GetIntents()) != 1 || second.GetIntents()[0].GetKind() != v1.EffectKind_EFFECT_KIND_OUTPUT {
				t.Fatalf("restored denial lost: err=%v, turn=%d, control=%v", err, turn, second.GetControl())
			}
		})
	}
}

func TestMemoryCheckpointCompatibility(t *testing.T) {
	for _, tc := range []struct {
		version, state string
		valid          bool
	}{
		{"stdloop.v1", `[{"EventSeq":1,"Selector":"text:0","Text":"不保存任何信息"}]`, true},
		{"stdloop.v1", `{}`, false},
		{"stdloop.v2", `null`, false},
		{"stdloop.v2", `{"hide_save":true}`, false},
	} {
		req := memoryRequest("查一下茶叶。", "")
		req.BizStateVersion = tc.version
		var err error
		req.ExactSnapshot, err = proto.Marshal(&v1.LoopStepRequest{RunId: "run", State: []byte(tc.state)})
		if err != nil {
			t.Fatal(err)
		}
		var called bool
		l := stdloop.Loop{
			Resolve: func(_ context.Context, r *v1.DecideRequest) (decisionstep.Step, error) {
				return stdloop.FactStep(r, "", agentdef.Context{}), nil
			},
			Model: modelFunc(func(_ context.Context, r *model.Request, _ func(model.Delta)) (*model.Response, error) {
				called = true
				return &model.Response{ToolCalls: []*v1.ToolCall{{Capability: "memory_save", ArgumentsJson: "{}"}}}, nil
			}),
		}
		p, err := l.HandleDecide(t.Context(), req)
		if called != tc.valid || (err == nil) != tc.valid || tc.valid && p.GetControl().GetKind() != v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE {
			t.Fatalf("state %s %s: called=%t, err=%v, control=%v", tc.version, tc.state, called, err, p.GetControl())
		}
	}
}

func TestStdloopMemorySourceSurvivesCheckpoint(t *testing.T) {
	const raw = "  我喜欢喝无糖茶。\n"
	const original = `{"category":"preference","content":"用户喜欢喝无糖茶"}`
	var turn int
	l := stdloop.Loop{
		Resolve: func(_ context.Context, req *v1.DecideRequest) (decisionstep.Step, error) {
			return stdloop.FactStep(req, "", agentdef.Context{}), nil
		},
		Model: modelFunc(func(_ context.Context, req *model.Request, _ func(model.Delta)) (*model.Response, error) {
			turn++
			switch turn {
			case 1:
				return &model.Response{ToolCalls: []*v1.ToolCall{{Capability: "lookup", ArgumentsJson: "{}"}}}, nil
			case 2:
				return &model.Response{ToolCalls: []*v1.ToolCall{{Capability: "memory_save", ArgumentsJson: original}}}, nil
			default:
				for _, msg := range req.Messages {
					for _, call := range msg.ToolCalls {
						if call.GetCapability() == "memory_save" && (call.GetArgumentsJson() != original ||
							call.GetSourceBinding() != nil || call.GetSourceBoundArgumentsJson() != "") {
							t.Fatal("model did not receive the original call shape")
						}
					}
				}
				return &model.Response{}, nil
			}
		}),
	}
	req := memoryRequest(raw, "")
	first, err := l.HandleDecide(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	advanceMemoryRequest(req, first)
	second, err := l.HandleDecide(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	intent := second.GetIntents()[0]
	final, ok := decisionstep.ParseSourceWriteParams(intent.GetParamsJson())
	if !ok || final.Content != raw || intent.GetSourceBinding().GetEventSeq() != 1 || string(intent.GetModelParamsJson()) != original {
		t.Fatal("restored source did not bind the raw text and original parameters")
	}
	advanceMemoryRequest(req, second)
	if _, err = l.HandleDecide(t.Context(), req); err != nil {
		t.Fatal(err)
	}
}

func TestStdloopRendersAttestedCaptureWithoutApp(t *testing.T) {
	segment := &v1.CaptureSegment{Ref: "0.0", Speaker: v1.Speaker_SPEAKER_WEARER, Text: "完整原话"}
	req := &v1.DecideRequest{AllowedModels: []string{"test/model"}, NewFacts: []*v1.Event{
		{Payload: &v1.Event_ToolResult{ToolResult: &v1.ToolResult{CallId: "read", Attested: true, Content: []*v1.ContentBlock{
			{Kind: &v1.ContentBlock_Capture{Capture: segment}},
		}}}},
	}}
	const want = "[佩戴者] 完整原话\n"
	for _, tc := range []struct {
		name   string
		budget int
		want   string
	}{
		{name: "展开", budget: model.EstimateText(want), want: want},
		{name: "整段截断", budget: model.EstimateText(want) - 1, want: fmt.Sprintf("\n[已截断：原始约 %d tokens]", model.EstimateText(want))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			step := stdloop.FactStep(req, "", agentdef.Context{Window: 8192, CompactAt: 0.75, MaxToolResult: tc.budget})
			plan, err := (stdloop.Loop{}).PrepareExecution(t.Context(), step)
			if err != nil {
				t.Fatal(err)
			}
			messages := plan.Request.Messages
			if len(messages) != 1 || messages[0].ToolCallID != "read" || model.Text(messages[0].Content) != tc.want {
				t.Fatalf("模型消息 = %v，预期正文 %q", messages, tc.want)
			}
		})
	}
}
