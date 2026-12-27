package service_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
)

// 提案冲突和重新决策都向同一个执行返回仍然有效的事实。重答保留日志序号，
// 已被替代的答案只留在日志中，不能经冲突响应重新进入下一轮上下文。
func TestProposalConflictAfterRedo(t *testing.T) {
	ctx := t.Context()
	s, sid, _ := executionService(t)
	st, err := s.Store.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	input := model.TextBlocks("原问题")
	if err := s.Store.Commit(ctx, st,
		&v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "first", InputId: "input", Input: input}}},
		&v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: "first", ExecEpoch: 1, BizVersion: "v1"}}},
		&v2.Event{Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
			ExecId: "first", ProposalId: "p1", ExecEpoch: 1, StateRev: 1, ConsumedSeq: st.Seq + 2,
			ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
		}}},
		&v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "second", InputId: "redo", RedoOf: "first", Input: input}}},
	); err != nil {
		t.Fatal(err)
	}
	req, err := s.BuildDecideRequest(ctx, st, "exec")
	if err != nil {
		t.Fatal(err)
	}
	consumed := baseProposal().ConsumedSeq
	var want []*v2.Event
	for _, fact := range req.NewFacts {
		if fact.Seq > consumed {
			want = append(want, fact)
		}
	}
	if len(want) != 1 || want[0].GetInputAccepted().GetExecId() != "second" {
		t.Fatalf("重答后决策事实错误: %v", want)
	}
	hidden := &v2.SupersededFactRange{FromSeq: consumed + 1, ThroughSeq: st.Seq - 1}
	if len(req.SupersededFacts) != 1 || !proto.Equal(req.SupersededFacts[0], hidden) {
		t.Fatalf("重答区间错误: %v", req.SupersededFacts)
	}
	server := httptest.NewServer(orchestrator.NewServerMux(orchestrator.DecideFunc(func(_ context.Context, got *v2.DecideRequest) (*v2.Proposal, error) {
		if !proto.Equal(got, req) {
			t.Error("决策视图在 HTTP 往返中发生变化")
		}
		p := baseProposal()
		p.ConsumedSeq = got.FactsThrough
		return p, nil
	}), "", nil))
	defer server.Close()
	client := orchestrator.Client{URL: server.URL}
	if p, err := client.HandleDecide(ctx, req); err != nil || p.GetConsumedSeq() != st.Seq {
		t.Fatalf("编排 SDK 无法接收重答后的决策请求: %v", err)
	}
	for _, name := range []string{"terminal", "effect"} {
		t.Run(name, func(t *testing.T) {
			p := baseProposal()
			if name == "terminal" {
				p.Control.Kind = v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE
			} else {
				p.Intents = []*v2.EffectIntent{{IntentId: "send", Kind: v2.EffectKind_EFFECT_KIND_OUTPUT}}
			}
			res, err := s.SubmitProposal(ctx, sid, p, nil)
			if !errors.Is(err, service.ErrConflict) || res.GetRejectionCode() != "unconsumed_facts" ||
				res.GetFactsThrough() != st.Seq || res.GetStateRev() != req.StateRev ||
				len(res.GetSupersededFacts()) != 1 || !proto.Equal(res.SupersededFacts[0], hidden) ||
				len(res.GetNewFacts()) != 1 || !proto.Equal(res.NewFacts[0], want[0]) {
				t.Fatalf("重答后冲突返回 %d 条事实，日志上界 %d，错误 %v", len(res.GetNewFacts()), res.GetFactsThrough(), err)
			}
		})
	}
}
