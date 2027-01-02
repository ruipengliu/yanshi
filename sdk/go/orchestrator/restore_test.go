package orchestrator_test

import (
	"encoding/json"
	"math"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
)

func TestRejectInvalidWorkflowRestoreBeforeRunning(t *testing.T) {
	calls := 0
	count := func(*orchestrator.StepContext) error { calls++; return nil }
	w := (&orchestrator.Workflow{BizVersion: "biz", BizStateVersion: "v1"}).Step("first", count).Step("next", count)
	r := orchestrator.Runner{Workflow: w}
	req := &v1.DecideRequest{SessionId: "s", ExecId: "e", BizVersion: "biz", ExecEpoch: 1}
	p := decide(t, r, req)
	advance(req, p)
	valid := string(p.NewExactSnapshot)
	change := func(old, replacement string) string {
		if !strings.Contains(valid, old) {
			t.Fatalf("快照缺少测试字段 %q", old)
		}
		return strings.Replace(valid, old, replacement, 1)
	}
	for name, raw := range map[string]string{
		"null": "null", "empty": "{}", "missing-cursor": change(`"cursor":1,`, ""),
		"null-cursor":       change(`"cursor":1`, `"cursor":null`),
		"duplicate":         change(`"cursor":1`, `"cursor":1,"cursor":0`),
		"unknown-case":      change(`"cursor":1`, `"cursor":1,"Cursor":0`),
		"missing-completed": change(`"completed":{"first":true},`, ""),
		"unknown-step":      change(`"first":true`, `"other":true`),
		"invalid-completed": change(`"first":true`, `"first":false`),
		"missing-values":    change(`"values":{},`, ""),
		"missing-proposal":  change(p.ProposalId, ""), "another-proposal": change(p.ProposalId, "other"),
		"unknown":  change(`"values":{}`, `"values":{},"extra":true`),
		"trailing": valid + " {}",
	} {
		t.Run(name, func(t *testing.T) {
			for _, spill := range []bool{false, true} {
				bad := proto.CloneOf(req)
				bad.ExactSnapshot = []byte(raw)
				if spill {
					bad.ExactSnapshotArtifactRef = "artifact://bad"
					r.Reader = snapshots{bad.ExactSnapshotArtifactRef: bad.ExactSnapshot}
					bad.ExactSnapshot = nil
				}
				before := calls
				if got, err := r.HandleDecide(t.Context(), bad); err == nil || got != nil || calls != before {
					t.Errorf("损坏快照被恢复，外置=%t，步骤调用=%d，错误=%v", spill, calls-before, err)
				}
			}
		})
	}
	if got := decide(t, r, req); got.GetControl().GetKind() != v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE {
		t.Fatal("原始快照无法恢复")
	}
}

func TestRejectBrokenEffectMappings(t *testing.T) {
	w := (&orchestrator.Workflow{BizVersion: "biz", BizStateVersion: "v1"}).
		Step("emit", func(s *orchestrator.StepContext) error {
			for _, key := range []string{"a", "b"} {
				if _, err := s.Emit(key, &v1.EffectIntent{Kind: v1.EffectKind_EFFECT_KIND_OUTPUT}); err != nil {
					return err
				}
			}
			return s.WaitEffects()
		}).Step("finish", func(s *orchestrator.StepContext) error { return s.Done() })
	r := orchestrator.Runner{Workflow: w}
	req := &v1.DecideRequest{SessionId: "s", ExecId: "e", BizVersion: "biz", ExecEpoch: 1}
	p := decide(t, r, req)
	advance(req, p, "e1", "e2")
	for name, mutate := range map[string]func(*v1.DecideRequest){
		"missing":          func(d *v1.DecideRequest) { d.NewFacts[0].Payload = nil },
		"empty-effect":     func(d *v1.DecideRequest) { d.NewFacts[0].GetProposalAccepted().EffectIds[0] = "" },
		"duplicate-effect": func(d *v1.DecideRequest) { d.NewFacts[0].GetProposalAccepted().EffectIds[1] = "e1" },
		"duplicate-intent": func(d *v1.DecideRequest) {
			d.ExactSnapshot = []byte(strings.Replace(string(d.ExactSnapshot), p.Intents[1].IntentId, p.Intents[0].IntentId, 1))
		},
		"empty-intent": func(d *v1.DecideRequest) {
			d.ExactSnapshot = []byte(strings.Replace(string(d.ExactSnapshot), p.Intents[1].IntentId, "", 1))
		},
	} {
		t.Run(name, func(t *testing.T) {
			d := proto.CloneOf(req)
			mutate(d)
			if _, err := r.HandleDecide(t.Context(), d); err == nil {
				t.Fatal("接受了错误的意图映射")
			}
		})
	}
	decide(t, r, req)
}

func TestRejectInvalidWorkflowBeforeFirstStep(t *testing.T) {
	for name, setup := range map[string]func(*orchestrator.Workflow){
		"nil-chooser":    func(w *orchestrator.Workflow) { w.Branch("route", nil) },
		"nil-branch":     func(w *orchestrator.Workflow) { w.Parallel("split", map[string]orchestrator.StepFunc{"a": nil}) },
		"empty-branches": func(w *orchestrator.Workflow) { w.Parallel("split", nil) },
	} {
		t.Run(name, func(t *testing.T) {
			w := (&orchestrator.Workflow{BizVersion: "biz", BizStateVersion: "v1"}).Step("first", func(*orchestrator.StepContext) error { t.Error("无效的流程开始执行"); return nil })
			setup(w)
			r := orchestrator.Runner{Workflow: w}
			if _, err := r.HandleDecide(t.Context(), &v1.DecideRequest{SessionId: "s", ExecId: "e", BizVersion: "biz", ExecEpoch: 1}); err == nil {
				t.Fatal("接受了错误的分支定义")
			}
		})
	}
}

// Branching back to step 0 is valid; a zero cursor must remain distinguishable from a missing cursor.
func TestRestoreLoopToFirstStep(t *testing.T) {
	w := (&orchestrator.Workflow{BizVersion: "biz", BizStateVersion: "v1"}).
		Step("again", func(s *orchestrator.StepContext) error {
			if !s.Completed("again") {
				if err := s.Set("bad", json.RawMessage(`{"k":1,"k":2}`)); err == nil {
					t.Error("允许写入无法恢复的值")
				}
				if err := s.Set("n", uint64(math.MaxUint64)); err != nil {
					return err
				}
				return s.GoTo("again")
			}
			var n uint64
			if ok, err := s.Get("n", &n); err != nil || !ok || n != math.MaxUint64 {
				t.Fatal("丢失精确数值")
			}
			return s.Done()
		})
	r := orchestrator.Runner{Workflow: w}
	req := &v1.DecideRequest{SessionId: "s", ExecId: "e", BizVersion: "biz", ExecEpoch: 1}
	p := decide(t, r, req)
	advance(req, p)
	if got := decide(t, r, req); got.GetControl().GetKind() != v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE {
		t.Fatal("零游标无法恢复")
	}
}
