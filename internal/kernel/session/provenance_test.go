package session

import (
	"fmt"
	"reflect"
	"sync"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
)

func textBlocks(s string) []*v1.ContentBlock {
	return []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: s}}}}
}

// 来源由平台从纯 v1 InputAccepted 推导。
func TestPieces(t *testing.T) {
	ctxBlock := &v1.ContentBlock{Kind: &v1.ContentBlock_Context{Context: &v1.StructuredContext{
		SchemaUri: "yanshi://context/ui/v1", MediaType: "application/json", Data: []byte(`{"screen":"网页","content":"第三方"}`),
	}}}
	deviceOnly := &v1.ContentBlock{Kind: &v1.ContentBlock_Context{Context: &v1.StructuredContext{
		SchemaUri: DeviceContextSchemaURI, MediaType: "application/json", Data: []byte(`{"device":"phone"}`),
	}}}
	st := &State{Created: &v1.SessionCreated{}, ContextFacts: []*v1.Event{
		{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "r1", Input: append(textBlocks("我不吃香菜"), ctxBlock, deviceOnly)}}},
	}}
	type want struct {
		from Provenance
		text string
	}
	wants := []want{
		{FromUser, "我不吃香菜"},
		{FromExternal, `{"screen":"网页","content":"第三方"}`},
	}
	got := st.Pieces()
	if len(got) != len(wants) {
		t.Fatalf("pieces = %+v", got)
	}
	for i, w := range wants {
		if got[i].From != w.from || got[i].Text != w.text {
			t.Errorf("piece %d = {%v %q}, want %+v", i, got[i].From, got[i].Text, w)
		}
	}
}

// 委托派生的子 Session：委托的任务由父执行写成，是转述；子 Session 中用户之后的输入仍是本人的话。
func TestPiecesDelegatedTask(t *testing.T) {
	st := &State{Created: &v1.SessionCreated{Parent: &v1.ParentRef{EffectId: "pc1"}}, ContextFacts: []*v1.Event{
		{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "r1", InputId: DelegatedInputID("pc1"), Input: textBlocks("任务")}}},
		{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "r2", Input: textBlocks("用户补充")}}},
	}}
	got := st.Pieces()
	if len(got) != 2 || got[0].From != FromRelay || got[1].From != FromUser {
		t.Fatalf("pieces = %+v", got)
	}
}

func TestSessionTaintContextCacheParityAndAllocs(t *testing.T) {
	events := []*v1.Event{created()}
	for i := range 1000 {
		id := fmt.Sprintf("in-%04d", i)
		env := &v1.EventEnvelope{
			BusinessLine: "bl",
			Provenance:   v1.Provenance_PROVENANCE_USER_DIRECT,
			Mandatory: []*v1.MandatoryConstraint{{
				Kind:    inheritedDisclosureConstraint,
				Version: 1,
				Value:   []byte(`{"restrict_destinations":true,"destinations":["dst-a"]}`),
			}},
		}
		events = append(events, &v1.Event{
			Envelope: env,
			Payload:  &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: id, InputId: id, Input: textBlocks("hi")}},
		})
	}
	st, err := Reduce(build(events...))
	if err != nil {
		t.Fatal(err)
	}
	first := st.SessionTaintContext()
	if len(first.Sources) != 1000 || !first.RestrictDestinations {
		t.Fatalf("unexpected initial taint: sources=%d restrict=%t", len(first.Sources), first.RestrictDestinations)
	}
	allocs := testing.AllocsPerRun(100, func() {
		if len(st.SessionTaintContext().Sources) != 1000 {
			t.Fatal("lost cached taint sources")
		}
	})
	if allocs != 0 {
		t.Fatalf("steady-state SessionTaintContext allocs = %v, want 0", allocs)
	}

	// 追加新事件应增量扩展并与从头计算的基线完全一致。
	extEv := &v1.Event{
		SessionId: st.SessionID,
		Seq:       st.Seq + 1,
		Envelope:  &v1.EventEnvelope{BusinessLine: "bl", Provenance: v1.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED},
		Payload:   &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "ext-1", InputId: "ext-1", Input: textBlocks("web")}},
	}
	if err := st.Apply(extEv); err != nil {
		t.Fatal(err)
	}
	gotInc := st.SessionTaintContext()
	wantFresh := buildTaintCache(st, nil).session
	if !reflect.DeepEqual(gotInc, wantFresh) {
		t.Fatalf("incremental taint diverged from fresh compute")
	}

	// 历史缩短时必须失效重建。
	st.ContextFacts = st.ContextFacts[:10]
	gotShrunk := st.SessionTaintContext()
	wantShrunk := buildTaintCache(st, nil).session
	if !reflect.DeepEqual(gotShrunk, wantShrunk) || len(gotShrunk.Sources) != 10 {
		t.Fatalf("shrunk history taint mismatch: len=%d", len(gotShrunk.Sources))
	}

	// 并发只读读取与 Clone/Check 必须无竞态。
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 16 {
				if len(st.SessionTaintContext().Sources) != 10 {
					t.Error("concurrent taint read mismatch")
				}
				cp := st.Clone()
				if len(cp.SessionTaintContext().Sources) != 10 {
					t.Error("cloned taint read mismatch")
				}
				_ = st.Check(extEv)
			}
		})
	}
	wg.Wait()

	// 压缩披露更新应触发失效重建。
	st.compactedDisclosure = TaintEnvelope(st, policy.TaintContext{Labels: []string{policy.UntrustedExternal}})
	gotCompacted := st.SessionTaintContext()
	if !reflect.DeepEqual(gotCompacted, buildTaintCache(st, nil).session) {
		t.Fatal("compacted disclosure did not invalidate taint cache")
	}
}
