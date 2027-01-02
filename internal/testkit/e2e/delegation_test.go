package e2e

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/delegation"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

func (e *env) readEvents(sid string) []*v1.Event {
	e.t.Helper()
	var res struct {
		Events []json.RawMessage `json:"events"`
	}
	e.do(http.MethodGet, "/v1/sessions/"+sid+"/events", nil, &res)
	out := make([]*v1.Event, 0, len(res.Events))
	for _, raw := range res.Events {
		ev := &v1.Event{}
		if err := protojson.Unmarshal(raw, ev); err != nil {
			e.t.Fatal(err)
		}
		out = append(out, ev)
	}
	return out
}

func childEffectIDs(events []*v1.Event) []string {
	var out []string
	for _, ev := range events {
		if d := ev.GetEffectDispatched(); d != nil && d.GetAdapterId() == effect.ChildExecutionAdapterID {
			out = append(out, d.GetEffectId())
		}
	}
	return out
}

// 委托：父执行调用 agent__helper，平台派生子 Session 执行，子执行的输出作为结果
// 回到父执行；子 Session 带着来处，对同一 EndUser 可见。
func TestDelegationRoundTrip(t *testing.T) {
	t.Parallel()
	e := setup(t)
	sid := e.newSession()
	e.do(http.MethodPost, "/v1/sessions/"+sid+"/inputs", map[string]string{"text": `call agent__helper {"task":"你好，帮手"}`}, nil)
	e.until(sid, func(v sessionView) bool { return e.lastExecDoneWithOutput(sid, v) })
	if got := e.lastAssistantText(sid); got != "done: echo: 你好，帮手" {
		t.Fatalf("parent reply %q", got)
	}
	var list struct {
		Sessions []struct {
			SessionID string `json:"sessionId"`
			TargetID  string `json:"targetId"`
		} `json:"sessions"`
	}
	e.do(http.MethodGet, "/v1/sessions", nil, &list)
	child := ""
	for _, s := range list.Sessions {
		if s.TargetID == "helper" {
			child = s.SessionID
		}
	}
	if child == "" {
		t.Fatalf("child session not listed: %+v", list.Sessions)
	}
	var view struct {
		Parent struct {
			SessionID string `json:"sessionId"`
		} `json:"parent"`
	}
	e.do(http.MethodGet, "/v1/sessions/"+child, nil, &view)
	if view.Parent.SessionID != sid {
		t.Fatalf("child parent = %+v", view.Parent)
	}
}

// 委托交接工件：父执行点名的工件复制进子 Session，子执行回复中提到的它自己的工件复制回父 Session。
// 每份副本都是所在 Session 的新工件；未点名的父工件不进子 Session，父执行拿到的引用是父 Session 的副本。
func TestDelegationArtifactHandoff(t *testing.T) {
	t.Parallel()
	e := setup(t)
	sid := e.newSession()
	type art struct {
		ID        string `json:"id"`
		SessionID string `json:"sessionId"`
		Name      string `json:"name"`
	}
	var shared, private art
	if code := e.do(http.MethodPost, "/v1/sessions/"+sid+"/artifacts?name=brief.txt", "交接内容", &shared); code != http.StatusCreated {
		t.Fatalf("upload: %d", code)
	}
	if code := e.do(http.MethodPost, "/v1/sessions/"+sid+"/artifacts?name=private.txt", "不交出去", &private); code != http.StatusCreated {
		t.Fatalf("upload: %d", code)
	}
	e.do(http.MethodPost, "/v1/sessions/"+sid+"/inputs", map[string]string{"text": `call agent__helper {"task":"看看附件","artifacts":["artifact://` + shared.ID + `"]}`}, nil)
	v := e.until(sid, func(v sessionView) bool { return e.lastExecDoneWithOutput(sid, v) })
	list := func(sessionID string) []art {
		var out struct {
			Artifacts []art `json:"artifacts"`
		}
		e.do(http.MethodGet, "/v1/sessions/"+sessionID+"/artifacts", nil, &out)
		return out.Artifacts
	}
	effIDs := childEffectIDs(e.readInternalEvents(sid))
	if len(effIDs) != 1 {
		t.Fatalf("child effect IDs = %v", effIDs)
	}
	effID := effIDs[0]
	child, err := delegation.ChildSessionID(sid, effID, v.EndUser)
	if err != nil {
		t.Fatal(err)
	}
	inChild := list(child)
	if len(inChild) != 1 || inChild[0].ID == shared.ID || inChild[0].SessionID != child || inChild[0].Name != "brief.txt" {
		t.Fatalf("child artifacts = %+v (shared %s)", inChild, shared.ID)
	}
	inParent := list(sid)
	var userParent []art
	for _, a := range inParent {
		if strings.HasPrefix(a.Name, "effect-") && strings.HasSuffix(a.Name, ".json") {
			continue
		}
		userParent = append(userParent, a)
	}
	if len(userParent) != 3 {
		t.Fatalf("parent artifacts = %+v (user = %+v)", inParent, userParent)
	}
	back := userParent[2]
	if back.ID == shared.ID || back.ID == private.ID || back.ID == inChild[0].ID || back.Name != "brief.txt" {
		t.Fatalf("handed back %+v", back)
	}
	reply := e.lastAssistantText(sid)
	if !strings.Contains(reply, back.ID) || strings.Contains(reply, inChild[0].ID) {
		t.Fatalf("parent reply %q should cite the parent copy %s, not the child artifact %s", reply, back.ID, inChild[0].ID)
	}
	if got := e.lastToolMedia(sid); got != back.ID {
		t.Fatalf("delegation result media = %s, want %s", got, back.ID)
	}
	// 每个方向各一条复制血缘，保存在副本所在 Session 的 ArtifactMeta 中。
	for _, tc := range []struct {
		dst, src, srcArt string
	}{
		{child, sid, shared.ID},
		{sid, child, inChild[0].ID},
	} {
		metas, err := e.artifacts.List(t.Context(), tc.dst)
		if err != nil {
			t.Fatal(err)
		}
		copied := 0
		for _, m := range metas {
			if m.SourceSessionID == "" {
				continue
			}
			copied++
			if m.SourceSessionID != tc.src || m.SourceArtifactID != tc.srcArt || m.SourceEffectID != effID {
				t.Fatalf("session %s copy lineage = %+v, want src=%s/%s effect=%s", tc.dst, m, tc.src, tc.srcArt, effID)
			}
		}
		if copied != 1 {
			t.Fatalf("session %s has %d copied artifact records, want 1", tc.dst, copied)
		}
	}
}

// 同一提案中多个委托并行派发：两个子执行同时运行，父执行只提交一次 WAIT_EFFECTS 提案。
func TestParallelDelegation(t *testing.T) {
	t.Parallel()
	e := setup(t)
	sid := e.newSession()
	e.do(http.MethodPost, "/v1/sessions/"+sid+"/inputs", map[string]string{"text": "call agent__helper {\"task\":\"stream 40\"}\ncall agent__helper {\"task\":\"stream 60\"}\ntogether"}, nil)
	var effIDs []string
	var endUser string
	deadline := time.Now().Add(15 * time.Second)
	for len(effIDs) < 2 {
		var v sessionView
		e.do(http.MethodGet, "/v1/sessions/"+sid, nil, &v)
		endUser = v.EndUser
		effIDs = childEffectIDs(e.readInternalEvents(sid))
		if len(effIDs) < 2 {
			if time.Now().After(deadline) {
				t.Fatalf("expected 2 dispatched child effects, got %v", effIDs)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	for _, effID := range effIDs {
		child, err := delegation.ChildSessionID(sid, effID, endUser)
		if err != nil {
			t.Fatal(err)
		}
		e.until(child, func(v sessionView) bool { st, _ := lastExec(v); return st == "running" || st == "done" })
	}
	e.until(sid, func(v sessionView) bool { return e.lastExecDoneWithOutput(sid, v) })
	if got := e.lastAssistantText(sid); !strings.HasPrefix(got, "done: ") {
		t.Fatalf("parent reply %q", got)
	}
	waits := 0
	for _, ev := range e.readInternalEvents(sid) {
		if pa := ev.GetProposalAccepted(); pa != nil && pa.GetControlKind() == v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS {
			waits++
		}
	}
	if waits != 1 {
		t.Fatalf("parent WAIT_EFFECTS proposals = %d, want 1", waits)
	}
}

// 中断父执行时，委托出去的子执行随之中断；删除父 Session 时，子 Session 随之删除。
func TestDelegationCascades(t *testing.T) {
	t.Parallel()
	e := setup(t)
	sid := e.newSession()
	e.do(http.MethodPost, "/v1/sessions/"+sid+"/inputs", map[string]string{"text": `call agent__helper {"task":"stream 3000"}`}, nil)
	var effIDs []string
	var v sessionView
	deadline := time.Now().Add(15 * time.Second)
	for len(effIDs) == 0 {
		e.do(http.MethodGet, "/v1/sessions/"+sid, nil, &v)
		effIDs = childEffectIDs(e.readInternalEvents(sid))
		if len(effIDs) == 0 {
			if time.Now().After(deadline) {
				t.Fatal("child delegation was not dispatched")
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	child, err := delegation.ChildSessionID(sid, effIDs[0], v.EndUser)
	if err != nil {
		t.Fatal(err)
	}
	e.until(child, func(v sessionView) bool { st, _ := lastExec(v); return st == "running" })
	if code := e.do(http.MethodPost, "/v1/sessions/"+sid+"/executions/"+v.Executions[0].ExecID+"/interrupt", nil, nil); code != http.StatusOK && code != http.StatusNoContent {
		t.Fatalf("interrupt: %d", code)
	}
	e.until(child, func(v sessionView) bool { st, _ := lastExec(v); return st == "interrupted" })

	if code := e.do(http.MethodDelete, "/v1/sessions/"+sid, nil, nil); code >= 300 {
		t.Fatalf("delete: %d", code)
	}
	deadline = time.Now().Add(10 * time.Second)
	for {
		var out json.RawMessage
		if e.do(http.MethodGet, "/v1/sessions/"+child, nil, &out) == http.StatusNotFound {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("child session survived the deletion of its parent")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// 中断父执行时撤回委托失败（绕过 Service 直接写父执行中断），子执行成了孤儿：
// 收到交互响应后下一次决策前发现父效果不再等待，自行以 delegation.ParentDone 中断。
func TestDelegationOrphanStops(t *testing.T) {
	t.Parallel()
	st := memStores()
	e := &env{t: t, srv: instance(t, st, 2, true), log: st.Log}
	sid := e.newSession()
	e.do(http.MethodPost, "/v1/sessions/"+sid+"/inputs", map[string]string{"text": `call agent__helper {"task":"ask 要继续吗？"}`}, nil)
	var effIDs []string
	var v sessionView
	deadline := time.Now().Add(15 * time.Second)
	for len(effIDs) == 0 {
		e.do(http.MethodGet, "/v1/sessions/"+sid, nil, &v)
		effIDs = childEffectIDs(e.readInternalEvents(sid))
		if len(effIDs) == 0 {
			if time.Now().After(deadline) {
				t.Fatal("child delegation was not dispatched")
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	child, err := delegation.ChildSessionID(sid, effIDs[0], v.EndUser)
	if err != nil {
		t.Fatal(err)
	}
	var interactionID string
	deadline = time.Now().Add(15 * time.Second)
	for interactionID == "" {
		for _, ev := range e.readInternalEvents(child) {
			if d := ev.GetEffectDispatched(); d != nil && d.GetInteraction() != nil {
				interactionID = d.GetEffectId()
			}
		}
		if interactionID == "" {
			if time.Now().After(deadline) {
				t.Fatal("child interaction was not opened")
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	store := &session.Store{Log: st.Log, SessionTx: st.SessionTx, IDs: ids.Random(), Clock: clock.Real{}}
	parent, err := store.Load(context.Background(), sid)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Commit(context.Background(), parent, &v1.Event{Payload: &v1.Event_ExecutionInterrupted{
		ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: v.Executions[0].ExecID, By: "user"}}}); err != nil {
		t.Fatal(err)
	}

	if code := e.do(http.MethodPost, "/v1/sessions/"+child+"/interactions/"+interactionID+"/responses", map[string]any{"version": "1", "responseId": "r1", "response": []byte(`{"text":"继续"}`)}, nil); code >= 300 {
		t.Fatalf("respond interaction: %d", code)
	}
	e.until(child, func(v sessionView) bool { st, _ := lastExec(v); return st == "interrupted" })
	events := e.readInternalEvents(child)
	found := false
	for _, ev := range events {
		if ei := ev.GetExecutionInterrupted(); ei != nil && ei.GetBy() == delegation.ParentDone {
			found = true
		}
	}
	if !found {
		t.Fatalf("child execution was not stopped for its parent: events=%v", events)
	}
}
