package session

import (
	"context"
	"reflect"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
)

// TestSnapshotCoversEveryField 用反射守护 State 及嵌套结构体的每个持久化字段都被 Snapshot/FromSnapshot 完整覆盖。
func TestSnapshotCoversEveryField(t *testing.T) {
	now := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	toolEv := &v2.Event{
		Id:        "ev-tool-1",
		SessionId: "s",
		Seq:       6,
		Payload: &v2.Event_StreamToolRequested{StreamToolRequested: &v2.StreamToolRequested{
			StreamId:           "st-1",
			Generation:         1,
			ProviderToolCallId: "ptc-1",
			ToolName:           "lookup",
			Params:             []byte(`{"k":"v"}`),
			Provenance:         v2.Provenance_PROVENANCE_MODEL_RELAY,
		}},
	}
	st := &State{
		SessionID:           "s",
		Seq:                 10,
		Created:             &v2.SessionCreated{BusinessLine: "bl", EndUser: "u", Target: &v2.TargetRef{TargetId: "t1", Version: "v1"}},
		CreatedEnvelope:     &v2.EventEnvelope{DataLabels: []string{"origin:bl:bl"}},
		compactedDisclosure: &v2.EventEnvelope{DataLabels: []string{"origin:bl:ext"}},
		Target:              &v2.TargetRef{TargetId: "t1", Version: "v2"},
		SupersededExecs:     map[string]bool{"old-exec": true},
		ContextFacts:        []*v2.Event{toolEv},
		streamToolRequests:  map[streamToolRequestKey]struct{}{{streamID: "st-1", generation: 1, providerToolCallID: "ptc-1"}: {}},
		pendingCallTools:    map[string]*v2.Event{"ev-tool-1": toolEv},
		Closed:              &v2.SessionClosed{By: "user", Reason: "done"},
		Inputs:              []InputRef{{ID: "in-1", ExecID: "exec-1", Steered: true}},
		ActiveCall:          &ActiveCall{ID: "call-1", DeviceID: "dev-1", StartedAt: now, streamID: "st-1"},
		DelegatedExecID:     "exec-1",
		Schedules: map[string]*Schedule{
			"sched-1": {
				Created:  &v2.ScheduleCreated{ScheduleId: "sched-1"},
				Envelope: &v2.EventEnvelope{ExecId: "exec-1"},
				Last:     now,
				NextDue:  now.Add(time.Hour),
			},
		},
		Executions: NewExecutionIndex(Execution{
			ExecID:           "exec-1",
			RootExecID:       "root-1",
			ParentExecID:     "parent-1",
			BizVersion:       "v1",
			ExecEpoch:        2,
			StateRev:         3,
			ConsumedSeq:      5,
			StartSeq:         2,
			ExactSnapshot:    []byte("snap"),
			ExactSnapshotRef: "art_1",
			BizStateVersion:  "b1",
			Active:           true,
			Status:           ExecutionWaiting,
			ControlKind:      v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS,
			WaitEffectIDs:    []string{"eff-1"},
			EffectIDs:        []string{"eff-1"},
			ResumeAt:         now.Add(time.Minute),
			FailureCode:      "none",
			CallBudget:       &v2.ExecutionCallBudget{Version: 1, Limit: proto.Int64(10)},
			RequestedAt:      now,
			LiveEndpoint:     "http://127.0.0.1:7070",
			SuspendReason:    "wait",
			SuspendedUntil:   now.Add(2 * time.Minute),
			Resume:           true,
		}, Execution{ExecID: "finished", RootExecID: "finished", Status: ExecutionDone, FirstResultSeq: 7}),
		EffectStates: NewEffectIndex(map[string]EffectTrack{
			"eff-1": {
				Dispatched: true, disclosure: []byte(`{"ok":true}`),
				Approval:          &v2.ApprovalRequested{ExecId: "exec-1", EffectId: "eff-1", Deadline: timestamppb.New(now.Add(time.Minute))},
				Decision:          &v2.ApprovalDecided{ExecId: "exec-1", EffectId: "eff-1", Approved: true, By: "u"},
				OutcomeKnowledge:  v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING,
				CancelDisposition: v2.CancelDisposition_CANCEL_DISPOSITION_NONE,
				OutcomeSeq:        7,
			},
		}),
	}

	// 检查 State 上除临时字段外全部非零（防止新增字段漏写测试与快照）。
	v := reflect.ValueOf(st).Elem()
	for i := range v.NumField() {
		name := v.Type().Field(i).Name
		if name == "pendingSchedule" || name == "ownedMaps" || name == "cachedTaint" || name == "schedulesRev" ||
			name == "tailEvents" {
			// 以上均为运行期临时状态或缓存/提示字段，不进入持久化快照。
			continue
		}
		if v.Field(i).IsZero() {
			t.Fatalf("State.%s is zero in fixture; add it to TestSnapshotCoversEveryField and Snapshot/FromSnapshot", name)
		}
	}
	ev := reflect.ValueOf(st.Executions.Get("exec-1")).Elem()
	for i := range ev.NumField() {
		name := ev.Type().Field(i).Name
		if name == "WorkerID" {
			// WorkerID 属于运行期非持久化字段。
			continue
		}
		// 等待中的执行没有完成序号，用独立的已完成执行验证该字段。
		if name == "FirstResultSeq" {
			if st.Executions.Get("finished").FirstResultSeq != 7 {
				t.Fatal("missing first result sequence in completed fixture")
			}
			continue
		}
		if ev.Field(i).IsZero() {
			t.Fatalf("Execution.%s is zero in fixture; add it to TestSnapshotCoversEveryField and Snapshot/FromSnapshot", name)
		}
	}

	snap := st.Snapshot()
	if snap == nil {
		t.Fatal("Snapshot returned nil")
	}
	raw, err := proto.Marshal(snap)
	if err != nil {
		t.Fatal(err)
	}
	decoded := &v2.SessionSnapshot{}
	if err := proto.Unmarshal(raw, decoded); err != nil {
		t.Fatal(err)
	}
	got, err := FromSnapshot(decoded)
	if err != nil {
		t.Fatal(err)
	}
	if !Equal(st, got) {
		t.Fatal("FromSnapshot diverged from original State")
	}
	if got.Executions.Get("finished").FirstResultSeq != 7 {
		t.Fatal("first result sequence lost during snapshot round trip")
	}
	if got.Active() != got.Executions.Get("exec-1") || len(got.Executions.active) != 1 {
		t.Fatal("active index not rebuilt")
	}
	if !got.Executions.Get("exec-1").Resume {
		t.Fatal("Execution.Resume was not preserved across snapshot round-trip")
	}
}

// TestSnapshotPendingCallToolsKeyMatchesReduce 验证快照恢复后的 pendingCallTools 键与 Reduce 完全一致，
// 且随后追加 StreamToolSettled 不会被拒绝。
func TestSnapshotPendingCallToolsKeyMatchesReduce(t *testing.T) {
	t0 := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	events := build(
		created(),
		&v2.Event{Id: "st1", Time: timestamppb.New(t0), Payload: &v2.Event_CallStarted{CallStarted: &v2.CallStarted{CallId: "c1", DeviceId: "d1"}}},
		&v2.Event{Id: "evt_req_1", Time: timestamppb.New(t0), Payload: &v2.Event_StreamToolRequested{StreamToolRequested: &v2.StreamToolRequested{
			StreamId:           "st1",
			Generation:         1,
			ProviderToolCallId: "provider_call_99",
			ToolName:           "weather",
			Params:             []byte(`{"city":"SG"}`),
			Provenance:         v2.Provenance_PROVENANCE_MODEL_RELAY,
		}}},
	)
	reduced, err := Reduce(events)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := FromSnapshot(reduced.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	if !Equal(reduced, restored) {
		t.Fatal("FromSnapshot diverged from Reduce for pendingCallTools")
	}
	if restored.pendingCallTools["evt_req_1"] == nil {
		t.Fatalf("pendingCallTools not keyed by event ID: %+v", restored.pendingCallTools)
	}
	settle := &v2.Event{
		SessionId: reduced.SessionID,
		Seq:       reduced.Seq + 1,
		Envelope:  &v2.EventEnvelope{CausalEventId: "evt_req_1"},
		Payload: &v2.Event_StreamToolSettled{StreamToolSettled: &v2.StreamToolSettled{
			StreamId:           "st1",
			Generation:         1,
			ProviderToolCallId: "provider_call_99",
			Disposition:        v2.StreamToolDisposition_STREAM_TOOL_DISPOSITION_INVALID_PARAMS,
		}},
	}
	if err := reduced.Apply(settle); err != nil {
		t.Fatalf("reduced.Apply(StreamToolSettled): %v", err)
	}
	if err := restored.Apply(settle); err != nil {
		t.Fatalf("restored.Apply(StreamToolSettled): %v", err)
	}
	if !Equal(reduced, restored) {
		t.Fatal("states diverged after StreamToolSettled")
	}
}

// TestCorruptSnapshotFallsBackToFullReplay 验证损坏或不兼容的快照字节按缓存未命中退回完整日志重放。
func TestCorruptSnapshotFallsBackToFullReplay(t *testing.T) {
	ctx := context.Background()
	log := memlog.New()
	if _, err := log.Append(ctx, lifecycle.SessionOnly("s"), 0, nil, build(created(), requested("r1"))...); err != nil {
		t.Fatal(err)
	}
	snaps := NewMemSnapshots()
	snaps.mu.Lock()
	snaps.m["s"] = snapshotRow{seq: 1, data: []byte{0xff, 0xff, 0xff, 0x01, 0x02}}
	snaps.mu.Unlock()

	store := &Store{Log: log, Snapshots: snaps, SnapshotEvery: 100}
	st, err := store.Load(ctx, "s")
	if err != nil {
		t.Fatalf("Store.Load failed on corrupt snapshot instead of falling back: %v", err)
	}
	if st.Seq != 2 || st.Created == nil {
		t.Fatalf("unexpected fallback state: seq=%d created=%v", st.Seq, st.Created)
	}
}

// TestApprovalAndOutputProjectionGuards 验证审批与输出事件的投影守卫。
func TestApprovalAndOutputProjectionGuards(t *testing.T) {
	deadline := timestamppb.New(time.Date(2026, 5, 1, 10, 5, 0, 0, time.UTC))
	base := func(extra ...*v2.Event) *State {
		evts := append([]*v2.Event{
			created(),
			requested("r1"),
			attempt("r1", 1),
			{Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
				ExecId: "r1", ExecEpoch: 1, ProposalId: "p1", StateRev: 1, ConsumedSeq: 2, EffectIds: []string{"e1"},
				ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS, WaitEffectIds: []string{"e1"},
			}}},
		}, extra...)
		st, err := Reduce(build(evts...))
		if err != nil {
			t.Fatal(err)
		}
		return st
	}
	applyNext := func(st *State, e *v2.Event) error {
		e.SessionId, e.Seq = st.SessionID, st.Seq+1
		return st.Apply(e)
	}

	// ApprovalRequested 缺少 deadline 必须拒绝。
	if err := applyNext(base(), &v2.Event{Payload: &v2.Event_ApprovalRequested{ApprovalRequested: &v2.ApprovalRequested{
		ExecId: "r1", EffectId: "e1",
	}}}); err == nil {
		t.Fatal("ApprovalRequested without deadline was accepted")
	}
	// 重复 ApprovalRequested 必须拒绝。
	st := base(&v2.Event{Payload: &v2.Event_ApprovalRequested{ApprovalRequested: &v2.ApprovalRequested{
		ExecId: "r1", EffectId: "e1", Deadline: deadline,
	}}})
	if err := applyNext(st.Clone(), &v2.Event{Payload: &v2.Event_ApprovalRequested{ApprovalRequested: &v2.ApprovalRequested{
		ExecId: "r1", EffectId: "e1", Deadline: deadline,
	}}}); err == nil {
		t.Fatal("duplicate ApprovalRequested was accepted")
	}
	// 已派发的效果不允许再请求审批。
	stDispatched := base(&v2.Event{Payload: &v2.Event_EffectDispatched{EffectDispatched: &v2.EffectDispatched{
		EffectId: "e1", AdapterId: "node", CapabilityVersion: "1",
	}}})
	if err := applyNext(stDispatched.Clone(), &v2.Event{Payload: &v2.Event_ApprovalRequested{ApprovalRequested: &v2.ApprovalRequested{
		ExecId: "r1", EffectId: "e1", Deadline: deadline,
	}}}); err == nil {
		t.Fatal("ApprovalRequested after EffectDispatched was accepted")
	}
	// ApprovalDecided 的 exec_id 不匹配必须拒绝。
	if err := applyNext(st.Clone(), &v2.Event{Payload: &v2.Event_ApprovalDecided{ApprovalDecided: &v2.ApprovalDecided{
		ExecId: "other-exec", EffectId: "e1", Approved: true, By: "u",
	}}}); err == nil {
		t.Fatal("ApprovalDecided with mismatched exec_id was accepted")
	}
	// OutputDelivered 未派发必须拒绝。
	if err := applyNext(base(), &v2.Event{Payload: &v2.Event_OutputDelivered{OutputDelivered: &v2.OutputDelivered{
		ExecId: "r1", ProposalId: "p1", EffectId: "e1", ParamsJson: []byte(`{"text":"hi"}`),
	}}}); err == nil {
		t.Fatal("OutputDelivered for undispatched effect was accepted")
	}
	// OutputDelivered 缺少 params_json 必须拒绝。
	if err := applyNext(stDispatched.Clone(), &v2.Event{Payload: &v2.Event_OutputDelivered{OutputDelivered: &v2.OutputDelivered{
		ExecId: "r1", ProposalId: "p1", EffectId: "e1",
	}}}); err == nil {
		t.Fatal("OutputDelivered without params_json was accepted")
	}
	// OutputBlocked 未知 exec_id 或空 reason 必须拒绝。
	if err := applyNext(base(), &v2.Event{Payload: &v2.Event_OutputBlocked{OutputBlocked: &v2.OutputBlocked{
		ExecId: "unknown", Reason: "moderation",
	}}}); err == nil {
		t.Fatal("OutputBlocked for unknown execution was accepted")
	}
	if err := applyNext(base(), &v2.Event{Payload: &v2.Event_OutputBlocked{OutputBlocked: &v2.OutputBlocked{
		ExecId: "r1",
	}}}); err == nil {
		t.Fatal("OutputBlocked without reason was accepted")
	}
	if err := applyNext(stDispatched.Clone(), &v2.Event{Payload: &v2.Event_OutputBlocked{OutputBlocked: &v2.OutputBlocked{
		ExecId: "r1", EffectId: "e1", Reason: "moderation",
	}}}); err == nil {
		t.Fatal("OutputBlocked for already-dispatched effect was accepted")
	}
}

// TestReadyToResumeHonorsSuspendedUntil 验证 ExecutionSuspended.Until 在到点前保持停放，到点后可恢复。
func TestReadyToResumeHonorsSuspendedUntil(t *testing.T) {
	t0 := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	until := t0.Add(time.Minute)
	st, err := Reduce(build(
		created(),
		requested("r1"),
		attempt("r1", 1),
		&v2.Event{Payload: &v2.Event_ExecutionSuspended{ExecutionSuspended: &v2.ExecutionSuspended{
			ExecId: "r1", ExecEpoch: 1, Reason: "backoff", Until: timestamppb.New(until),
		}}},
	))
	if err != nil {
		t.Fatal(err)
	}
	exec := st.Executions.Get("r1")
	ready, park := exec.ReadyToResume(st, t0)
	if ready || !park.Equal(until) {
		t.Fatalf("before until: ready=%v park=%v, want false/%v", ready, park, until)
	}
	ready, park = exec.ReadyToResume(st, until)
	if !ready || !park.IsZero() {
		t.Fatalf("at until: ready=%v park=%v, want true/zero", ready, park)
	}
}

// TestSeqMustBeContiguous 验证事件序号跳号时 Apply 立即拒绝。
func TestSeqMustBeContiguous(t *testing.T) {
	evts := build(created(), requested("r1"))
	evts[1].Seq = 3
	if _, err := Reduce(evts); err == nil {
		t.Fatal("non-contiguous seq was accepted")
	}
}

// TestCheckDoesNotMutate 验证 State.Check 失败或成功均不修改原投影。
func TestCheckDoesNotMutate(t *testing.T) {
	st, err := Reduce(build(created(), requested("r1"), attempt("r1", 1)))
	if err != nil {
		t.Fatal(err)
	}
	before := st.Clone()
	next := steered("r1")
	next.SessionId, next.Seq = st.SessionID, st.Seq+1
	if err := st.Check(next); err != nil {
		t.Fatal(err)
	}
	if !Equal(before, st) {
		t.Fatal("Check mutated State on valid event")
	}
	bad := &v2.Event{SessionId: st.SessionID, Seq: st.Seq + 1, Payload: &v2.Event_OutputBlocked{OutputBlocked: &v2.OutputBlocked{ExecId: "missing"}}}
	if err := st.Check(bad); err == nil {
		t.Fatal("expected Check to reject invalid event")
	}
	if !Equal(before, st) {
		t.Fatal("Check mutated State on rejected event")
	}
}

func TestContinueBackoffAfterLostReply(t *testing.T) {
	until := time.Unix(2000, 0)
	st, err := Reduce(build(
		created(), requested("r1"), attempt("r1", 1),
		&v2.Event{Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
			ExecId: "r1", ExecEpoch: 1, ProposalId: "p1", StateRev: 1, ConsumedSeq: 3,
			ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE,
		}}},
		suspended("r1", 1),
	))
	if err != nil {
		t.Fatal(err)
	}
	if ready, park := st.Active().ReadyToResume(st, until.Add(-time.Nanosecond)); ready || !park.Equal(until) {
		t.Fatalf("before retry: ready=%t park=%v", ready, park)
	}
	if ready, park := st.Active().ReadyToResume(st, until); !ready || !park.IsZero() {
		t.Fatalf("retry due: ready=%t park=%v", ready, park)
	}
}

// 从满缓存派生的两个投影可以独立推进，已返回的只读切片也不能被后来的追加改写。
func TestTailCacheForkIsolation(t *testing.T) {
	for _, gap := range []bool{false, true} {
		s := &State{SessionID: "s", Seq: maxTailEvents}
		for i := range maxTailEvents {
			s.recordTailEvent(&v2.Event{SessionId: s.SessionID, Seq: uint64(i + 1)})
		}
		before, ok := s.CachedEventsRange(0, s.Seq)
		if !ok || len(before) != maxTailEvents {
			t.Fatal("missing complete tail")
		}
		cp := s.Clone()
		cp.Seq++
		if gap {
			cp.Seq++
		}
		last := &v2.Event{SessionId: s.SessionID, Seq: cp.Seq}
		cp.recordTailEvent(last)
		if got, ok := cp.CachedEventsRange(cp.Seq-1, cp.Seq); !ok || len(got) != 1 || got[0] != last {
			t.Errorf("missing new event, gap=%t", gap)
		}
		if _, ok := cp.CachedEventsRange(0, cp.Seq); ok {
			t.Errorf("cache reports an incomplete range, gap=%t", gap)
		}
		if _, ok = s.CachedEventsRange(0, s.Seq); !ok || before[0].GetSeq() != 1 || before[maxTailEvents-1].GetSeq() != s.Seq {
			t.Errorf("fork mutated the original tail, gap=%t first=%d last=%d", gap, before[0].GetSeq(), before[maxTailEvents-1].GetSeq())
		}
	}
}
