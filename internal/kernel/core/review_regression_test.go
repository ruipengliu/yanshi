package core

import (
	"reflect"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// TestSnapshotCoversEveryField 用反射守护 State 及嵌套结构体的每个持久化字段都被 Snapshot/FromSnapshot 完整覆盖。
func TestSnapshotCoversEveryField(t *testing.T) {
	now := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	inputEv := &v1.Event{
		Id:        "ev-input-1",
		SessionId: "s",
		Seq:       6,
		Payload:   &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "exec-1", InputId: "in-1", Input: textBlocks("hi")}},
	}
	st := &State{
		SessionID:           "s",
		Seq:                 10,
		Created:             &v1.SessionCreated{BusinessLine: "bl", EndUser: "u", Target: &v1.TargetRef{TargetId: "t1", Version: "v1"}},
		CreatedEnvelope:     &v1.EventEnvelope{DataLabels: []string{"origin:bl:bl"}},
		compactedDisclosure: &v1.EventEnvelope{DataLabels: []string{"origin:bl:ext"}},
		Target:              &v1.TargetRef{TargetId: "t1", Version: "v2"},
		SupersededExecs:     map[string]bool{"old-exec": true},
		ContextFacts:        []*v1.Event{inputEv},
		Closed:              &v1.SessionClosed{By: "user", Reason: "done"},
		Inputs:              []InputRef{{ID: "in-1", ExecID: "exec-1", Steered: true}},
		DelegatedExecID:     "exec-1",
		Schedules: map[string]*Schedule{
			"sched-1": {
				Created:  &v1.ScheduleDisclosure{ScheduleId: "sched-1"},
				Envelope: &v1.EventEnvelope{ExecId: "exec-1"},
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
			ControlKind:      v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS,
			WaitEffectIDs:    []string{"eff-1"},
			EffectIDs:        []string{"eff-1"},
			ResumeAt:         now.Add(time.Minute),
			FailureCode:      "none",
			RequestedAt:      now,
			SuspendReason:    "wait",
			SuspendedUntil:   now.Add(2 * time.Minute),
			Resume:           true,
		}, Execution{ExecID: "finished", RootExecID: "finished", Status: ExecutionDone}),
		EffectStates: NewEffectIndex(map[string]EffectTrack{
			"eff-1": {
				Dispatched: true, disclosure: []byte(`{"ok":true}`),
				Approval:          &v1.ApprovalRequested{ExecId: "exec-1", EffectId: "eff-1", Deadline: timestamppb.New(now.Add(time.Minute))},
				Decision:          &v1.ApprovalDecided{ExecId: "exec-1", EffectId: "eff-1", Approved: true, By: "u"},
				OutcomeKnowledge:  v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING,
				CancelDisposition: v1.CancelDisposition_CANCEL_DISPOSITION_NONE,
				OutcomeSeq:        7,
			},
		}),
	}

	// 检查 State 上除临时字段外全部非零（防止新增字段漏写测试与快照）。
	v := reflect.ValueOf(st).Elem()
	for i := range v.NumField() {
		name := v.Type().Field(i).Name
		if name == "ownedMaps" || name == "cachedTaint" || name == "schedulesRev" ||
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
	decoded := &v1.SessionSnapshot{}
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
	if got.Active() != got.Executions.Get("exec-1") || len(got.Executions.active) != 1 {
		t.Fatal("active index not rebuilt")
	}
	if !got.Executions.Get("exec-1").Resume {
		t.Fatal("Execution.Resume was not preserved across snapshot round-trip")
	}
}

// TestApprovalAndOutputProjectionGuards 验证审批与输出事件的投影守卫。
func TestApprovalAndOutputProjectionGuards(t *testing.T) {
	deadline := timestamppb.New(time.Date(2026, 5, 1, 10, 5, 0, 0, time.UTC))
	base := func(extra ...*v1.Event) *State {
		evts := append([]*v1.Event{
			created(),
			requested("r1"),
			attempt("r1", 1),
			{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
				ExecId: "r1", ExecEpoch: 1, ProposalId: "p1", StateRev: 1, ConsumedSeq: 2, EffectIds: []string{"e1"},
				ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS, WaitEffectIds: []string{"e1"},
			}}},
		}, extra...)
		st, err := Reduce(build(evts...))
		if err != nil {
			t.Fatal(err)
		}
		return st
	}
	applyNext := func(st *State, e *v1.Event) error {
		e.SessionId, e.Seq = st.SessionID, st.Seq+1
		return st.Apply(e)
	}

	// ApprovalRequested 缺少 deadline 必须拒绝。
	if err := applyNext(base(), &v1.Event{Payload: &v1.Event_ApprovalRequested{ApprovalRequested: &v1.ApprovalRequested{
		ExecId: "r1", EffectId: "e1",
	}}}); err == nil {
		t.Fatal("ApprovalRequested without deadline was accepted")
	}
	// 重复 ApprovalRequested 必须拒绝。
	st := base(&v1.Event{Payload: &v1.Event_ApprovalRequested{ApprovalRequested: &v1.ApprovalRequested{
		ExecId: "r1", EffectId: "e1", Deadline: deadline,
	}}})
	if err := applyNext(st.Clone(), &v1.Event{Payload: &v1.Event_ApprovalRequested{ApprovalRequested: &v1.ApprovalRequested{
		ExecId: "r1", EffectId: "e1", Deadline: deadline,
	}}}); err == nil {
		t.Fatal("duplicate ApprovalRequested was accepted")
	}
	// 已派发的效果不允许再请求审批。
	stDispatched := base(&v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
		EffectId: "e1", AdapterId: "node", CapabilityVersion: "1",
	}}})
	if err := applyNext(stDispatched.Clone(), &v1.Event{Payload: &v1.Event_ApprovalRequested{ApprovalRequested: &v1.ApprovalRequested{
		ExecId: "r1", EffectId: "e1", Deadline: deadline,
	}}}); err == nil {
		t.Fatal("ApprovalRequested after EffectDispatched was accepted")
	}
	// ApprovalDecided 的 exec_id 不匹配必须拒绝。
	if err := applyNext(st.Clone(), &v1.Event{Payload: &v1.Event_ApprovalDecided{ApprovalDecided: &v1.ApprovalDecided{
		ExecId: "other-exec", EffectId: "e1", Approved: true, By: "u",
	}}}); err == nil {
		t.Fatal("ApprovalDecided with mismatched exec_id was accepted")
	}
	// OutputDisclosure 缺少 kind 或 params_json 或指向未知执行必须拒绝。
	if err := applyNext(base(), &v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
		EffectId: "e1", AdapterId: "output", CapabilityVersion: "1",
		Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{ExecId: "r1", ProposalId: "p1", ParamsJson: []byte(`{"text":"hi"}`)}},
	}}}); err == nil {
		t.Fatal("EffectDispatched with OutputDisclosure without kind was accepted")
	}
	if err := applyNext(base(), &v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
		EffectId: "e1", AdapterId: "output", CapabilityVersion: "1", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT,
		Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{ExecId: "r1", ProposalId: "p1"}},
	}}}); err == nil {
		t.Fatal("EffectDispatched output without params_json was accepted")
	}
	// Output EffectCancelRequested 未知 exec_id 或空 reason 必须拒绝。
	if err := applyNext(base(), &v1.Event{Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{
		EffectId: "e1", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT, ExecId: "unknown", Reason: "moderation",
	}}}); err == nil {
		t.Fatal("output cancel for unknown execution was accepted")
	}
	if err := applyNext(base(), &v1.Event{Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{
		EffectId: "e1", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT, ExecId: "r1",
	}}}); err == nil {
		t.Fatal("output cancel without reason was accepted")
	}
	if err := applyNext(stDispatched.Clone(), &v1.Event{Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{
		EffectId: "e1", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT, ExecId: "r1", Reason: "moderation",
	}}}); err == nil {
		t.Fatal("output cancel for already-dispatched effect was accepted")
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
		&v1.Event{Payload: &v1.Event_ExecutionSuspended{ExecutionSuspended: &v1.ExecutionSuspended{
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
	bad := &v1.Event{SessionId: st.SessionID, Seq: st.Seq + 1, Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{
		EffectId: "missing", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT, ExecId: "missing", Reason: "denied",
	}}}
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
		&v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
			ExecId: "r1", ExecEpoch: 1, ProposalId: "p1", StateRev: 1, ConsumedSeq: 3,
			ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE,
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
			s.recordTailEvent(&v1.Event{SessionId: s.SessionID, Seq: uint64(i + 1)})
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
		last := &v1.Event{SessionId: s.SessionID, Seq: cp.Seq}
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

// TestScheduleCancelTrimsSettledSnapshot 验证 Done 执行名下最后一个待定效果为 Schedule 时，
// 收到 EffectCancelRequested(EFFECT_KIND_SCHEDULE) 后立即触发 trimSettled 清空 ExactSnapshot。
func TestScheduleCancelTrimsSettledSnapshot(t *testing.T) {
	due := timestamppb.New(time.Unix(2000, 0).UTC())
	effectID := ScheduleEffectID("s1")
	st, err := Reduce(build(
		created(),
		requested("r1"),
		attempt("r1", 1),
		&v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
			ExecId: "r1", ExecEpoch: 1, ProposalId: "p1", StateRev: 1, ConsumedSeq: 3,
			ExactSnapshot: []byte("exact-state"),
			EffectIds:     []string{effectID},
			ControlKind:   v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
		}}},
		&v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId: effectID, AdapterId: "schedule", CapabilityVersion: "1",
			Kind: v1.EffectKind_EFFECT_KIND_SCHEDULE,
			Disclosure: &v1.EffectDispatched_Schedule{Schedule: &v1.ScheduleDisclosure{
				ScheduleId: "s1", DueAt: due, Input: textBlocks("wake up"), By: "agent",
			}},
		}}},
	))
	if err != nil {
		t.Fatal(err)
	}
	exec := st.Executions.Get("r1")
	if exec == nil || exec.Status != ExecutionDone || string(exec.ExactSnapshot) != "exact-state" {
		t.Fatalf("before schedule cancel: exec=%+v", exec)
	}
	cancelEv := &v1.Event{
		Id: "cancel-1", SessionId: st.SessionID, Seq: st.Seq + 1, Time: timestamppb.New(time.Unix(1000, 0).UTC()),
		Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{
			EffectId: effectID, Kind: v1.EffectKind_EFFECT_KIND_SCHEDULE, By: "end_user",
		}},
	}
	if err := st.Apply(cancelEv); err != nil {
		t.Fatal(err)
	}
	after := st.Executions.Get("r1")
	if len(after.ExactSnapshot) != 0 || after.ExactSnapshotRef != "" {
		t.Fatalf("ExactSnapshot was not trimmed after schedule cancel: snapshot=%q ref=%q", after.ExactSnapshot, after.ExactSnapshotRef)
	}
}

// TestUnhandledFailedEffectReasonPriority 验证未消费异常效果的失败码按严格严重度归类：
// CONFLICTED_REVIEW > UNKNOWN > FAILED_CONFIRMED。
func TestUnhandledFailedEffectReasonPriority(t *testing.T) {
	cases := []struct {
		name     string
		outcomes []v1.OutcomeKnowledge
		want     string
	}{
		{
			name:     "failed_confirmed_only",
			outcomes: []v1.OutcomeKnowledge{v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED},
			want:     "effect_failed_after_done",
		},
		{
			name:     "unknown_only",
			outcomes: []v1.OutcomeKnowledge{v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN},
			want:     "effect_outcome_unknown_after_done",
		},
		{
			name:     "conflicted_review_only",
			outcomes: []v1.OutcomeKnowledge{v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW},
			want:     "effect_conflicted_review_after_done",
		},
		{
			name: "failed_then_unknown",
			outcomes: []v1.OutcomeKnowledge{
				v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED,
				v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN,
			},
			want: "effect_outcome_unknown_after_done",
		},
		{
			name: "unknown_then_failed",
			outcomes: []v1.OutcomeKnowledge{
				v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN,
				v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED,
			},
			want: "effect_outcome_unknown_after_done",
		},
		{
			name: "failed_unknown_conflicted",
			outcomes: []v1.OutcomeKnowledge{
				v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED,
				v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN,
				v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW,
			},
			want: "effect_conflicted_review_after_done",
		},
		{
			name: "unknown_before_conflicted",
			outcomes: []v1.OutcomeKnowledge{
				v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN,
				v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW,
			},
			want: "effect_conflicted_review_after_done",
		},
		{
			name: "conflicted_before_unknown",
			outcomes: []v1.OutcomeKnowledge{
				v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW,
				v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN,
			},
			want: "effect_conflicted_review_after_done",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			effects := make(map[string]EffectTrack, len(tc.outcomes))
			ids := make([]string, len(tc.outcomes))
			for i, outcome := range tc.outcomes {
				id := "eff_" + string(rune('a'+i))
				ids[i] = id
				effects[id] = EffectTrack{OutcomeKnowledge: outcome, OutcomeSeq: 5}
			}
			exec := &Execution{ExecID: "r1", Status: ExecutionDone, ConsumedSeq: 3, EffectIDs: ids}
			st := &State{EffectStates: NewEffectIndex(effects)}
			if got := exec.UnhandledFailedEffectReason(st); got != tc.want {
				t.Fatalf("UnhandledFailedEffectReason() = %q, want %q", got, tc.want)
			}
		})
	}
}
