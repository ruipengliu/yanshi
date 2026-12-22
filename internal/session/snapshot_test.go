package session_test

import (
	"context"
	"reflect"
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/clock"
	"yanshi/internal/eventlog/memlog"
	"yanshi/internal/ids"
	"yanshi/internal/policy"
	"yanshi/internal/session"
	"yanshi/internal/session/snapshottest"
)

func TestMemSnapshots(t *testing.T) {
	snapshottest.Run(t, func(*testing.T) session.Snapshots { return session.NewMemSnapshots() })
}

// richLog 覆盖投影的全部字段：多个 Run、审批、路由调用、召回、压缩、关闭。
func richLog() []*v1.Event {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	ev := func(p any) *v1.Event {
		e := &v1.Event{Time: timestamppb.New(t0)}
		switch p := p.(type) {
		case *v1.SessionCreated:
			e.Payload = &v1.Event_SessionCreated{SessionCreated: p}
		case *v1.RunRequested:
			e.Payload = &v1.Event_RunRequested{RunRequested: p}
		case *v1.AttemptStarted:
			e.Payload = &v1.Event_AttemptStarted{AttemptStarted: p}
		case *v1.MemoryRecalled:
			e.Payload = &v1.Event_MemoryRecalled{MemoryRecalled: p}
		case *v1.AssistantMessage:
			e.Payload = &v1.Event_AssistantMessage{AssistantMessage: p}
		case *v1.ApprovalRequested:
			e.Payload = &v1.Event_ApprovalRequested{ApprovalRequested: p}
		case *v1.RunSuspended:
			e.Payload = &v1.Event_RunSuspended{RunSuspended: p}
		case *v1.ApprovalDecided:
			e.Payload = &v1.Event_ApprovalDecided{ApprovalDecided: p}
		case *v1.ToolCallStarted:
			e.Payload = &v1.Event_ToolCallStarted{ToolCallStarted: p}
		case *v1.ToolResult:
			e.Payload = &v1.Event_ToolResult{ToolResult: p}
		case *v1.ContextCompacted:
			e.Payload = &v1.Event_ContextCompacted{ContextCompacted: p}
		case *v1.RunCompleted:
			e.Payload = &v1.Event_RunCompleted{RunCompleted: p}
		case *v1.Steered:
			e.Payload = &v1.Event_Steered{Steered: p}
		case *v1.RunInterrupted:
			e.Payload = &v1.Event_RunInterrupted{RunInterrupted: p}
		case *v1.SessionClosed:
			e.Payload = &v1.Event_SessionClosed{SessionClosed: p}
		case *v1.AgentSwitched:
			e.Payload = &v1.Event_AgentSwitched{AgentSwitched: p}
		case *v1.ContentModerated:
			e.Payload = &v1.Event_ContentModerated{ContentModerated: p}
		case *v1.CallStarted:
			e.Payload = &v1.Event_CallStarted{CallStarted: p}
		case *v1.CallTranscript:
			e.Payload = &v1.Event_CallTranscript{CallTranscript: p}
		case *v1.CallEnded:
			e.Payload = &v1.Event_CallEnded{CallEnded: p}
		case *v1.BackgroundCancelled:
			e.Payload = &v1.Event_BackgroundCancelled{BackgroundCancelled: p}
		}
		return e
	}
	text := []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "x"}}}}
	call := func(ids ...string) []*v1.ToolCall {
		var out []*v1.ToolCall
		for _, id := range ids {
			out = append(out, &v1.ToolCall{CallId: id, Capability: "pc__send", ArgumentsJson: "{}"})
		}
		return out
	}
	bgDeadline := timestamppb.New(t0.Add(24 * time.Hour))
	backgrounded := func(id string) *v1.ToolResult {
		return &v1.ToolResult{RunId: "r3", Attempt: 1, CallId: id, Content: text,
			Backgrounded: &v1.Backgrounded{NodeId: "n1", Deadline: bgDeadline}}
	}
	bgResult := &v1.ContentBlock{Kind: &v1.ContentBlock_BackgroundResult{BackgroundResult: &v1.BackgroundResult{
		CallId: "c2", Capability: "pc__send", Content: text, Reason: session.BackgroundReasonResult}}}
	callStart := ev(&v1.CallStarted{CallId: "vc1", DeviceId: "phone", Model: "volc/x", Voice: "v"})
	callStart.Id = "stream"
	rejected := streamToolRequestEvent()
	rejected.Id = "rejected"
	retry := streamToolRequestEvent()
	retry.Id, retry.GetStreamToolRequested().Generation = "retry", 2
	accepted := ev(&v1.RunRequested{RunId: "r2", Input: text, FromCall: "vc1"})
	accepted.Envelope = &v1.EventEnvelope{CausalEventId: retry.GetId()}
	return []*v1.Event{
		ev(&v1.SessionCreated{BusinessLine: "bl", EndUser: "u", Agent: &v1.AgentRef{Name: "a", Version: "1"}}),
		ev(&v1.RunRequested{RunId: "r1", Input: text}),
		ev(&v1.AttemptStarted{RunId: "r1", Attempt: 1, LiveEndpoint: "http://p1"}),
		ev(&v1.MemoryRecalled{RunId: "r1", Attempt: 1, Items: []*v1.RecalledMemory{{Id: "m1", BusinessLine: "bl", Category: "plan", Content: "c"}}}),
		ev(&v1.AssistantMessage{RunId: "r1", Attempt: 1, ToolCalls: call("c1")}),
		ev(&v1.ApprovalRequested{RunId: "r1", Attempt: 1, CallId: "c1", Summary: "s", Deadline: timestamppb.New(t0.Add(time.Hour))}),
		ev(&v1.RunSuspended{RunId: "r1", Attempt: 1}),
		ev(&v1.ApprovalDecided{RunId: "r1", CallId: "c1", Approved: true}),
		ev(&v1.AttemptStarted{RunId: "r1", Attempt: 2, LiveEndpoint: "http://p2"}),
		ev(&v1.ToolCallStarted{RunId: "r1", Attempt: 2, CallId: "c1", NodeId: "n1", Deadline: timestamppb.New(t0.Add(time.Minute))}),
		ev(&v1.RunSuspended{RunId: "r1", Attempt: 2}),
		ev(&v1.ToolResult{RunId: "r1", CallId: "c1", Content: text}),
		ev(&v1.AttemptStarted{RunId: "r1", Attempt: 3}),
		// 输出审核不可用（ADR-0054）：两次挂起，等待计数跨 Attempt 保留，写入 AssistantMessage 时清零。
		ev(&v1.RunSuspended{RunId: "r1", Attempt: 3, Reason: session.SuspendModeration, Until: timestamppb.New(t0.Add(30 * time.Second))}),
		ev(&v1.AttemptStarted{RunId: "r1", Attempt: 4}),
		ev(&v1.RunSuspended{RunId: "r1", Attempt: 4, Reason: session.SuspendModeration, Until: timestamppb.New(t0.Add(time.Minute))}),
		ev(&v1.AttemptStarted{RunId: "r1", Attempt: 5}),
		ev(&v1.AttemptStarted{RunId: "r1", Attempt: 6}), // 接管
		ev(&v1.ContextCompacted{RunId: "r1", Attempt: 6, ThroughSeq: 12, Summary: text}),
		ev(&v1.ContentModerated{RunId: "r1", Attempt: 6, Stage: "output", Labels: []string{"mock"}}),
		ev(&v1.AssistantMessage{RunId: "r1", Attempt: 6, Content: text}),
		ev(&v1.RunCompleted{RunId: "r1", Attempt: 6}),
		ev(&v1.AgentSwitched{From: &v1.AgentRef{Name: "a", Version: "1"}, To: &v1.AgentRef{Name: "a", Version: "2"}, Reason: "withdrawn"}),
		callStart,
		ev(&v1.CallTranscript{CallId: "vc1", Role: "user", Text: "看看 PPT"}),
		rejected,
		streamToolSettledEvent(),
		retry,
		accepted,
		ev(&v1.CallTranscript{CallId: "vc1", Role: "assistant", Text: "好的", Interrupted: true}),
		ev(&v1.AttemptStarted{RunId: "r2", Attempt: 1}),
		ev(&v1.RunSuspended{RunId: "r2", Attempt: 1, Reason: "end_user_quota", Until: timestamppb.New(t0.Add(24 * time.Hour))}),
		ev(&v1.Steered{RunId: "r2", Input: text}),
		ev(&v1.RunInterrupted{RunId: "r2", By: "user"}),
		ev(&v1.CallEnded{CallId: "vc1", Reason: "hangup"}),
		// 后台调用：三个调用转入后台，一个的结果开启新 Run，一个被取消，一个到关闭时仍未了结。
		ev(&v1.RunRequested{RunId: "r3", Input: text}),
		ev(&v1.AttemptStarted{RunId: "r3", Attempt: 1}),
		ev(&v1.AssistantMessage{RunId: "r3", Attempt: 1, ToolCalls: call("c2", "c3", "c4")}),
		ev(&v1.ToolCallStarted{RunId: "r3", Attempt: 1, CallId: "c2", NodeId: "n1", Deadline: timestamppb.New(t0.Add(time.Minute))}),
		ev(backgrounded("c2")),
		ev(&v1.ToolCallStarted{RunId: "r3", Attempt: 1, CallId: "c3", NodeId: "n1", Deadline: timestamppb.New(t0.Add(time.Minute))}),
		ev(backgrounded("c3")),
		ev(&v1.ToolCallStarted{RunId: "r3", Attempt: 1, CallId: "c4", NodeId: "n1", Deadline: timestamppb.New(t0.Add(time.Minute))}),
		ev(backgrounded("c4")),
		ev(&v1.AssistantMessage{RunId: "r3", Attempt: 1, Content: text, LoopState: []byte{0, 1}, LoopStateVersion: "v1"}),
		ev(&v1.RunCompleted{RunId: "r3", Attempt: 1}),
		ev(&v1.RunRequested{RunId: "r4", Input: []*v1.ContentBlock{bgResult}}),
		ev(&v1.BackgroundCancelled{CallId: "c3", Capability: "pc__send", By: "phone"}),
		ev(&v1.RunInterrupted{RunId: "r4", By: "user"}),
		ev(&v1.RunRequested{RunId: "r6", Input: text}),
		ev(&v1.AttemptStarted{RunId: "r6", Attempt: 1}),
		ev(&v1.AssistantMessage{RunId: "r6", Attempt: 1, ToolCalls: []*v1.ToolCall{{CallId: "c6", Capability: "echo", ArgumentsJson: "{}"}}}),
		ev(&v1.ToolCallStarted{RunId: "r6", Attempt: 1, CallId: "c6"}),
		ev(&v1.ToolResult{RunId: "r6", Attempt: 1, CallId: "c6", Content: text}),
		ev(&v1.RunInterrupted{RunId: "r6", By: "user"}),
		ev(&v1.SessionClosed{By: "user"}),
	}
}

// TestSnapshotAtEveryPositionMatchesReplay：在日志的每个位置取快照，恢复后应用剩余事件，
// 结果必须与完整回放一致；快照每 1 条写一次时，Load 的结果也必须一致。
func TestSnapshotAtEveryPositionMatchesReplay(t *testing.T) {
	ctx := context.Background()
	log := memlog.New()
	events := richLog()
	if _, err := log.Append(ctx, "s", 0, nil, events...); err != nil {
		t.Fatal(err)
	}
	all, _ := log.Read(ctx, "s", 0, 0)
	full, err := session.Reduce(all)
	if err != nil {
		t.Fatal(err)
	}
	for k := 1; k <= len(all); k++ {
		prefix, err := session.Reduce(all[:k])
		if err != nil {
			t.Fatal(err)
		}
		snap := prefix.Snapshot()
		if !slices.EqualFunc(snap.GetHistory(), prefix.History, func(a, b *v1.Event) bool { return proto.Equal(a, b) }) {
			t.Fatalf("snapshot at %d changed history", k)
		}
		raw, err := proto.Marshal(snap)
		if err != nil {
			t.Fatal(err)
		}
		snap = new(v1.SessionSnapshot)
		if err := proto.Unmarshal(raw, snap); err != nil {
			t.Fatal(err)
		}
		st, err := session.FromSnapshot(snap)
		if err != nil || !session.Equal(prefix, st) {
			t.Fatalf("snapshot at %d failed to restore the prefix: %v", k, err)
		}
		for _, e := range all[k:] {
			if err := st.Apply(e); err != nil {
				t.Fatalf("snapshot at %d: apply seq %d: %v", k, e.GetSeq(), err)
			}
		}
		if !session.Equal(st, full) {
			t.Fatalf("snapshot at %d diverges from replay", k)
		}
		store := &session.Store{Log: log, Snapshots: fixedSnapshot{session.NewMemSnapshots(), snap}}
		if loaded, err := store.Load(ctx, "s"); err != nil || !session.Equal(loaded, full) {
			t.Fatalf("从第 %d 条快照恢复的结果与完整回放不符，err=%v", k, err)
		}
	}
	store := &session.Store{Log: log, IDs: ids.Sequential("e"), Clock: clock.Real{}, Snapshots: session.NewMemSnapshots(), SnapshotEvery: 1}
	for range 2 { // 第一次写快照，第二次从快照加载
		st, err := store.Load(ctx, "s")
		if err != nil || !session.Equal(st, full) {
			t.Fatalf("load = %v", err)
		}
	}
	if _, err := session.FromSnapshot(&v1.SessionSnapshot{Version: session.ProjectionVersion + 1}); err == nil {
		t.Fatal("accepted a snapshot of another projection version")
	}
}

// TestSnapshotIgnoredAfterLogDeleted：日志删除后残留的快照不能让 Session 复活。
func TestSnapshotIgnoredAfterLogDeleted(t *testing.T) {
	ctx := context.Background()
	log := memlog.New()
	_, _ = log.Append(ctx, "s", 0, nil, richLog()...)
	snaps := session.NewMemSnapshots()
	store := &session.Store{Log: log, IDs: ids.Sequential("e"), Clock: clock.Real{}, Snapshots: snaps, SnapshotEvery: 1}
	if _, err := store.Load(ctx, "s"); err != nil || !snaps.Has("s") {
		t.Fatalf("snapshot not written: %v", err)
	}
	_ = log.Delete(ctx, "s")
	st, err := store.Load(ctx, "s")
	if err != nil || st.Created != nil || st.Seq != 0 {
		t.Fatalf("deleted session resurrected from snapshot: seq %d, %v", st.Seq, err)
	}
}

// TestSnapshotCoversEveryField：投影新增字段时，必须同时写进快照（Snapshot/FromSnapshot）并加入这里的清单，
// 否则从快照恢复会悄悄丢失它——而 Equal 按快照比较，看不出差别。
func TestSnapshotCoversEveryField(t *testing.T) {
	covered := map[string][]string{
		"State":          {"SessionID", "Seq", "Created", "CreatedEnvelope", "compactedDisclosure", "recalledDisclosure", "EffectDisclosures", "Agent", "Closed", "Compaction", "CompactedAt", "Runs", "Past", "History", "streamToolRequests", "pendingCallTools", "callIDsOld", "callIDs", "Inputs", "ActiveCall", "Delegated", "Background", "Schedules", "SupersededRuns", "SupersededCardCalls", "Executions", "DispatchedEffects", "EffectStates"},
		"RunSummary":     {"ID", "Status", "RequestedAt", "Attempt", "Turns", "FromBackground"},
		"Run":            {"ID", "Status", "RequestedAt", "Attempt", "LiveEndpoint", "Takeovers", "StalledTakeovers", "Turns", "Recall", "Recalled", "Calls", "SuspendReason", "SuspendedUntil", "ModerationWaits", "ModerationWaitSince", "Compactions", "OutputTokens", "Resume", "Decisions", "FromBackground", "Request", "RequestedSeq", "Steered", "LoopState", "LoopStateVersion"},
		"Call":           {"Call", "SourceConsumedSeq", "SourceBindingSHA256", "StartedAttempts", "StartedReadOnly", "NodeID", "Deadline", "DispatchedAt", "Done", "Background", "Approval"},
		"Schedule":       {"Created", "Envelope", "Last", "NextDue"},
		"BackgroundCall": {"CallID", "RunID", "NodeID", "Capability", "Deadline"},
		"Approval":       {"Summary", "Deadline", "Decided", "Approved"},
		"InputRef":       {"ID", "RunID", "Steered", "Answered"},
		"ActiveCall":     {"ID", "DeviceID", "StartedAt", "streamID"},
		"Execution":      {"ExecID", "RootExecID", "BizVersion", "SourceRunID", "ExecEpoch", "StateRev", "ConsumedSeq", "StartSeq", "ExactSnapshot", "ExactSnapshotRef", "BizStateVersion", "Active", "Status", "ControlKind", "WaitEffectIDs", "EffectIDs", "ResumeAt", "FailureCode", "CallBudget"},
		"EffectTrack":    {"Approval", "Decision", "OutcomeKnowledge", "CancelDisposition", "OutcomeSeq"},
	}
	for _, v := range []any{session.State{}, session.RunSummary{}, session.Run{}, session.Call{}, session.Approval{}, session.InputRef{}, session.ActiveCall{}, session.BackgroundCall{}, session.Schedule{}, session.Execution{}, session.EffectTrack{}} {
		typ := reflect.TypeOf(v)
		want := covered[typ.Name()]
		var got []string
		for i := range typ.NumField() {
			// pendingSchedule 仅为同批配对的暂态，不允许生成快照。
			if typ.Field(i).Name != "pendingSchedule" {
				got = append(got, typ.Field(i).Name)
			}
		}
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("%s fields %v, snapshot covers %v: update snapshot.go and bump ProjectionVersion", typ.Name(), got, want)
		}
	}
}

// TestModerationWaits：因输出审核不可用的挂起跨 Attempt 计数，记下第一次挂起的事件时间；它不是配额挂起；
// 写入 AssistantMessage 时清零（ADR-0054）。
func TestModerationWaits(t *testing.T) {
	ctx := context.Background()
	log := memlog.New()
	if _, err := log.Append(ctx, "s", 0, nil, richLog()...); err != nil {
		t.Fatal(err)
	}
	events, _ := log.Read(ctx, "s", 0, 0)
	var st *session.State
	for k := range events {
		prefix, err := session.Reduce(events[:k+1])
		if err != nil {
			t.Fatal(err)
		}
		if s := events[k].GetRunSuspended(); s != nil && s.GetReason() == session.SuspendModeration {
			st = prefix
		}
		if events[k].GetAssistantMessage().GetRunId() == "r1" && st != nil {
			if r := prefix.Run("r1"); r.ModerationWaits != 0 || !r.ModerationWaitSince.IsZero() {
				t.Fatalf("waits not reset by AssistantMessage: %d since %s", r.ModerationWaits, r.ModerationWaitSince)
			}
		}
	}
	if st == nil {
		t.Fatal("fixture has no moderation suspension")
	}
	r := st.Run("r1")
	if r.ModerationWaits != 2 || !r.ModerationWaitSince.Equal(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)) || !r.ModerationSuspended() || r.QuotaSuspended() {
		t.Fatalf("after two moderation suspensions: waits %d since %s moderation %v quota %v",
			r.ModerationWaits, r.ModerationWaitSince, r.ModerationSuspended(), r.QuotaSuspended())
	}
}

func TestExecutionRootSurvivesProjectionSnapshot(t *testing.T) {
	ctx := t.Context()
	log := memlog.New()
	store := &session.Store{Log: log, Clock: clock.Real{}, IDs: ids.Sequential("root")}
	st := &session.State{SessionID: "s"}
	if err := store.Commit(ctx, st,
		&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{}}},
		&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{
			ExecId: "child", RootExecId: "root", ExecEpoch: 1, BizVersion: "v1", CallBudget: &v1.ExecutionCallBudget{Version: 1, Limit: proto.Int64(0)},
		}}},
		&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{
			ExecId: "child", ExecEpoch: 2, BizVersion: "v1",
		}}},
		&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{
			ExecId: "standalone", ExecEpoch: 1, BizVersion: "v1",
		}}},
	); err != nil {
		t.Fatal(err)
	}
	raw, err := proto.Marshal(st.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	snap := new(v1.SessionSnapshot)
	if err := proto.Unmarshal(raw, snap); err != nil {
		t.Fatal(err)
	}
	restored, err := session.FromSnapshot(snap)
	if err != nil {
		t.Fatal(err)
	}
	budget := restored.Executions["child"].CallBudget
	if budget.GetVersion() != 1 || budget.Limit == nil || budget.GetLimit() != 0 || restored.Executions["standalone"].CallBudget != nil {
		t.Fatal("lost zero limit or invented legacy budget")
	}
	for _, invalid := range []*v1.ExecutionCallBudget{{Version: 1}, {Version: 1, Limit: proto.Int64(1)}, {Version: 2, Limit: proto.Int64(0)}} {
		takeover := &v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "child", ExecEpoch: 3, BizVersion: "v1", CallBudget: invalid}}}
		if err := applyNext(restored.Clone(), takeover); err == nil {
			t.Fatalf("changed budget on takeover: %v", invalid)
		}
	}
	if restored.Executions["child"].RootExecID != "root" || restored.Executions["standalone"].RootExecID != "standalone" {
		t.Fatalf("restored execution roots = %v", restored.Executions)
	}
}

func TestRestoredEffectDisclosuresDoNotShareMap(t *testing.T) {
	snap := &v1.SessionSnapshot{Version: session.ProjectionVersion, EffectDisclosures: map[string][]byte{"effect": {1}}}
	st, err := session.FromSnapshot(snap)
	if err != nil {
		t.Fatal(err)
	}
	delete(st.EffectDisclosures, "effect")
	st.EffectDisclosures["new"] = []byte{1}
	if len(snap.EffectDisclosures) != 1 || len(snap.EffectDisclosures["effect"]) != 1 {
		t.Fatalf("restored projection changed source snapshot: %v", snap.EffectDisclosures)
	}
}

func TestInteractionRetainsOnlyRestrictedDisclosure(t *testing.T) {
	for _, labels := range [][]string{nil, {"sensitivity:private"}, {policy.NoThirdPartyA2A}} {
		st, err := session.Reduce([]*v1.Event{
			{SessionId: "s", Seq: 1, Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "bl", EndUser: "u"}}},
			{SessionId: "s", Seq: 2, Envelope: &v1.EventEnvelope{Provenance: v1.Provenance_PROVENANCE_PLATFORM_SYSTEM, DataLabels: labels},
				Payload: &v1.Event_InteractionResponded{InteractionResponded: &v1.InteractionResponded{InteractionId: "i", ResponseId: "r"}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		envelope := st.Snapshot().GetCompactedDisclosure()
		if (envelope != nil) != (len(labels) > 0) || !slices.Equal(envelope.GetDataLabels(), labels) {
			t.Fatalf("interaction with %v produced envelope %v", labels, envelope)
		}
		restored, err := session.FromSnapshot(st.Snapshot())
		if err != nil {
			t.Fatal(err)
		}
		if restored.HasDisclosureConstraints() != slices.Contains(labels, "sensitivity:private") ||
			!slices.Equal(restored.SessionTaintContext().Labels, labels) {
			t.Fatalf("restored interaction disclosure: %+v", restored.SessionTaintContext())
		}
	}
}

type recordedReads struct {
	*memlog.Log
	reads []uint64
}

func (l *recordedReads) Read(ctx context.Context, id string, after uint64, limit int) ([]*v1.Event, error) {
	l.reads = append(l.reads, after)
	return l.Log.Read(ctx, id, after, limit)
}

type fixedSnapshot struct {
	session.Snapshots
	snap *v1.SessionSnapshot
}

func (s fixedSnapshot) Get(context.Context, string) (*v1.SessionSnapshot, error) {
	return s.snap, nil
}

func TestLoadSnapshotChecksIdentityAndReadsAnchorWithTail(t *testing.T) {
	ctx := t.Context()
	log := &recordedReads{Log: memlog.New()}
	events := richLog()
	if _, err := log.Append(ctx, "s", 0, nil, events...); err != nil {
		t.Fatal(err)
	}
	full, err := session.Reduce(events)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name       string
		snapshotAt int
		change     func(*v1.SessionSnapshot)
		want       []uint64
	}{
		{"tail", 3, nil, []uint64{2}},
		{"head", len(events), nil, []uint64{uint64(len(events) - 1)}},
		{"foreign", 3, func(s *v1.SessionSnapshot) { s.SessionId = "other" }, []uint64{0}},
		{"missing-creation", 3, func(s *v1.SessionSnapshot) { s.Created = nil }, []uint64{0}},
		{"stale-version", 3, func(s *v1.SessionSnapshot) { s.Version-- }, []uint64{0}},
		{"missing-anchor", 3, func(s *v1.SessionSnapshot) { s.Seq = uint64(len(events) + 1) }, []uint64{uint64(len(events)), 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			log.reads = nil
			prefix, err := session.Reduce(events[:tc.snapshotAt])
			if err != nil {
				t.Fatal(err)
			}
			snap := prefix.Snapshot()
			if tc.change != nil {
				tc.change(snap)
			}
			store := &session.Store{Log: log, Snapshots: fixedSnapshot{session.NewMemSnapshots(), snap}}
			st, err := store.Load(ctx, "s")
			if err != nil {
				t.Fatal(err)
			}
			if !session.Equal(st, full) || st.SessionID != "s" {
				t.Fatalf("恢复结果偏离日志，session=%q seq=%d", st.SessionID, st.Seq)
			}
			if !slices.Equal(log.reads, tc.want) {
				t.Fatalf("读取起点 %v，期望 %v", log.reads, tc.want)
			}
		})
	}
}
