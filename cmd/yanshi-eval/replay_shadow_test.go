package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/capability"
	"yanshi/internal/effect"
	"yanshi/internal/model"
	"yanshi/internal/replay"
	"yanshi/internal/runtime"
	"yanshi/internal/session"
)

func appendFacts(t *testing.T, c shadowCase, when time.Time, events ...*v1.Event) shadowCase {
	t.Helper()
	c.Events = append([]json.RawMessage(nil), c.Events...)
	for _, e := range events {
		e.SessionId, e.Seq, e.Time = c.SessionID, uint64(len(c.Events)+1), timestamppb.New(when)
		b, err := protojson.Marshal(e)
		if err != nil {
			t.Fatal(err)
		}
		c.Events = append(c.Events, b)
	}
	c.ThroughSeq = uint64(len(c.Events))
	return c
}

var recordedTime = time.Unix(1700000000, 0).UTC()

func createdCase(t *testing.T) shadowCase {
	return appendFacts(t, shadowCase{Cut: replay.Cut{SessionID: "fixture"}, Status: "available"}, recordedTime,
		&v1.Event{Envelope: &v1.EventEnvelope{BizVersion: runtime.EntryAStandard}, Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
			Agent: &v1.AgentRef{Name: "a", Version: "v1"}, BusinessLine: "biz", EndUser: "user",
		}}})
}

func requestCase(t *testing.T) shadowCase {
	c := createdCase(t)
	c.Catalog = &catalogFacts{Local: []capability.Spec{{Name: "clock_now", InputSchema: json.RawMessage(`{"type":"object"}`)}}}
	c = appendFacts(t, c, recordedTime,
		&v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{
			RunId: "run", InputId: "input", Input: model.TextBlocks("私有内容"),
		}}},
		&v1.Event{Payload: &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{RunId: "run", Attempt: 1, WorkerId: "worker"}}})
	// 水位之后的未知载荷不会进入观察。
	c.Events = append(c.Events, json.RawMessage(`{"invalid_event_after_cut":true}`))
	return c
}

func writeTestFile(t *testing.T, name string, data []byte) {
	t.Helper()
	if err := os.WriteFile(name, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func observationArgs(t *testing.T, cases ...shadowCase) []string {
	t.Helper()
	dir := t.TempDir()
	input, key := filepath.Join(dir, "events.jsonl"), filepath.Join(dir, "key")
	var b bytes.Buffer
	for _, c := range cases {
		if err := json.NewEncoder(&b).Encode(c); err != nil {
			t.Fatal(err)
		}
	}
	writeTestFile(t, input, b.Bytes())
	writeTestFile(t, key, bytes.Repeat([]byte{7}, 32))
	return []string{"-input", input, "-key-file", key}
}

func writeAgents(t *testing.T, version string, caps ...string) string {
	t.Helper()
	dir := t.TempDir()
	data := "name: a\nversion: " + version + "\nmodel: ark/replay\ninstructions: 私有指令\ncapabilities: [" + strings.Join(caps, ", ") + "]\n"
	writeTestFile(t, filepath.Join(dir, "agent.yaml"), []byte(data))
	return dir
}

func observeTest(t *testing.T, args []string, agents string) observationFile {
	t.Helper()
	return observeWith(t, newShadowProgram(&deniedShadowExits{}), args, agents)
}

func observeWith(t *testing.T, p shadowProgram, args []string, agents string) observationFile {
	t.Helper()
	var out, stderr bytes.Buffer
	argv := append(append([]string{"replay-observe"}, args...), "-agents", agents)
	if code := p.runCLI(t.Context(), argv, &out, &stderr); code != 0 {
		t.Fatalf("observe exit = %d: %s", code, stderr.String())
	}
	var obs observationFile
	if err := json.Unmarshal(out.Bytes(), &obs); err != nil {
		t.Fatal(err)
	}
	if obs.Schema != observationSchema || !digestOK(obs.Build.ID) || obs.Build.Projection != session.ProjectionVersion {
		t.Fatalf("missing build metadata: %+v", obs.Build)
	}
	for _, private := range []string{"私有指令", "私有内容", "fixture", "clock_now"} {
		if bytes.Contains(out.Bytes(), []byte(private)) {
			t.Fatal("observation contains raw material")
		}
	}
	return obs
}

func compareCLI(t *testing.T, old, next observationFile, wantErr bool) shadowReport {
	t.Helper()
	dir := t.TempDir()
	left, right := filepath.Join(dir, "baseline.json"), filepath.Join(dir, "candidate.json")
	for name, obs := range map[string]observationFile{left: old, right: next} {
		raw, err := json.Marshal(obs)
		if err != nil {
			t.Fatal(err)
		}
		writeTestFile(t, name, raw)
	}
	var out, stderr bytes.Buffer
	p := newShadowProgram(&deniedShadowExits{})
	code := p.runCLI(t.Context(), []string{"replay-shadow", "-baseline", left, "-candidate", right}, &out, &stderr)
	if (code != 0) != wantErr {
		t.Fatalf("comparison exit = %d: %s %s", code, stderr.String(), out.String())
	}
	var report shadowReport
	if err := json.Unmarshal(out.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	return report
}

func TestReplayShadowIndependentProjection(t *testing.T) {
	c := requestCase(t)
	args := observationArgs(t, c)
	agents := writeAgents(t, "v1")
	base := observeTest(t, args, agents)
	if got := compareCLI(t, base, observeTest(t, args, agents), false); got.Matched != 1 {
		t.Fatalf("same build: %+v", got)
	}
	for _, kind := range []replay.Difference{replay.PublicFeed, replay.OutboxIDs} {
		t.Run(string(kind), func(t *testing.T) {
			next := observeTest(t, args, agents)
			next.Build.ID = strings.Repeat("a", 64)
			for _, sample := range next.Samples {
				if sample.Binding != runtime.EntryAStandard {
					t.Fatal("missing binding")
				}
				sample.Digests[kind] = strings.Repeat("b", 64)
			}
			got := compareCLI(t, base, next, true)
			if got.Different != 1 || len(got.Differences) != 1 || got.Differences[kind] != 1 {
				t.Fatalf("candidate-only change: %+v", got)
			}
		})
	}
}

func TestReplayShadowIncompatibleVersionAndSharedSkips(t *testing.T) {
	c := requestCase(t)
	shared := c
	shared.SessionID = "no-original"
	shared.Status, shared.Events = "original_unavailable", nil
	deleted, revoked := shared, shared
	deleted.SessionID, deleted.Status = "deleted", "deleted"
	revoked.SessionID, revoked.Status = "revoked", "revoked"
	args := observationArgs(t, c, shared, deleted, revoked)
	base := observeTest(t, args, writeAgents(t, "v1"))
	next := observeTest(t, args, writeAgents(t, "v2"))
	got := compareCLI(t, base, next, true)
	if got.Different != 1 || got.Differences[replay.Version] != 1 {
		t.Fatalf("missing version: %+v", got)
	}
	for _, kind := range []replay.SkipReason{replay.Deleted, replay.Revoked, replay.OriginalUnavailable} {
		if got.Skipped[kind] != 1 {
			t.Fatalf("shared skip %q: %+v", kind, got)
		}
	}
}

func TestReplayShadowChecksFixedVersionBeforeResuming(t *testing.T) {
	for name, event := range map[string]*v1.Event{
		"suspended": {Payload: &v1.Event_RunSuspended{RunSuspended: &v1.RunSuspended{RunId: "run", Attempt: 1}}},
		"pending_call": {Payload: &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{
			RunId: "run", Attempt: 1, ToolCalls: []*v1.ToolCall{{CallId: "call", Capability: "clock_now", ArgumentsJson: "{}"}},
		}}},
	} {
		t.Run(name, func(t *testing.T) {
			c := requestCase(t)
			c.Events = c.Events[:c.ThroughSeq]
			c = appendFacts(t, c, recordedTime, event)
			events, err := c.Read(t.Context(), c.SessionID, 0, int(c.ThroughSeq))
			if err != nil {
				t.Fatal(err)
			}
			st, err := session.Reduce(events)
			if err != nil {
				t.Fatal(err)
			}
			if r := st.Active(); r == nil || (r.Status != session.RunSuspended && r.PendingCall() == nil) {
				t.Fatal("fixture did not build an active recovery path")
			}
			c.Catalog = nil // 恢复版本检查不依赖构造模型请求。
			args := observationArgs(t, c)
			base := observeTest(t, args, writeAgents(t, "v1"))
			next := observeTest(t, args, writeAgents(t, "v2"))
			if got := compareCLI(t, base, next, true); got.Different != 1 || got.Differences[replay.Version] != 1 {
				t.Fatalf("missing fixed recovery version: %+v", got)
			}
		})
	}
}

func TestReplayShadowCapabilityRemovalChangesRequest(t *testing.T) {
	args := observationArgs(t, requestCase(t))
	base := observeTest(t, args, writeAgents(t, "v1", "clock_now"))
	next := observeTest(t, args, writeAgents(t, "v1"))
	got := compareCLI(t, base, next, true)
	if got.Different != 1 || len(got.Differences) != 1 || got.Differences[replay.ModelRequest] != 1 {
		t.Fatalf("capability removal: %+v", got)
	}
}

func effectCase(t *testing.T) shadowCase {
	return appendEffectFacts(t, createdCase(t), "")
}

func appendEffectFacts(t *testing.T, c shadowCase, runID string) shadowCase {
	t.Helper()
	return appendFacts(t, c, recordedTime,
		&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "exec", RunId: runID, ExecEpoch: 1, BizVersion: "v1"}}},
		&v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
			ExecId: "exec", ExecEpoch: 1, ProposalId: "p", StateRev: 1, ConsumedSeq: c.ThroughSeq + 1, EffectIds: []string{"effect"},
		}}})
}

func withDispatchFacts(c shadowCase, bound, allow, required bool, approval string) shadowCase {
	c.Ledger = &ledgerFacts{ThroughSeq: c.ThroughSeq, Effects: map[string]ledgerEffect{"effect": {
		Plan: &dispatchPlanFacts{Bound: &bound, AllowWithoutApproval: &allow, RequiresApproval: &required}, Approval: approval,
	}}}
	return c
}

func TestReplayShadowApprovalStageAndMissingFacts(t *testing.T) {
	c := effectCase(t)
	agents := writeAgents(t, "v1")
	missing := observeTest(t, observationArgs(t, c), agents)
	if got := compareCLI(t, missing, missing, true); got.Matched != 0 || got.Incomplete != 1 || got.Incomparable[replay.EffectAxes] != 1 {
		t.Fatalf("missing stage treated as equal: %+v", got)
	}
	// 用同一个输入分别运行各自的 CLI 观察。候选故意漏掉了披露策略的额外审批要求。
	args := observationArgs(t, withDispatchFacts(c, true, true, true, "none"))
	base := observeTest(t, args, agents)
	candidate := newShadowProgram(&deniedShadowExits{})
	candidate.initialStage = func(plan effect.DispatchPlan) effect.DispatchStage {
		plan.RequiresApproval = false
		return effect.InitialDispatchStage(plan)
	}
	next := observeWith(t, candidate, args, agents)
	for i, obs := range []observationFile{base, next} {
		want := []effect.DispatchStage{effect.AwaitingApproval, effect.Ready}[i]
		for _, sample := range obs.Samples {
			if len(sample.Dispatch) != 1 {
				t.Fatalf("missing stage: %+v", sample)
			}
			for _, stage := range sample.Dispatch {
				if stage != string(want) {
					t.Fatalf("derived stage = %s, want %s", stage, want)
				}
			}
		}
	}
	if got := compareCLI(t, base, next, true); got.Different != 1 || got.Differences[replay.EffectAxes] != 1 || got.Incomplete != 0 {
		t.Fatalf("approval logic change: %+v", got)
	}
}

func TestReplayDispatchFromRecordedApproval(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		bound, allow, required bool
		proof                  string
		want                   effect.DispatchStage
	}{
		{"planned", false, false, false, "none", effect.Planned},
		{"candidate requires approval", true, true, true, "none", effect.AwaitingApproval},
		{"policy allows", true, true, false, "none", effect.Ready},
		{"verified evidence", true, false, true, "verified", effect.Ready},
		{"unknown evidence", true, true, false, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := withDispatchFacts(effectCase(t), tc.bound, tc.allow, tc.required, tc.proof)
			if got := rawProjection(t, c).Dispatch["effect"]; got != string(tc.want) {
				t.Fatalf("stage = %q, want %q", got, tc.want)
			}
		})
	}
}

func rawProjection(t *testing.T, c shadowCase) replayObservation {
	t.Helper()
	facts, err := c.Read(t.Context(), c.SessionID, 0, int(c.ThroughSeq))
	if err != nil {
		t.Fatal(err)
	}
	st, err := session.Reduce(facts)
	if err != nil {
		t.Fatal(err)
	}
	o, err := observeProjection(st, facts, c.Ledger, effect.InitialDispatchStage)
	if err != nil {
		t.Fatal(err)
	}
	return o
}

func TestReplayScheduleCompletionIsNotInvalidation(t *testing.T) {
	c := createdCase(t)
	due := recordedTime.Add(time.Minute)
	input := model.TextBlocks("提醒")
	for _, id := range []string{"one", "cancelled"} {
		c = appendFacts(t, c, recordedTime, &v1.Event{Payload: &v1.Event_ScheduleCreated{ScheduleCreated: &v1.ScheduleCreated{
			ScheduleId: id, By: "end_user", Start: timestamppb.New(recordedTime), NextDue: timestamppb.New(due),
			At: due.Format(time.RFC3339), TimeZone: "UTC", Input: input,
		}}})
	}
	c = appendFacts(t, c, recordedTime, &v1.Event{Payload: &v1.Event_ScheduleCancelled{ScheduleCancelled: &v1.ScheduleCancelled{ScheduleId: "cancelled", By: "end_user"}}})
	c = appendFacts(t, c, due,
		&v1.Event{Payload: &v1.Event_ScheduleFired{ScheduleFired: &v1.ScheduleFired{ScheduleId: "one", RunId: "r", DueAt: timestamppb.New(due)}}},
		&v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{
			RunId: "r", Input: input, InputId: session.ScheduleInputID("one", due), Schedule: &v1.ScheduleMark{ScheduleId: "one", DueAt: timestamppb.New(due)},
		}}})
	o := rawProjection(t, c)
	var inv invalidatedEntries
	if err := json.Unmarshal(o.Invalidated, &inv); err != nil || len(inv.Schedules) != 1 || !inv.Schedules["cancelled"] ||
		bytes.Contains(o.Waiting, []byte("schedule/")) {
		t.Fatalf("schedule projection: %+v, %s, %v", inv, o.Waiting, err)
	}
}

func TestReplayInteractionExpiresAtRecordedCut(t *testing.T) {
	deadline := recordedTime.Add(time.Minute)
	c := appendFacts(t, effectCase(t), recordedTime,
		&v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{EffectId: "effect", AdapterId: "adapter", CapabilityVersion: "v1"}}},
		&v1.Event{Payload: &v1.Event_InteractionOpened{InteractionOpened: &v1.InteractionOpened{InteractionId: "effect", ExecId: "exec", Kind: "form", Deadline: timestamppb.New(deadline)}}})
	before := rawProjection(t, c)
	c = appendFacts(t, c, deadline, &v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: "r", Input: model.TextBlocks("其他输入")}}})
	after := rawProjection(t, c)
	var inv invalidatedEntries
	if err := json.Unmarshal(after.Invalidated, &inv); err != nil || inv.Interactions["effect"] != "expired" ||
		!bytes.Contains(before.Waiting, []byte("interaction/effect")) || bytes.Contains(after.Waiting, []byte("interaction/effect")) {
		t.Fatalf("interaction at recorded cutoff: %s / %s / %+v", before.Waiting, after.Waiting, inv)
	}
}

func TestReplayInteractionInvalidatedByRedo(t *testing.T) {
	input := model.TextBlocks("原始输入")
	c := appendFacts(t, createdCase(t), recordedTime,
		&v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: "original", Input: input}}},
		&v1.Event{Payload: &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{RunId: "original", Attempt: 1, WorkerId: "worker"}}})
	c = appendFacts(t, appendEffectFacts(t, c, "original"), recordedTime,
		&v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{EffectId: "effect", AdapterId: "adapter", CapabilityVersion: "v1"}}},
		&v1.Event{Payload: &v1.Event_InteractionOpened{InteractionOpened: &v1.InteractionOpened{
			InteractionId: "effect", ExecId: "exec", Kind: "form", Version: 1, Deadline: timestamppb.New(recordedTime.Add(time.Minute)),
		}}},
		&v1.Event{Payload: &v1.Event_RunCompleted{RunCompleted: &v1.RunCompleted{RunId: "original", Attempt: 1}}})
	before := rawProjection(t, c)
	c = appendFacts(t, c, recordedTime, &v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{
		RunId: "redone", Input: input, InputId: "redo", RedoOf: "original",
	}}})
	after := rawProjection(t, c)
	var inv invalidatedEntries
	if err := json.Unmarshal(after.Invalidated, &inv); err != nil || inv.Interactions["effect"] != "redo" ||
		!bytes.Contains(before.Waiting, []byte("interaction/effect")) || bytes.Contains(after.Waiting, []byte("interaction/effect")) {
		t.Fatalf("interaction around Redo: %s / %s / %+v", before.Waiting, after.Waiting, inv)
	}
}
