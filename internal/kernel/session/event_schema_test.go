package session_test

import (
	"context"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func seedSessionEvents(ctx context.Context, tx storage.SessionTx, scope storage.Scope, events ...*v1.Event) error {
	_, err := tx.Transact(ctx, scope, func(context.Context, storage.SessionView) (storage.SessionCommit, error) {
		return storage.SessionCommit{Events: events}, nil
	})
	return err
}

func sampleContractEvents() []*v1.Event {
	return []*v1.Event{
		{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "exec", BizVersion: "v1", ExecEpoch: 1}}},
		{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
			ExecId: "exec", ProposalId: "p", ExecEpoch: 1, StateRev: 1, ExactSnapshot: []byte{1, 2},
		}}},
		{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{EffectId: "effect", AdapterId: "adapter", CapabilityVersion: "v1"}}},
		{Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{EffectId: "effect"}}},
		{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
			EffectId: "effect", FactId: "fact", OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
		}}},
		{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId: "interaction", AdapterId: "interaction", CapabilityVersion: "v1",
			Kind: v1.EffectKind_EFFECT_KIND_INTERACTION,
			Disclosure: &v1.EffectDispatched_Interaction{Interaction: &v1.InteractionDisclosure{
				ExecId: "exec",
			}},
		}}},
		{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
			EffectId: "interaction", FactId: "reply", Kind: v1.EffectKind_EFFECT_KIND_INTERACTION,
			OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
		}}},
	}
}

func p0EventName(e *v1.Event) string {
	r := e.ProtoReflect()
	return string(r.WhichOneof(r.Descriptor().Oneofs().ByName("payload")).Name())
}

func applyNext(st *session.State, e *v1.Event) error {
	e.SessionId, e.Seq = st.SessionID, st.Seq+1
	return st.Apply(e)
}

func TestP0EventReplay(t *testing.T) {
	// 将新事件混入含有 Run、Attempt、上下文与后台调用的旧日志。
	ctx := context.Background()
	cores := memstore.New(memstore.Options{}).CoreStores()
	log := cores.Log
	legacy := richLog()
	added := append(sampleContractEvents(), &v1.Event{Payload: &v1.Event_ExecutionInterrupted{ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: "exec", By: "user"}}})
	for _, event := range added {
		event.Envelope = &v1.EventEnvelope{ExecId: "exec", BizVersion: "v1"}
	}
	// 保留旧事件引用的序号，把新事件插在关闭之前。
	beforeClose := len(legacy) - 1
	events := make([]*v1.Event, 0, len(legacy)+len(added))
	events = append(events, legacy[:beforeClose]...)
	events = append(events, added...)
	events = append(events, legacy[beforeClose])
	if err := seedSessionEvents(ctx, cores.SessionTx, lifecycle.SessionOnly("s"), events...); err != nil {
		t.Fatal(err)
	}
	st, err := (&session.Store{Log: log}).Load(ctx, "s")
	if err != nil {
		t.Fatal(err)
	}
	legacyCores := memstore.New(memstore.Options{}).CoreStores()
	if err := seedSessionEvents(ctx, legacyCores.SessionTx, lifecycle.SessionOnly("s"), legacy...); err != nil {
		t.Fatal(err)
	}
	legacyState, err := (&session.Store{Log: legacyCores.Log}).Load(ctx, "s")
	if err != nil {
		t.Fatal(err)
	}
	if st.Seq != legacyState.Seq+uint64(len(added)) {
		t.Fatalf("unexpected replay seq %d", st.Seq)
	}
	legacyState.Seq = st.Seq
	legacyState.Executions, legacyState.EffectStates = st.Executions, st.EffectStates
	legacyState.ContextFacts = st.ContextFacts
	if !session.Equal(st, legacyState) {
		t.Fatal("new facts changed legacy projection")
	}
	prefix, err := log.Read(ctx, "s", 0, beforeClose+len(added))
	if err != nil {
		t.Fatal(err)
	}
	st, err = session.Reduce(prefix[:beforeClose])
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range prefix[beforeClose:] {
		t.Run(p0EventName(e), func(t *testing.T) {
			if e.GetEnvelope().GetExecId() != "exec" {
				t.Fatal("event envelope lost during replay")
			}
			before := st.Snapshot()
			envs := session.SelectEnvelopes(st, e)
			var env *outbox.Envelope
			if len(envs) > 0 {
				env = &envs[0]
			}
			if e.GetEffectEvidenceRecorded() != nil {
				wantEffect := e.GetEffectEvidenceRecorded().GetEffectId()
				if env == nil || env.Kind != outbox.EffectReconciled || env.EffectID != wantEffect {
					t.Fatalf("unexpected evidence envelope: %+v", env)
				}
			} else if env != nil {
				t.Fatalf("unexpected envelope: %+v", env)
			}
			if err := st.Apply(e); err != nil {
				t.Fatal(err)
			}
			before.Seq++
			after := st.Snapshot()
			before.Executions, before.DispatchedEffects, before.EffectStates = after.Executions, after.DispatchedEffects, after.EffectStates
			if e.GetEffectDispatched().GetInteraction() != nil || e.GetEffectEvidenceRecorded().GetKind() == v1.EffectKind_EFFECT_KIND_INTERACTION {
				if len(after.History) != len(before.History)+1 {
					t.Fatalf("expected one appended history event for %s", p0EventName(e))
				}
				before.History = after.History
			}
			if !proto.Equal(after, before) {
				t.Fatal("P0 event altered legacy projection")
			}
		})
	}
}

func TestP0MissingEventFields(t *testing.T) {
	_, st, _, _ := scheduleProjection(t)
	for _, event := range sampleContractEvents() {
		r := event.ProtoReflect()
		payload := r.WhichOneof(r.Descriptor().Oneofs().ByName("payload"))
		// 最小合法样例只设置核心字段，逐个删除以验证任何一个缺失都会拒绝。
		r.Get(payload).Message().Range(func(field protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
			if field.Name() == "exact_snapshot" || field.Name() == "outcome_knowledge" ||
				(p0EventName(event) == "effect_evidence_recorded" && field.Name() == "kind") {
				return true
			}
			t.Run(p0EventName(event)+"/"+string(field.Name()), func(t *testing.T) {
				bad := proto.CloneOf(event)
				bad.ProtoReflect().Get(payload).Message().Clear(field)
				before := st.Snapshot()
				if err := applyNext(st, bad); err == nil {
					t.Fatal("event without a core field was accepted")
				}
				if !proto.Equal(st.Snapshot(), before) {
					t.Fatal("invalid event modified the projection")
				}
			})
			return true
		})
		if err := applyNext(st, event); err != nil {
			t.Fatalf("valid fixture %s: %v", p0EventName(event), err)
		}
	}
	unknown := &v1.Event{}
	unknown.ProtoReflect().SetUnknown(protowire.AppendBytes(protowire.AppendTag(nil, 49, protowire.BytesType), nil))
	if err := applyNext(st, unknown); err == nil || !strings.Contains(err.Error(), "unknown event payload") {
		t.Fatalf("unknown event: %v", err)
	}
}

func TestP0ClosedEventAllowlist(t *testing.T) {
	_, st, schedule, clk := scheduleProjection(t)
	ev := scheduleEvent(schedule)
	ev.Time = timestamppb.New(clk.Now())
	if err := applyNext(st, ev); err != nil {
		t.Fatal(err)
	}
	if err := applyNext(st, sampleContractEvents()[2]); err != nil {
		t.Fatal(err)
	}
	if err := applyNext(st, sampleContractEvents()[5]); err != nil {
		t.Fatal(err)
	}
	if err := applyNext(st, &v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: "end_user"}}}); err != nil {
		t.Fatal(err)
	}

	for _, e := range sampleContractEvents() {
		t.Run(p0EventName(e), func(t *testing.T) {
			err := applyNext(st, e)
			if e.GetEffectEvidenceRecorded() != nil {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), "session is closed") {
				t.Fatalf("closed session application: %v", err)
			}
		})
	}

	for _, e := range []*v1.Event{
		{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "r"}}},
		{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{EffectId: "effect"}}},
		{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{EffectId: "unknown", FactId: "late"}}},
	} {
		if err := applyNext(st, e); err == nil {
			t.Fatalf("closed session accepted %T", e.GetPayload())
		}
	}
	if st.Seq != 7 {
		t.Fatalf("closed session seq = %d, want 7", st.Seq)
	}
}

func TestP0V29SnapshotReplaysLog(t *testing.T) {
	if session.ProjectionVersion <= 29 {
		t.Fatalf("projection version = %d, want > 29", session.ProjectionVersion)
	}
	ctx := context.Background()
	cores := memstore.New(memstore.Options{}).CoreStores()
	log := cores.Log
	events := richLog()
	closeEvent := events[len(events)-1]
	events[len(events)-1] = sampleContractEvents()[2]
	events = append(events, closeEvent)
	late := &v1.Event{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
		EffectId: "effect", FactId: "late",
	}}}
	if err := seedSessionEvents(ctx, cores.SessionTx, lifecycle.SessionOnly("s"), append(events, late)...); err != nil {
		t.Fatal(err)
	}
	snapshots := memstore.New(memstore.Options{}).CoreStores().Snapshots
	stale := &v1.SessionSnapshot{Version: 29, Seq: uint64(len(events)), SessionId: "s", Created: &v1.SessionCreated{BusinessLine: "stale"}}
	if err := snapshots.Put(ctx, stale); err != nil {
		t.Fatal(err)
	}
	store := &session.Store{Log: log, Snapshots: snapshots, SnapshotEvery: 1}
	st, err := store.Load(ctx, "s")
	if err != nil {
		t.Fatal(err)
	}
	all, err := log.Read(ctx, "s", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	want, err := session.Reduce(all)
	if err != nil {
		t.Fatal(err)
	}
	if !session.Equal(st, want) || st.Seq != uint64(len(events)+1) {
		t.Fatal("v29 snapshot suppressed full replay")
	}
	snap, err := snapshots.Get(ctx, "s")
	if err != nil || snap.GetVersion() != session.ProjectionVersion {
		t.Fatalf("replayed snapshot version = %d, err = %v", snap.GetVersion(), err)
	}
}
