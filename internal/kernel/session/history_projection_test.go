package session

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
)

func historySequence() []*v1.Event {
	p := cloneProposal()
	p.GetProposalAccepted().ControlKind = v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE
	in := requested("live")
	in.Envelope = &v1.EventEnvelope{Provenance: v1.Provenance_PROVENANCE_USER_DIRECT}
	in.GetInputAccepted().InputId = "stable"
	in.GetInputAccepted().Input = textBlocks("request")
	out := &v1.Event{Envelope: &v1.EventEnvelope{Provenance: v1.Provenance_PROVENANCE_PLATFORM_SYSTEM}, Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
		EffectId: "new", AdapterId: "output", CapabilityVersion: "v1",
		Kind:       v1.EffectKind_EFFECT_KIND_OUTPUT,
		Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{ExecId: "live", ProposalId: "p", ParamsJson: []byte(`{"text":"private-reply"}`)}},
	}}}
	evidence := &v1.Event{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{EffectId: "new", FactId: "receipt", OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED}}}
	return build(created(), in, attempt("live", 1), p, out, evidence)
}

func TestHistoryProjectionBoundaries(t *testing.T) {
	events := historySequence()
	for i := 4; i <= len(events); i++ {
		st, err := Reduce(events[:i])
		if err != nil {
			t.Fatal(err)
		}
		snap := st.Snapshot()
		if _, retained := snap.EffectDisclosures["new"]; retained != (i < len(events)) {
			t.Errorf("seq %d retained disclosure: %v", i, retained)
		}
		if slices.ContainsFunc(snap.GetHistory(), func(e *v1.Event) bool { return e.GetEffectDispatched().GetOutput() != nil }) {
			t.Errorf("seq %d stored reply body twice", i)
		}
		restored, err := FromSnapshot(proto.CloneOf(snap))
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range events[i:] {
			if err := restored.Apply(e); err != nil {
				t.Fatal(err)
			}
		}
		if !slices.Equal(restored.InputSourcesThrough(uint64(len(events))), []string{"stable"}) || restored.SessionTaintContext().Provenance != v1.Provenance_PROVENANCE_PLATFORM_SYSTEM {
			t.Fatal("dropped an authority dependency or provenance")
		}
	}
}

func TestOutputProjectionKeepsPolicy(t *testing.T) {
	for _, env := range []*v1.EventEnvelope{nil, {Provenance: v1.Provenance_PROVENANCE_PLATFORM_SYSTEM}, {Provenance: v1.Provenance_PROVENANCE_USER_DIRECT}, {Provenance: v1.Provenance_PROVENANCE_OTHER_PARTY}, {DataLabels: []string{"unknown"}}, {Mandatory: []*v1.MandatoryConstraint{{Kind: "future"}}}, {ArtifactRefs: []string{"invalid"}}} {
		events := historySequence()
		events[4].Envelope = env
		st, err := Reduce(events)
		if err != nil {
			t.Fatal(err)
		}
		reference := &State{Created: st.Created, ContextFacts: []*v1.Event{events[1], events[4]}}
		copy, err := FromSnapshot(proto.CloneOf(st.Snapshot()))
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(reference.SessionTaintContext(), copy.SessionTaintContext()) || reference.HasDisclosureConstraints() != copy.HasDisclosureConstraints() {
			t.Fatal("output projection changed authorization")
		}
	}
}

type proposalLog struct {
	eventlog.Log
	event *v1.Event
	err   error
	reads int
}

func (l *proposalLog) Read(_ context.Context, sid string, after uint64, limit int) ([]*v1.Event, error) {
	l.reads++
	if sid != "ses_v1_000_000_s" || after != 3 || limit != 1 {
		return nil, errors.New("unexpected disclosure read")
	}
	if l.event == nil {
		return nil, l.err
	}
	return []*v1.Event{l.event}, nil
}

func TestSettledDisclosureReference(t *testing.T) {
	events := historySequence()
	st, err := Reduce(events)
	if err != nil {
		t.Fatal(err)
	}
	state, err := FromSnapshot(st.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	verify := func(st *State) {
		t.Helper()
		log := &proposalLog{event: events[3]}
		data, err := EffectDisclosure(t.Context(), st, log, "new")
		if err != nil || string(data) != "{}" || log.reads != 1 {
			t.Fatalf("disclosure lookup reads=%d err=%v", log.reads, err)
		}
	}
	verify(state)
	for name, corrupt := range map[string]func(*v1.Event){
		"session":       func(e *v1.Event) { e.SessionId = "other" },
		"sequence":      func(e *v1.Event) { e.Seq++ },
		"payload":       func(e *v1.Event) { e.Payload = nil },
		"execution":     func(e *v1.Event) { e.GetProposalAccepted().ExecId = "other" },
		"effect":        func(e *v1.Event) { e.GetProposalAccepted().EffectIds[0] = "other" },
		"missing":       func(e *v1.Event) { e.Envelope = nil },
		"wrong version": func(e *v1.Event) { e.Envelope.Mandatory[0].Version++ },
		"duplicate":     func(e *v1.Event) { e.Envelope.Mandatory = append(e.Envelope.Mandatory, e.Envelope.Mandatory[0]) },
		"invalid":       func(e *v1.Event) { e.Envelope.Mandatory[0].Value = []byte("bad") },
	} {
		t.Run(name, func(t *testing.T) {
			log := &proposalLog{event: proto.CloneOf(events[3])}
			corrupt(log.event)
			if data, err := EffectDisclosure(t.Context(), state, log, "new"); err == nil || data != nil {
				t.Fatal("misbound evidence accepted")
			}
		})
	}
	for _, log := range []*proposalLog{{}, {err: context.Canceled}} {
		data, err := EffectDisclosure(t.Context(), state, log, "new")
		if err == nil || data != nil || (log.err != nil && !errors.Is(err, log.err)) {
			t.Fatalf("missing evidence err=%v", err)
		}
	}
	// 成功后的矛盾回执只能转为待复核，不得丢失原提案的证据。
	e := proto.CloneOf(events[5])
	e.Seq++
	e.GetEffectEvidenceRecorded().OutcomeKnowledge = v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW
	if err := state.Apply(e); err != nil {
		t.Fatal(err)
	}
	reloaded, err := FromSnapshot(state.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	verify(reloaded)
}

func TestUnresolvedDisclosureStaysLocal(t *testing.T) {
	events := historySequence()
	events[5].GetEffectEvidenceRecorded().OutcomeKnowledge = v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN
	for _, n := range []int{4, 5, 6} {
		st, err := Reduce(events[:n])
		if err != nil {
			t.Fatal(err)
		}
		snap := st.Snapshot()
		restored, err := FromSnapshot(snap)
		if err != nil {
			t.Fatal(err)
		}
		data, err := EffectDisclosure(t.Context(), restored, nil, "new")
		if err != nil || string(data) != "{}" {
			t.Fatalf("unresolved seq=%d: %v", n, err)
		}
		delete(snap.EffectDisclosures, "new")
		if _, err := FromSnapshot(snap); err == nil {
			t.Fatal("missing live evidence accepted")
		}
	}
}
