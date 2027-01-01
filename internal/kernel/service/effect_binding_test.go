package service

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/core"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

func TestDisclosureInputBinding(t *testing.T) {
	st := &session.State{SessionID: "s", Seq: 10, Created: &v1.SessionCreated{BusinessLine: "bl", EndUser: "u"}}
	input := func(seq uint64, id string) *v1.Event {
		return &v1.Event{Seq: seq, SessionId: "s", Envelope: &v1.EventEnvelope{}, Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{InputId: id}}}
	}
	st.ContextFacts = []*v1.Event{input(2, "a"), input(3, "c"), input(5, "d"), input(9, "b")}
	refs := []policy.SourceRef{
		{Kind: "input", ID: "a"}, {Kind: "input", ID: "b"}, {Kind: "input", ID: "c"}, {Kind: "input", ID: "d"},
		{Kind: "input", ID: "b", Epoch: 3, VersionRef: "new"},
		{Kind: "input", ID: "outside"}, {BusinessLine: "other", Kind: "input", ID: "a"},
		{Kind: "file", ID: "a"},
	}
	b := disclosureBinding{Kind: v1.EffectKind_EFFECT_KIND_OUTPUT, SessionSeq: 10, Taint: policy.TaintContext{Sources: slices.Clone(refs)}}
	incomplete := b
	incomplete.Taint.Sources = refs[1:]
	if _, err := core.EncodeEffectDisclosure(st, "effect", incomplete); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("accepted binding without the first dependency: %v", err)
	}
	data, err := core.EncodeEffectDisclosure(st, "effect", b)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(b.Taint.Sources, refs) {
		t.Fatal("encoded binding mutated policy inputs")
	}
	var wire disclosureRecord
	if err := json.Unmarshal(data, &wire); err != nil || !wire.InputPrefix || !slices.Equal(wire.Binding.Taint.Sources, refs[4:]) {
		t.Fatalf("wrong compact binding (sources=%d): %v", len(wire.Binding.Taint.Sources), err)
	}
	if got, err := core.DecodeEffectDisclosure(st, "sibling", data); got != nil || !errors.Is(err, policy.ErrDenied) {
		t.Error("sibling reused disclosure")
	}
	st.ContextFacts = append(st.ContextFacts, input(11, "after"))
	st.Seq = 12
	restored, err := core.DecodeEffectDisclosure(st, "effect", data)
	if err != nil {
		t.Fatal(err)
	}
	canonical := func(t policy.TaintContext) []policy.SourceRef { return policy.Merge(t, policy.TaintContext{}).Sources }
	if !slices.Equal(canonical(restored.Taint), canonical(b.Taint)) {
		t.Fatal("source set changed on replay")
	}
	for _, tc := range []string{"owner", "session", "missing", "replacement", "wrong_seq", "short_head", "future", "empty_digest", "changed_approval", "missing_prefix", "version"} {
		t.Run(tc, func(t *testing.T) {
			snap := proto.CloneOf(st.Snapshot())
			bad := wire
			switch tc {
			case "owner":
				snap.Created.EndUser = "another"
			case "session":
				snap.SessionId = "another"
			case "missing":
				snap.History = snap.History[1:]
			case "replacement":
				snap.History[0].GetInputAccepted().InputId = "x"
			case "wrong_seq":
				bad.Binding.SessionSeq--
			case "short_head":
				snap.Seq = 8
			case "future":
				bad.Binding.SessionSeq = 999
			case "changed_approval":
				bad.Binding.RequiresApproval = !bad.Binding.RequiresApproval
			case "missing_prefix":
				bad.InputPrefix = false
			case "version":
				bad.Version++
			case "empty_digest":
				bad.SHA256 = ""
			}
			current, err := session.FromSnapshot(snap)
			if err != nil {
				t.Fatal(err)
			}
			data, err := json.Marshal(bad)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := core.DecodeEffectDisclosure(current, "effect", data); got != nil || !errors.Is(err, policy.ErrDenied) {
				t.Errorf("accepted invalid prefix: %v", err)
			}
		})
	}
}
