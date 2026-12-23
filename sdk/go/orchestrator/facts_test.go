package orchestrator_test

import (
	"math"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
)

func TestDecideFactWindow(t *testing.T) {
	span := func(from, through uint64) *v2.SupersededFactRange {
		return &v2.SupersededFactRange{FromSeq: from, ThroughSeq: through}
	}
	fact := func(seq uint64) *v2.Event { return &v2.Event{SessionId: "s", Seq: seq} }
	type spans = []*v2.SupersededFactRange
	type facts = []*v2.Event
	const last = math.MaxUint64
	for _, tc := range []struct {
		name           string
		after, through uint64
		visible        facts
		hidden         spans
		ok             bool
	}{
		{"empty", 3, 3, nil, nil, true},
		{"no-redo", 2, 4, facts{fact(3), fact(4)}, nil, true},
		{"interleaved", 2, 10, facts{fact(4), fact(8)}, spans{span(3, 3), span(5, 7), span(9, 10)}, true},
		{"all-superseded", 0, last, nil, spans{span(1, last)}, true},
		{"max", last - 2, last, facts{fact(last)}, spans{span(last-1, last-1)}, true},
		{"wrap", last, last, facts{fact(0)}, nil, false},
		{"wrap-span", last, last, nil, spans{span(0, 0)}, false},
		{"missing-prefix", 1, 3, facts{fact(3)}, nil, false},
		{"missing-middle", 1, 4, facts{fact(4)}, spans{span(2, 2)}, false},
		{"missing-tail", 2, 5, facts{fact(3)}, spans{span(4, 4)}, false},
		{"past-bound", 2, 4, nil, spans{span(3, 5)}, false},
		{"already-consumed", 2, 4, nil, spans{span(2, 4)}, false},
		{"reversed", 2, 4, nil, spans{span(3, 2)}, false},
		{"overlap", 2, 4, facts{fact(4)}, spans{span(3, 4)}, false},
		{"overlap-ranges", 2, 5, nil, spans{span(3, 4), span(4, 5)}, false},
		{"out-of-order", 2, 5, nil, spans{span(5, 5), span(3, 4)}, false},
		{"duplicate", 2, 4, facts{fact(4), fact(4)}, spans{span(3, 3)}, false},
		{"nil-range", 2, 3, facts{fact(3)}, spans{nil}, false},
		{"nil-fact", 2, 3, facts{nil}, nil, false},
		{"foreign", 2, 4, facts{{SessionId: "other", Seq: 4}}, spans{span(3, 3)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := &v2.DecideRequest{SessionId: "s", ExecId: "e", ExecEpoch: 1, BizVersion: "v1",
				ConsumedSeq: tc.after, FactsThrough: tc.through, NewFacts: tc.visible, SupersededFacts: tc.hidden}
			if err := orchestrator.ValidateDecide(req); (err == nil) != tc.ok {
				t.Fatalf("ValidateDecide = %v, want valid %v", err, tc.ok)
			}
		})
	}
}
