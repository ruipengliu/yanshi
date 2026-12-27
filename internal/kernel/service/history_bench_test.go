package service

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/session/snapshotcodec"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

// 每条历史都保留相同的一份未决输出。使用稳定且不连续的 ID，避免用高压缩率的
// 连号短文本代替真实负载。凭据绑定该次提案之前的全部普通输入。
func recoveryHistory(t testing.TB, n int) []*v2.Event {
	t.Helper()
	makeID := func(kind string, i int) string {
		digest := sha256.Sum256([]byte(fmt.Sprintf("%s/%d", kind, i)))
		return fmt.Sprintf("%s_%x", kind, digest[:16])
	}
	st := new(session.State)
	events := make([]*v2.Event, 0, n*6-2)
	add := func(e *v2.Event) {
		t.Helper()
		e.SessionId = "ses_v1_000_000_a7b5c9d303220337ad123456789abc00"
		e.Seq, e.Id = st.Seq+1, makeID("ev", len(events)+1)
		e.Time = timestamppb.New(time.Unix(1660000000, int64(e.Seq)*174928317))
		if err := st.Apply(e); err != nil {
			t.Fatal(err)
		}
		events = append(events, e)
	}
	add(&v2.Event{Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{
		BusinessLine: "bl", EndUser: "owner", Target: &v2.TargetRef{TargetId: "helper", Version: "1"},
	}}})
	inputs := make([]string, 0, n)
	for i := 1; i <= n; i++ {
		exec, id, proposal := makeID("exec", i), makeID("in", i), makeID("pr", i)
		fx := makeID("eff", i) + makeID("t", i)
		inputs = append(inputs, id)
		add(&v2.Event{
			Envelope: &v2.EventEnvelope{BusinessLine: "bl", EndUser: "owner", Provenance: v2.Provenance_PROVENANCE_USER_DIRECT},
			Payload:  &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: exec, InputId: id, Input: model.TextBlocks("synthetic " + id)}},
		})
		add(&v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{
			ExecId: exec, ExecEpoch: 1, BizVersion: "1", StartSeq: st.Seq, WorkerId: "w",
		}}})
		record := disclosureRecord{Version: disclosureVersion, InputPrefix: true, Binding: disclosureBinding{
			Kind: v2.EffectKind_EFFECT_KIND_OUTPUT, SessionSeq: st.Seq,
			Taint: policy.TaintContext{Provenance: v2.Provenance_PROVENANCE_USER_DIRECT},
		}}
		var err error
		record.SHA256, err = record.digest(st, fx, inputs)
		if err != nil {
			t.Fatal(err)
		}
		binding, err := json.Marshal(record)
		if err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(map[string][]byte{fx: binding})
		if err != nil {
			t.Fatal(err)
		}
		add(&v2.Event{
			Envelope: &v2.EventEnvelope{Mandatory: []*v2.MandatoryConstraint{{Kind: session.EffectDisclosuresConstraint, Version: 1, Value: data}}},
			Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
				ExecId: exec, ExecEpoch: 1, ProposalId: proposal, StateRev: 1, ConsumedSeq: st.Seq,
				ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE, EffectIds: []string{fx},
			}},
		})
		if i == n {
			break
		}
		add(&v2.Event{Payload: &v2.Event_EffectDispatched{EffectDispatched: &v2.EffectDispatched{EffectId: fx, AdapterId: "local", CapabilityVersion: "1"}}})
		add(&v2.Event{
			Envelope: &v2.EventEnvelope{BusinessLine: "bl", EndUser: "owner", Provenance: v2.Provenance_PROVENANCE_PLATFORM_SYSTEM, ExecId: exec},
			Payload: &v2.Event_OutputDelivered{OutputDelivered: &v2.OutputDelivered{
				ExecId: exec, ProposalId: proposal, EffectId: fx, ParamsJson: []byte(fmt.Sprintf(`{"text":"synthetic %s"}`, id)), SpeechText: "synthetic " + id,
			}},
		})
		add(&v2.Event{Payload: &v2.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v2.EffectEvidenceRecorded{
			EffectId: fx, FactId: makeID("fact", i), OutcomeKnowledge: v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
		}}})
	}
	return events
}

func recoveryFrame(t testing.TB, events []*v2.Event) []byte {
	t.Helper()
	st, err := session.Reduce(events)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := snapshotcodec.Encode(st.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	return wire
}

func recoverHistory(t testing.TB, frame []byte, last *v2.Event, tail []*v2.Event) *session.State {
	pb, err := snapshotcodec.Decode(frame, last.SessionId, last.Seq)
	if err != nil {
		t.Fatal(err)
	}
	st, err := session.FromSnapshot(pb)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range tail {
		if err := st.Apply(e); err != nil {
			t.Fatal(err)
		}
	}
	return st
}

func TestHistoryRecoveryAgreement(t *testing.T) {
	ctx := t.Context()
	events := recoveryHistory(t, 118)
	s := Service{Store: &session.Store{Log: factHistory{events: events}}}
	full, err := session.Reduce(events)
	if err != nil {
		t.Fatal(err)
	}
	var want []*v2.Event
	for _, e := range events {
		if e.GetInputAccepted() != nil || e.GetOutputDelivered() != nil {
			want = append(want, e)
		}
	}
	// 空增量、一次接管、接近快照周期的增量分别验证。旧效果也须完整重建当时的来源。
	for _, suffix := range []int{0, 6, 199} {
		cut := len(events) - suffix
		st := recoverHistory(t, recoveryFrame(t, events[:cut]), events[cut-1], events[cut:])
		if !proto.Equal(full.Snapshot(), st.Snapshot()) || !reflect.DeepEqual(full.SessionTaintContext(), st.SessionTaintContext()) {
			t.Fatalf("projection or disclosure diverged with %d tail events", suffix)
		}
		history, err := s.Conversation(ctx, st, "")
		if err != nil || !slices.EqualFunc(want, history, func(a, b *v2.Event) bool { return proto.Equal(a, b) }) {
			t.Fatalf("history diverged with %d tail events: %v", suffix, err)
		}
		for id := range st.EffectStates.All {
			a, err := effectDisclosure(ctx, s.Store, full, id)
			if err != nil {
				t.Fatal(err)
			}
			b, err := effectDisclosure(ctx, s.Store, st, id)
			if err != nil || !reflect.DeepEqual(a, b) {
				t.Fatalf("effect binding diverged with %d tail events: %v", suffix, err)
			}
		}
	}
}

func BenchmarkHistoryRecovery(b *testing.B) {
	for _, n := range []int{118, 670, 10000} {
		events := recoveryHistory(b, n)
		for _, suffix := range []int{0, 6} {
			cut := len(events) - suffix
			last, frame, tail := events[cut-1], recoveryFrame(b, events[:cut]), events[cut:]
			b.Run(fmt.Sprintf("%d/tail%d", n, suffix), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					recoverHistory(b, frame, last, tail)
				}
				b.ReportMetric(float64(len(frame)), "frame-B")
			})
		}
	}
}

func TestHistoryRecoveryMemory(t *testing.T) {
	if os.Getenv("YANSHI_BENCH_GATE") != "1" {
		t.Skip("run via make bench-gate")
	}
	// 同一组 670 次执行在 v61 的基准约为 302 KB 与 3.39 MB，分别保留至少 30% 的下降。
	events := recoveryHistory(t, 670)
	last := events[len(events)-1]
	frame := recoveryFrame(t, events)
	if len(frame) > 206<<10 {
		t.Fatalf("frame %d bytes exceeds 206 KiB", len(frame))
	}
	result := testing.Benchmark(func(b *testing.B) {
		for b.Loop() {
			recoverHistory(b, frame, last, nil)
		}
	})
	const maxBytes = 2304 << 10
	if got := result.AllocedBytesPerOp(); got == 0 || got > maxBytes {
		t.Fatalf("history recovery allocated %d bytes/op, budget %d", got, maxBytes)
	}
	t.Logf("history recovery: %d frame bytes, %d bytes/op, %d allocs/op", len(frame), result.AllocedBytesPerOp(), result.AllocsPerOp())
}
