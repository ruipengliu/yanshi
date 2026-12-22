package session_test

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/session"
)

func streamEvidenceEvent(m *v1.StreamEvidenceRecorded) *v1.Event {
	return &v1.Event{Payload: &v1.Event_StreamEvidenceRecorded{StreamEvidenceRecorded: m}}
}

func streamToolRequestEvent() *v1.Event {
	return &v1.Event{Payload: &v1.Event_StreamToolRequested{StreamToolRequested: &v1.StreamToolRequested{
		StreamId: "stream", Generation: 1, ProviderToolCallId: "provider-call", ToolName: "tool", Params: []byte(`{}`),
		Provenance: v1.Provenance_PROVENANCE_MODEL_RELAY,
	}}}
}

func streamToolSettledEvent() *v1.Event {
	return &v1.Event{Payload: &v1.Event_StreamToolSettled{StreamToolSettled: &v1.StreamToolSettled{
		StreamId: "stream", Generation: 1, ProviderToolCallId: "provider-call",
		Disposition: v1.StreamToolDisposition_STREAM_TOOL_DISPOSITION_INVALID_PARAMS,
	}}}
}

func validStreamEvidence() *v1.StreamEvidenceRecorded {
	return &v1.StreamEvidenceRecorded{
		StreamId: "stream", TerminalId: "terminal", Generation: 1, EvidenceVersion: 1, SampleRateHz: 24000,
		PlaybackCapability: v1.PlaybackCapability_PLAYBACK_CAPABILITY_CONFIRMED,
		GeneratedThrough:   proto.Uint64(100), SentThrough: proto.Uint64(90), ReceivedThrough: proto.Uint64(70),
		PlayedThrough: proto.Uint64(40), PossiblyPlayedThrough: proto.Uint64(80),
		MissingChunks: []*v1.StreamSequenceRange{{FromSeq: 2, ThroughSeq: 3}}, EndReason: "response_done",
		HasReliableAlignment: true, ConfirmedSegments: []*v1.ConfirmedStreamSegment{{EndSample: 40, ContentRef: "private"}},
	}
}

func newStreamState(t *testing.T) *session.State {
	t.Helper()
	st := &session.State{SessionID: "s"}
	if err := applyNext(st, richLog()[0]); err != nil {
		t.Fatal(err)
	}
	return st
}

func TestStreamEvidenceApply(t *testing.T) {
	st := newStreamState(t)
	legacy := &v1.StreamEvidenceRecorded{StreamId: "legacy", TerminalId: "terminal", ConfirmedContentRef: "legacy-ref"}
	if err := applyNext(st, streamEvidenceEvent(legacy)); err != nil || len(st.History) != 0 {
		t.Fatalf("legacy evidence changed replay: %v", err)
	}
	confirmed := validStreamEvidence()
	if err := applyNext(st, streamEvidenceEvent(confirmed)); err != nil || len(st.History) != 1 {
		t.Fatalf("confirmed evidence not retained: %v", err)
	}
	recovery := &v1.StreamEvidenceRecorded{EvidenceVersion: 1, StreamId: "stream", TerminalId: "terminal", UpperUnknown: true, EndReason: "gateway_crash"}
	if err := applyNext(st, streamEvidenceEvent(recovery)); err != nil {
		t.Fatalf("unknown generation and upper bound rejected: %v", err)
	}
	knownLower := proto.CloneOf(confirmed)
	knownLower.EndReason, knownLower.UpperUnknown, knownLower.PossiblyPlayedThrough = "gateway_crash", true, nil
	if err := applyNext(st, streamEvidenceEvent(knownLower)); err != nil {
		t.Fatalf("persisted lower bound with unknown upper bound rejected: %v", err)
	}
	zero := &v1.StreamEvidenceRecorded{EvidenceVersion: 1, StreamId: "stream", TerminalId: "terminal", Generation: 1,
		PlaybackCapability: v1.PlaybackCapability_PLAYBACK_CAPABILITY_CONFIRMED, PlayedThrough: proto.Uint64(0)}
	if err := applyNext(st, streamEvidenceEvent(zero)); err != nil {
		t.Fatalf("explicit zero with other watermarks absent rejected: %v", err)
	}
	for _, tc := range []struct {
		name   string
		change func(*v1.StreamEvidenceRecorded)
		want   string
	}{
		{"unknown version", func(m *v1.StreamEvidenceRecorded) { m.EvidenceVersion = 2 }, "unknown evidence_version"},
		{"zero generation without unknown upper bound", func(m *v1.StreamEvidenceRecorded) { m.Generation = 0 }, "zero generation outside conservative recovery"},
		{"zero generation without end reason", func(m *v1.StreamEvidenceRecorded) {
			m.Generation, m.UpperUnknown, m.EndReason, m.PossiblyPlayedThrough = 0, true, "", nil
		}, "zero generation outside conservative recovery"},
		{"legacy content reference in v1", func(m *v1.StreamEvidenceRecorded) { m.ConfirmedContentRef = "legacy-ref" }, "v1 forbids confirmed_content_ref"},
		{"zero missing chunk", func(m *v1.StreamEvidenceRecorded) { m.MissingChunks[0].FromSeq = 0 }, "invalid missing chunk range"},
		{"reversed missing range", func(m *v1.StreamEvidenceRecorded) { m.MissingChunks[0].ThroughSeq = 1 }, "invalid missing chunk range"},
		{"played exceeds possibly played", func(m *v1.StreamEvidenceRecorded) { m.PossiblyPlayedThrough = proto.Uint64(39) }, "unordered sample watermarks"},
		{"possibly played exceeds sent", func(m *v1.StreamEvidenceRecorded) { m.SentThrough = proto.Uint64(79) }, "unordered sample watermarks"},
		{"sent exceeds generated", func(m *v1.StreamEvidenceRecorded) { m.GeneratedThrough = proto.Uint64(89) }, "unordered sample watermarks"},
		{"known zero sent after omitted bounds", func(m *v1.StreamEvidenceRecorded) {
			m.ReceivedThrough, m.PossiblyPlayedThrough, m.SentThrough = nil, nil, proto.Uint64(0)
		}, "unordered sample watermarks"},
		{"received exceeds sent", func(m *v1.StreamEvidenceRecorded) { m.ReceivedThrough = proto.Uint64(95) }, "unordered sample watermarks"},
		{"played exceeds received", func(m *v1.StreamEvidenceRecorded) { m.ReceivedThrough = proto.Uint64(1) }, "unordered sample watermarks"},
		{"played without negotiation", func(m *v1.StreamEvidenceRecorded) {
			m.PlaybackCapability = v1.PlaybackCapability_PLAYBACK_CAPABILITY_UNSPECIFIED
		}, "without confirmed playback capability"},
		{"played without ACK even at zero", func(m *v1.StreamEvidenceRecorded) {
			m.PlaybackCapability = v1.PlaybackCapability_PLAYBACK_CAPABILITY_NEGOTIATED_NO_ACK
			m.PlayedThrough = proto.Uint64(0)
		}, "without confirmed playback capability"},
		{"unknown capability", func(m *v1.StreamEvidenceRecorded) { m.PlaybackCapability = 99 }, "unknown playback capability"},
		{"unknown upper bound with value", func(m *v1.StreamEvidenceRecorded) { m.UpperUnknown = true }, "unknown upper bound"},
		{"unaligned segment", func(m *v1.StreamEvidenceRecorded) { m.HasReliableAlignment = false }, "without reliable alignment"},
		{"empty sample range", func(m *v1.StreamEvidenceRecorded) { m.ConfirmedSegments[0].EndSample = 0 }, "outside the confirmed playback prefix"},
		{"incomplete playback", func(m *v1.StreamEvidenceRecorded) { m.ConfirmedSegments[0].EndSample = 41 }, "outside the confirmed playback prefix"},
		{"absent playback", func(m *v1.StreamEvidenceRecorded) { m.PlayedThrough = nil }, "requires played_through"},
		{"absent playback without segments", func(m *v1.StreamEvidenceRecorded) {
			m.PlayedThrough, m.ConfirmedSegments, m.HasReliableAlignment = nil, nil, false
		}, "requires played_through"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := validStreamEvidence()
			tc.change(m)
			before := st.Seq
			if err := applyNext(st, streamEvidenceEvent(m)); err == nil || !strings.Contains(err.Error(), tc.want) || st.Seq != before {
				t.Fatalf("invalid evidence returned %v at seq %d", err, st.Seq)
			}
		})
	}
}

func TestStreamToolRequestApply(t *testing.T) {
	st := newStreamState(t)
	for _, tc := range []struct {
		name   string
		change func(*v1.StreamToolRequested)
	}{
		{"missing stream", func(m *v1.StreamToolRequested) { m.StreamId = "" }},
		{"missing generation", func(m *v1.StreamToolRequested) { m.Generation = 0 }},
		{"missing provider ID", func(m *v1.StreamToolRequested) { m.ProviderToolCallId = "" }},
		{"missing name", func(m *v1.StreamToolRequested) { m.ToolName = "" }},
		{"missing params", func(m *v1.StreamToolRequested) { m.Params = nil }},
		{"invalid provenance", func(m *v1.StreamToolRequested) { m.Provenance = v1.Provenance_PROVENANCE_USER_DIRECT }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := streamToolRequestEvent()
			tc.change(e.GetStreamToolRequested())
			if err := applyNext(st, e); err == nil || st.Seq != 1 || len(st.History) != 0 {
				t.Fatalf("invalid tool request returned %v at seq %d", err, st.Seq)
			}
		})
	}
	e := streamToolRequestEvent()
	if err := applyNext(st, e); err != nil || len(st.History) != 1 || st.History[0] != e {
		t.Fatalf("tool request not retained in history: %v", err)
	}
	for _, params := range []string{`{}`, `{"changed":true}`} {
		dupe := streamToolRequestEvent()
		dupe.GetStreamToolRequested().Params = []byte(params)
		if err := applyNext(st, dupe); err == nil || !strings.Contains(err.Error(), "duplicate StreamToolRequested key") || len(st.History) != 1 {
			t.Fatalf("duplicate returned %v, history length %d", err, len(st.History))
		}
	}
	other := streamToolRequestEvent()
	other.GetStreamToolRequested().Generation++
	if err := applyNext(st.Clone(), other); err != nil {
		t.Fatalf("same provider ID in a different generation rejected: %v", err)
	}
	if err := applyNext(st, other); err != nil {
		t.Fatalf("clone changed original deduplication index: %v", err)
	}
}

func TestStreamToolSettlementRequiresPendingRequest(t *testing.T) {
	st := newStreamState(t)
	start := &v1.Event{Id: "stream", Payload: &v1.Event_CallStarted{CallStarted: &v1.CallStarted{CallId: "call"}}}
	if err := applyNext(st, start); err != nil {
		t.Fatal(err)
	}
	if err := applyNext(st, streamToolSettledEvent()); err == nil {
		t.Fatal("接受了没有请求的回执")
	}
	fact := streamToolRequestEvent()
	fact.Id = "fact"
	if err := applyNext(st, fact); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		change func(*v1.StreamToolSettled)
	}{
		{"其他通话", func(m *v1.StreamToolSettled) { m.StreamId = "other" }},
		{"其他代次", func(m *v1.StreamToolSettled) { m.Generation++ }},
		{"其他调用", func(m *v1.StreamToolSettled) { m.ProviderToolCallId = "other" }},
		{"缺少处置", func(m *v1.StreamToolSettled) {
			m.Disposition = v1.StreamToolDisposition_STREAM_TOOL_DISPOSITION_UNSPECIFIED
		}},
		{"未知处置", func(m *v1.StreamToolSettled) { m.Disposition = 99 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := streamToolSettledEvent()
			tc.change(e.GetStreamToolSettled())
			if err := applyNext(st, e); err == nil || !st.HasCallToolRequests() {
				t.Fatalf("无效回执改变了投影：%v", err)
			}
		})
	}
	if err := applyNext(st, streamToolSettledEvent()); err != nil || st.HasCallToolRequests() {
		t.Fatalf("按键结清失败：%v", err)
	}
	if err := applyNext(st, streamToolSettledEvent()); err == nil {
		t.Fatal("同一工具请求被结清两次")
	}
}

func TestStreamFactsRejectedAfterClose(t *testing.T) {
	st := newStreamState(t)
	if err := applyNext(st, &v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: "user"}}}); err != nil {
		t.Fatal(err)
	}
	for _, e := range []*v1.Event{streamEvidenceEvent(validStreamEvidence()), streamToolRequestEvent(), streamToolSettledEvent()} {
		if err := applyNext(st, e); err == nil || !strings.Contains(err.Error(), "session is closed") {
			t.Errorf("closed session applied %T: %v", e.GetPayload(), err)
		}
	}
}

func TestStreamSnapshotRoundTrip(t *testing.T) {
	st := newStreamState(t)
	log := richLog()
	for _, e := range []*v1.Event{log[1], log[2], streamToolRequestEvent(), streamEvidenceEvent(validStreamEvidence())} {
		if err := applyNext(st, e); err != nil {
			t.Fatal(err)
		}
	}
	for _, compacted := range []bool{false, true} {
		if compacted {
			compact := &v1.Event{Payload: &v1.Event_ContextCompacted{ContextCompacted: &v1.ContextCompacted{
				RunId: "r1", Attempt: 1, ThroughSeq: st.Seq,
			}}}
			if err := applyNext(st, compact); err != nil || len(st.History) != 0 {
				t.Fatalf("failed to compact stream facts: %v", err)
			}
		}
		b, err := proto.Marshal(st.Snapshot())
		if err != nil {
			t.Fatal(err)
		}
		snap := &v1.SessionSnapshot{}
		if err := proto.Unmarshal(b, snap); err != nil {
			t.Fatal(err)
		}
		if snap.GetVersion() != session.ProjectionVersion || len(snap.GetStreamToolRequests()) != 1 {
			t.Fatalf("snapshot version %d, tool keys %v", snap.GetVersion(), snap.GetStreamToolRequests())
		}
		restored, err := session.FromSnapshot(snap)
		if err != nil || !session.Equal(st, restored) {
			t.Fatalf("snapshot round trip, compacted %v: %v", compacted, err)
		}
		if err := applyNext(restored, streamToolRequestEvent()); err == nil || !strings.Contains(err.Error(), "duplicate StreamToolRequested key") {
			t.Fatalf("restored snapshot lost the deduplication key: %v", err)
		}
	}
}

func TestStreamToolFactCarriesRelayTaintWithoutEnvelope(t *testing.T) {
	st := &session.State{SessionID: "session", Created: &v1.SessionCreated{BusinessLine: "bl", EndUser: "u"}}
	fact := streamToolRequestEvent()
	if err := applyNext(st, fact); err != nil {
		t.Fatal(err)
	}
	if got := st.SessionTaintContext().Provenance; got != v1.Provenance_PROVENANCE_MODEL_RELAY || !st.HasDisclosureConstraints() {
		t.Fatalf("工具事实进入历史后的污点 = %v，披露约束 = %t", got, st.HasDisclosureConstraints())
	}
}

func TestPendingCallToolSurvivesCompactionAndSnapshot(t *testing.T) {
	st := newStreamState(t)
	log := richLog()
	start := &v1.Event{Id: "stream", Payload: &v1.Event_CallStarted{CallStarted: &v1.CallStarted{CallId: "call"}}}
	fact := streamToolRequestEvent()
	fact.Id = "fact"
	for _, e := range []*v1.Event{start, log[1], log[2], fact} {
		if err := applyNext(st, e); err != nil {
			t.Fatal(err)
		}
	}
	compact := &v1.Event{Payload: &v1.Event_ContextCompacted{ContextCompacted: &v1.ContextCompacted{
		RunId: "r1", Attempt: 1, ThroughSeq: st.Seq,
	}}}
	if err := applyNext(st, compact); err != nil {
		t.Fatal(err)
	}
	restored, err := session.FromSnapshot(st.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	pending := restored.PendingCallToolRequests("stream")
	if len(restored.History) != 0 || len(pending) != 1 || !proto.Equal(pending[0], fact) ||
		restored.SessionTaintContext().Provenance != v1.Provenance_PROVENANCE_MODEL_RELAY {
		t.Fatal("压缩后的快照丢失精确待处理事实或来源")
	}
	receipt := streamToolSettledEvent()
	receipt.Envelope = &v1.EventEnvelope{CausalEventId: fact.GetId()}
	if err := applyNext(restored, receipt); err != nil || restored.HasCallToolRequests() {
		t.Fatalf("终态回执未清理待处理投影，错误 = %v", err)
	}
}
