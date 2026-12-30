package livebus

import "testing"

func TestDeltaHelpers(t *testing.T) {
	d := Delta{
		SessionID:  "ses_1",
		ExecID:     "exec_1",
		ExecEpoch:  2,
		AfterSeq:   10,
		Generation: 3,
		ChunkSeq:   4,
		Text:       "hello",
		Reasoning:  "think",
	}
	if got := d.StreamKey(); got != "exec_1" {
		t.Fatalf("StreamKey fallback = %q, want exec_1", got)
	}
	d.StreamID = "stream_1"
	if got := d.StreamKey(); got != "stream_1" {
		t.Fatalf("StreamKey = %q, want stream_1", got)
	}
	if p := d.Proto(); p.GetSessionId() != "ses_1" || p.GetText() != "hello" || p.GetStreamId() != "stream_1" {
		t.Fatalf("unexpected proto: %+v", p)
	}
	if d.Cancellation() != nil {
		t.Fatal("expected nil Cancellation for regular delta")
	}
	cancelled := d.Cancel("policy_blocked")
	c := cancelled.Cancellation()
	if c == nil || c.GetStreamId() != "stream_1" || c.GetGeneration() != 3 || c.GetReason() != "policy_blocked" {
		t.Fatalf("unexpected cancellation: %+v", c)
	}
	if cancelled.Text != "" || cancelled.Reasoning != "" {
		t.Fatal("cancel frame must not retain text or reasoning payload")
	}
}
