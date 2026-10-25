package agentdef

import (
	"testing"
	"time"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/session"
)

func TestTriggerValidationAndDeadline(t *testing.T) {
	for _, tc := range []struct {
		name  string
		quiet time.Duration
		input string
		valid bool
	}{
		{"zero", 0, "整理交谈", false},
		{"negative", -time.Minute, "整理交谈", false},
		{"shorter than exchange", time.Minute, "整理交谈", false},
		{"empty input", 5 * time.Minute, "  ", false},
		{"valid", 5 * time.Minute, "整理交谈", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := &Def{Name: "a", Version: "1", Model: "echo/m", Streams: []Stream{{Name: session.StreamTranscript, Trigger: &Trigger{Quiet: tc.quiet, Input: tc.input}}}}
			if _, err := NewRegistry(d); (err == nil) != tc.valid {
				t.Fatalf("valid=%v: %v", tc.valid, err)
			}
		})
	}
	d := &Def{Streams: []Stream{{Name: session.StreamTranscript, Trigger: &Trigger{Quiet: 5 * time.Minute, Input: "整理交谈"}}}}
	now := time.Date(2026, 10, 25, 1, 0, 0, 0, time.UTC)
	st := &session.State{Captures: session.CaptureLog{Streams: map[string]session.CaptureStream{
		session.StreamTranscript: {LastSeq: 2, LastAt: now},
	}}}
	if s, at := d.NextTrigger(st); s == nil || !at.Equal(now.Add(5*time.Minute)) {
		t.Fatalf("next=%v %s", s, at)
	}
	st.Captures.Read = map[string]*v1.CaptureRead{session.StreamTranscript: {ExchangeGapMs: int64((10 * time.Minute) / time.Millisecond)}}
	if _, at := d.NextTrigger(st); !at.Equal(now.Add(10 * time.Minute)) {
		t.Fatalf("ignored pinned gap: %s", at)
	}
	st.Captures.Streams[session.StreamTranscript] = session.CaptureStream{LastSeq: 2, LastAt: now, TriggeredSeq: 2}
	if s, _ := d.NextTrigger(st); s != nil {
		t.Fatal("already consumed position triggers again")
	}
}
