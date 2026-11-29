package outbox_test

import (
	"context"
	"slices"
	"testing"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/artifact"
	"yanshi/internal/sandbox"

	"yanshi/internal/app"
	"yanshi/internal/clock"
	"yanshi/internal/outbox"
	"yanshi/internal/outbox/outboxtest"
	"yanshi/internal/pg/pgtest"
)

func stores(s app.Stores) outboxtest.Stores {
	return outboxtest.Stores{Log: s.Log, Waking: s.Waking, Queue: s.Queue, Deletions: s.Deletions, Outbox: s.Outbox}
}

func TestMemoryConformance(t *testing.T) {
	outboxtest.Run(t, func(t *testing.T) outboxtest.Stores { return stores(app.Memory(clock.Real{})) })
}

func TestPostgresConformance(t *testing.T) {
	outboxtest.Run(t, func(t *testing.T) outboxtest.Stores {
		pool, notifier := pgtest.Fresh(t)
		return stores(app.Postgres(pool, notifier, clock.Real{}))
	})
}

func TestSessionDataRegistersOutbox(t *testing.T) {
	s := app.Memory(clock.Real{})
	for _, holder := range app.SessionData(s, sandbox.Workspaces{}, &artifact.Service{}) {
		if holder.Name == "outbox" {
			if holder.KeepOnRetention {
				t.Fatal("ordinary envelopes must not survive retention or erasure")
			}
			if err := holder.DeleteSession(context.Background(), "s"); err != nil {
				t.Fatal(err)
			}
			return
		}
	}
	t.Fatal("outbox missing from SessionData")
}

func TestMemoryStreamConformance(t *testing.T) {
	outboxtest.RunStream(t, func(t *testing.T) outboxtest.Stores { return stores(app.Memory(clock.Real{})) })
}

func TestPostgresStreamConformance(t *testing.T) {
	outboxtest.RunStream(t, func(t *testing.T) outboxtest.Stores {
		pool, notifier := pgtest.Fresh(t)
		return stores(app.Postgres(pool, notifier, clock.Real{}))
	})
}

func TestDefaultCursorCompatibility(t *testing.T) {
	// 以原有七种默认类型签发的 v1 游标。
	const legacy = "eyJ2IjoxLCJidXNpbmVzc19saW5lIjoiYmwiLCJzaGFyZCI6MCwic3RyZWFtX2Vwb2NoIjoidGVzdC1lcG9jaCIsImZpbHRlcl92ZXJzaW9uIjoi" +
		"OWViYTJiNmQ3NDBiYmJlMDcxNTAwNWZlZDU0OGRkNDc1ZWI0Mzg0MzMyNzAwYjZiODc1MGE0NDJkNmUwYmZhMyIsInhpZDgiOjQyLCJpZCI6N30.gfjLUg0WwGfnsXKeBdR0zoNRRwAiaLV4XUYBME3EbGo"
	state := outbox.StreamState{Epoch: "test-epoch", Key: []byte("test-key")}
	req, err := (outbox.Request{BusinessLine: "bl", After: legacy}).Normalize()
	if err != nil {
		t.Fatal(err)
	}
	want := outbox.Position{XID: 42, ID: 7}
	got, err := state.Start(req)
	if err != nil || got != want {
		t.Fatalf("resume legacy cursor = %+v, %v", got, err)
	}
	if state.Encode(req, want) != legacy {
		t.Fatal("default cursor changed")
	}
}

func TestEffectEnvelopes(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			s := app.Memory(clock.Real{})
			if backend == "postgres" {
				pool, notifier := pgtest.Fresh(t)
				s = app.Postgres(pool, notifier, clock.Real{})
			}
			ctx := t.Context()
			const sid = "session"
			kinds := []outbox.Kind{outbox.EffectUnknown, outbox.EffectReconciled, outbox.EffectReconciledAfterClose}
			run := outbox.Envelope{EnvelopeID: outbox.ID(sid, 1, outbox.RunCompleted), Kind: outbox.RunCompleted, SessionID: sid,
				Seq: 1, BusinessLine: "bl", EndUser: "user"}
			if _, err := s.Log.Append(ctx, sid, 0, []outbox.Envelope{run}, &v1.Event{Payload: &v1.Event_RunCompleted{
				RunCompleted: &v1.RunCompleted{},
			}}); err != nil {
				t.Fatal(err)
			}
			for i, k := range kinds {
				seq := uint64(i + 2)
				env := outbox.Envelope{EnvelopeID: outbox.ID(sid, seq, k), Kind: k, SessionID: sid,
					Seq: seq, BusinessLine: "bl", EndUser: "user"}
				if _, err := s.Log.Append(ctx, sid, seq-1, []outbox.Envelope{env}, &v1.Event{Payload: &v1.Event_EffectEvidenceRecorded{
					EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{EffectId: "effect"},
				}}); err != nil {
					t.Fatal(err)
				}
			}
			for _, test := range []struct{ selection, want []outbox.Kind }{
				{nil, []outbox.Kind{outbox.RunCompleted}},
				{kinds, kinds},
				{[]outbox.Kind{outbox.EffectReconciledAfterClose}, []outbox.Kind{outbox.EffectReconciledAfterClose}},
			} {
				page := outboxtest.Published(t, s.Outbox, outbox.Request{BusinessLine: "bl", Kinds: test.selection}, len(test.want))
				var got []outbox.Kind
				for _, e := range page.Events {
					got = append(got, e.Kind)
				}
				if !slices.Equal(got, test.want) {
					t.Fatalf("stream kinds = %v, want %v", got, test.want)
				}
			}
		})
	}
}
