package replay_test

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/replay"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

type readSource struct {
	eventlog.Log
	reads, access int
	after         int
	skip          replay.SkipReason
}

func (s *readSource) Access(context.Context, replay.Cut) (replay.SkipReason, error) {
	s.access++
	if s.access >= s.after {
		return s.skip, nil
	}
	return "", nil
}

func (s *readSource) Read(ctx context.Context, sid string, after uint64, limit int) ([]*v2.Event, error) {
	s.reads++
	return s.Log.Read(ctx, sid, after, limit)
}

func replayFixture(t *testing.T) (*readSource, replay.Cut, *v2.SessionSnapshot) {
	t.Helper()
	gen := ids.Sequential("replay")
	sid, err := gen.Session("user")
	if err != nil {
		t.Fatal(err)
	}
	store := &session.Store{Log: memlog.New(), Clock: clock.NewFake(time.Unix(1700000000, 0)), IDs: gen}
	st := &session.State{SessionID: sid}
	err = store.Commit(t.Context(), st,
		&v2.Event{Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "biz", EndUser: "user", Target: &v2.TargetRef{TargetId: "t", Version: "v1"}}}},
		&v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "run", InputId: "input", Input: model.TextBlocks("private")}}},
		&v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: "run", BizVersion: "v1", ExecEpoch: 1, WorkerId: "test"}}},
		&v2.Event{Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{ExecId: "run", ExecEpoch: 1, ProposalId: "p", StateRev: 1, ConsumedSeq: 2, ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE}}},
	)
	if err != nil {
		t.Fatal(err)
	}
	online, err := store.Load(t.Context(), sid)
	if err != nil {
		t.Fatal(err)
	}
	cut := replay.Cut{SessionID: sid, ThroughSeq: online.Seq}
	if err := store.Commit(t.Context(), st, &v2.Event{Payload: &v2.Event_SessionClosed{SessionClosed: &v2.SessionClosed{}}}); err != nil {
		t.Fatal(err)
	}
	return &readSource{Log: store.Log}, cut, online.Snapshot()
}

func TestReplayMatchesOnlineAtFixedCut(t *testing.T) {
	source, cut, want := replayFixture(t)
	for range 3 {
		got, err := replay.Replay(t.Context(), source, cut)
		if err != nil || got.Skip != "" || got.State == nil || !proto.Equal(got.State.Snapshot(), want) {
			t.Fatalf("replay at %d does not match online state: %v, %v", cut.ThroughSeq, got.Skip, err)
		}
	}
}

func TestReplayAvailability(t *testing.T) {
	for _, reason := range []replay.SkipReason{replay.Deleted, replay.Revoked, replay.OriginalUnavailable} {
		t.Run(string(reason), func(t *testing.T) {
			source, cut, _ := replayFixture(t)
			source.skip = reason
			got, err := replay.Replay(t.Context(), source, cut)
			if err != nil || got.State != nil || got.Skip != reason || source.reads != 0 {
				t.Fatalf("access decision %v read %d pages: %v", got.Skip, source.reads, err)
			}
		})
	}
	source, cut, _ := replayFixture(t)
	source.after, source.skip = 3, replay.Revoked
	got, err := replay.Replay(t.Context(), source, cut)
	if got.Skip != replay.Revoked || got.State != nil || source.reads != 1 || err != nil {
		t.Fatalf("revocation during replay: %v", err)
	}

	source, cut, _ = replayFixture(t)
	cut.ThroughSeq += 2
	got, err = replay.Replay(t.Context(), source, cut)
	if err != nil || got.Skip != replay.OriginalUnavailable || got.State != nil {
		t.Fatalf("short replay = %v, %v", got.Skip, err)
	}
}

func TestObserveRevocationAtCompletion(t *testing.T) {
	source, cut, _ := replayFixture(t)
	source.after, source.skip = 3, replay.Deleted
	called := false
	skip, err := replay.Observe(t.Context(), source, cut, func(st *session.State, facts []*v2.Event) error {
		called = true
		if st.Seq != cut.ThroughSeq || uint64(len(facts)) != cut.ThroughSeq {
			t.Fatal("observer read beyond cutoff")
		}
		return nil
	})
	if err != nil || skip != replay.Deleted || !called || source.reads != 1 {
		t.Fatalf("observation after deletion: %v, %v", skip, err)
	}
}
