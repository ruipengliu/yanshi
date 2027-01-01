package janitor_test

import (
	"fmt"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/janitor"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

func TestJanitorSweepArchivesClosedAndIdleSessions(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC))
	stores := wiring.Memory(clk)
	blobs := artifact.NewMemBlobs()
	k := wiring.New(stores, wiring.Options{
		Clock: clk,
		IDs:   ids.Sequential,
		Blobs: blobs,
	})

	makeEvents := func(sid string, count int) uint64 {
		t.Helper()
		st := &session.State{SessionID: sid}
		evs := make([]*v1.Event, 0, count)
		evs = append(evs, &v1.Event{
			Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
				BusinessLine: "bl", EndUser: "u1", Target: &v1.TargetRef{TargetId: "t1", Version: "1"},
			}},
		})
		for i := 1; i < count; i++ {
			evs = append(evs, &v1.Event{
				Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
					ExecId: fmt.Sprintf("exec-%d", i),
					Input:  []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "ping"}}}},
				}},
			})
		}
		if err := k.Store.Commit(ctx, st, evs...); err != nil {
			t.Fatal(err)
		}
		return st.Seq
	}

	// Closed session gets fully archived after ArchiveAfterClose.
	const closedSID = "ses_v1_000_000_closed_arch"
	makeEvents(closedSID, 10)
	stClosed, err := k.Store.Load(ctx, closedSID)
	if err != nil {
		t.Fatal(err)
	}
	var closeEvs []*v1.Event
	for _, ex := range stClosed.Executions.All {
		if ex != nil && ex.Active {
			closeEvs = append(closeEvs, &v1.Event{Payload: &v1.Event_ExecutionInterrupted{ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: ex.ExecID, By: "user"}}})
		}
	}
	closeEvs = append(closeEvs, &v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: "user"}}})
	if err := k.Store.Commit(ctx, stClosed, closeEvs...); err != nil {
		t.Fatal(err)
	}
	closedHead := stClosed.Seq
	if _, err := stores.Index.Put(ctx, &lifecycle.Session{
		ID: closedSID, BusinessLine: "bl", EndUser: "u1", TargetID: "t1",
		CreatedAt: clk.Now(), LastInputAt: clk.Now(), ClosedAt: clk.Now(),
	}); err != nil {
		t.Fatal(err)
	}

	// Idle active session (with no unconsumed active execution) gets archived keeping hot tail after ArchiveAfterIdle.
	const idleSID = "ses_v1_000_000_idle_arch"
	idleHead := makeEvents(idleSID, 260)
	stIdle, err := k.Store.Load(ctx, idleSID)
	if err != nil {
		t.Fatal(err)
	}
	var idleDone []*v1.Event
	for _, ex := range stIdle.Executions.All {
		if ex != nil && ex.Active {
			idleDone = append(idleDone, &v1.Event{Payload: &v1.Event_ExecutionInterrupted{ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: ex.ExecID, By: "user"}}})
		}
	}
	if len(idleDone) > 0 {
		if err := k.Store.Commit(ctx, stIdle, idleDone...); err != nil {
			t.Fatal(err)
		}
		idleHead = stIdle.Seq
	}
	if _, err := stores.Index.Put(ctx, &lifecycle.Session{
		ID: idleSID, BusinessLine: "bl", EndUser: "u1", TargetID: "t1",
		CreatedAt: clk.Now(), LastInputAt: clk.Now(),
	}); err != nil {
		t.Fatal(err)
	}

	ret := map[string]lifecycle.Retention{
		"bl": {
			ArchiveAfterClose: 10 * time.Minute,
			ArchiveAfterIdle:  5 * time.Minute,
			ArchiveHotTail:    20,
		},
	}
	j := k.Janitor("j-arch", ret)

	clk.Advance(30 * time.Minute)
	if err := j.Sweep(ctx); err != nil {
		t.Fatalf("first Sweep: %v", err)
	}

	cm, ok, err := stores.Archives.GetManifest(ctx, closedSID)
	if err != nil || !ok || cm.ArchivedThroughSeq != closedHead {
		t.Fatalf("closed manifest = %+v ok=%v err=%v, want seq %d", cm, ok, err, closedHead)
	}
	im, ok, err := stores.Archives.GetManifest(ctx, idleSID)
	wantIdle := idleHead - 20
	if err != nil || !ok || im.ArchivedThroughSeq != wantIdle {
		t.Fatalf("idle manifest = %+v ok=%v err=%v, want seq %d", im, ok, err, wantIdle)
	}

	// Verify transparent full history replay after archiving.
	evs, err := k.Store.ReadHistoryPage(ctx, closedSID, 0, int(closedHead)+5)
	if err != nil || uint64(len(evs)) != closedHead {
		t.Fatalf("closed history replay = %d err=%v, want %d", len(evs), err, closedHead)
	}

	// Second sweep fast-skips already-archived closed session cleanly.
	if err := j.Sweep(ctx); err != nil {
		t.Fatalf("second Sweep: %v", err)
	}
	var _ = janitor.Janitor{}
}
