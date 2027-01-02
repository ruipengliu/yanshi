package janitor_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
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
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/spi/blob"
	"github.com/ruipengliu/yanshi/spi/storage"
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

type cappedSafeArchiveStore struct {
	storage.ArchiveStore
	capSafe map[string]uint64
}

func (c cappedSafeArchiveStore) GetManifest(ctx context.Context, sid string) (storage.ArchiveManifest, bool, error) {
	m, ok, err := c.ArchiveStore.GetManifest(ctx, sid)
	if err != nil {
		return m, ok, err
	}
	if capSeq, exists := c.capSafe[sid]; exists && m.SafeThroughSeq > capSeq {
		m.SafeThroughSeq = capSeq
	}
	return m, ok, nil
}

func TestJanitorArchiveOutboxSafetyFailClosedAndWatermarkClamp(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Date(2026, 5, 2, 12, 0, 0, 0, time.UTC))
	stores := wiring.Memory(clk)
	blobs := artifact.NewMemBlobs()
	k := wiring.New(stores, wiring.Options{Clock: clk, IDs: ids.Sequential, Blobs: blobs})

	seed := func(sid string, count int, closed bool) uint64 {
		t.Helper()
		st := &session.State{SessionID: sid}
		evs := []*v1.Event{{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
			BusinessLine: "bl", EndUser: "u1", Target: &v1.TargetRef{TargetId: "t1", Version: "1"},
		}}}}
		for i := 1; i < count; i++ {
			evs = append(evs, &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
				ExecId: fmt.Sprintf("exec-%d", i),
				Input:  []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "msg"}}}},
			}}})
		}
		if err := k.Store.Commit(ctx, st, evs...); err != nil {
			t.Fatal(err)
		}
		var tail []*v1.Event
		for _, ex := range st.Executions.All {
			if ex != nil && ex.Active {
				tail = append(tail, &v1.Event{Payload: &v1.Event_ExecutionInterrupted{ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: ex.ExecID, By: "user"}}})
			}
		}
		if closed {
			tail = append(tail, &v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: "user"}}})
		}
		if len(tail) > 0 {
			if err := k.Store.Commit(ctx, st, tail...); err != nil {
				t.Fatal(err)
			}
		}
		idx := &lifecycle.Session{ID: sid, BusinessLine: "bl", EndUser: "u1", TargetID: "t1", CreatedAt: clk.Now(), LastInputAt: clk.Now()}
		if closed {
			idx.ClosedAt = clk.Now()
		}
		if _, err := stores.Index.Put(ctx, idx); err != nil {
			t.Fatal(err)
		}
		return st.Seq
	}

	const closedSID = "ses_v1_000_000_closed_failclosed"
	const idleSID = "ses_v1_000_000_idle_failclosed"
	closedHead := seed(closedSID, 10, true)
	idleHead := seed(idleSID, 240, false)

	ret := map[string]lifecycle.Retention{
		"bl": {ArchiveAfterClose: 10 * time.Minute, ArchiveAfterIdle: 5 * time.Minute, ArchiveHotTail: 20},
	}

	// 1. OutboxSafety 返回 error 时必须 Fail-Closed：0 归档、0 热事件裁剪。
	j := k.Janitor("j-failclosed", ret)
	j.OutboxSafety = func(context.Context) (time.Duration, error) { return 0, errors.New("outbox db down") }
	clk.Advance(30 * time.Minute)
	if err := j.Sweep(ctx); err != nil {
		t.Fatalf("Sweep with failing OutboxSafety: %v", err)
	}
	for _, sid := range []string{closedSID, idleSID} {
		if m, ok, err := stores.Archives.GetManifest(ctx, sid); err != nil || ok {
			t.Fatalf("session %s archived despite OutboxSafety error: %+v ok=%v err=%v", sid, m, ok, err)
		}
	}
	if hot, err := stores.Log.Read(ctx, closedSID, 0, int(closedHead)+5); err != nil || uint64(len(hot)) != closedHead {
		t.Fatalf("closed hot log pruned despite OutboxSafety error: len=%d want %d", len(hot), closedHead)
	}
	if hot, err := stores.Log.Read(ctx, idleSID, 0, int(idleHead)+5); err != nil || uint64(len(hot)) != idleHead {
		t.Fatalf("idle hot log pruned despite OutboxSafety error: len=%d want %d", len(hot), idleHead)
	}

	// 2. OutboxSafety 恢复但存储层报告较低的 SafeThroughSeq：Janitor 必须钳制水位，绝不裁剪未越过水位的事件。
	capped := cappedSafeArchiveStore{
		ArchiveStore: stores.Archives,
		capSafe:      map[string]uint64{closedSID: 5, idleSID: 250},
	}
	k.Store.Archives = capped
	j.OutboxSafety = func(context.Context) (time.Duration, error) { return 0, nil }
	if err := j.Sweep(ctx); err != nil {
		t.Fatalf("Sweep with capped SafeThroughSeq: %v", err)
	}
	cm, ok, err := stores.Archives.GetManifest(ctx, closedSID)
	if err != nil || !ok || cm.ArchivedThroughSeq != 5 {
		t.Fatalf("closed manifest = (%+v, %v, %v), want clamped seq 5", cm, ok, err)
	}
	// 热库必须已裁剪 seq < 5 并保留 seq=5..closedHead（未越过水位的事件 6..closedHead 完好无损）。
	if _, err := stores.Log.Read(ctx, closedSID, 0, int(closedHead)+5); !errors.Is(err, storage.ErrInvalidPage) {
		t.Fatalf("closed hot log after=0 after clamped archive = %v, want ErrInvalidPage", err)
	}
	if hot, err := stores.Log.Read(ctx, closedSID, 4, int(closedHead)+5); err != nil || len(hot) == 0 || hot[0].GetSeq() != 5 {
		t.Fatalf("closed hot log after clamped archive: first=%v err=%v, want 5", hot, err)
	}
	im, ok, err := stores.Archives.GetManifest(ctx, idleSID)
	if err != nil || !ok || im.ArchivedThroughSeq != 250 {
		t.Fatalf("idle manifest = (%+v, %v, %v), want clamped seq 250", im, ok, err)
	}
	if _, err := stores.Log.Read(ctx, idleSID, 0, 5); !errors.Is(err, storage.ErrInvalidPage) {
		t.Fatalf("idle hot log after=0 after clamped archive = %v, want ErrInvalidPage", err)
	}
	if hot, err := stores.Log.Read(ctx, idleSID, 249, 5); err != nil || len(hot) == 0 || hot[0].GetSeq() != 250 {
		t.Fatalf("idle hot log after clamped archive: first=%v err=%v, want 250", hot, err)
	}
}

type failNthPutBlobStore struct {
	blob.Store
	puts    int
	failNth int
	failErr error
}

func (b *failNthPutBlobStore) Put(ctx context.Context, key string, r io.Reader) error {
	b.puts++
	if b.puts == b.failNth {
		return b.failErr
	}
	return b.Store.Put(ctx, key, r)
}

func gatherArchiveMetricValue(t *testing.T, metricName string, labels map[string]string) float64 {
	t.Helper()
	fams, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, fam := range fams {
		if fam.GetName() != metricName {
			continue
		}
		for _, m := range fam.GetMetric() {
			match := true
			for k, want := range labels {
				found := false
				for _, lp := range m.GetLabel() {
					if lp.GetName() == k && lp.GetValue() == want {
						found = true
						break
					}
				}
				if !found {
					match = false
					break
				}
			}
			if match {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func TestJanitorPartialMultiSubsegmentArchiveRecordsCompactedMetrics(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Date(2026, 8, 20, 12, 0, 0, 0, time.UTC))
	stores := wiring.Memory(clk)
	blobs := &failNthPutBlobStore{
		Store:   artifact.NewMemBlobs(),
		failNth: 2,
		failErr: errors.New("subsegment 2 upload failed"),
	}
	k := wiring.New(stores, wiring.Options{
		Clock: clk,
		IDs:   ids.Sequential,
		Blobs: blobs,
	})
	k.Store.MaxArchiveSegmentBytes = 1500

	const sid = "ses_v1_000_000_partial_metric"
	st := &session.State{SessionID: sid}
	bigText := string(bytes.Repeat([]byte("M"), 600))
	evs := []*v1.Event{
		{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
			BusinessLine: "bl", EndUser: "u1", Target: &v1.TargetRef{TargetId: "t1", Version: "1"},
		}}},
	}
	for i := 1; i <= 6; i++ {
		evs = append(evs, &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
			ExecId: "exec-1", Steered: i > 1,
			Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: bigText}}}},
		}}})
	}
	evs = append(evs,
		&v1.Event{Payload: &v1.Event_ExecutionInterrupted{ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: "exec-1", By: "user"}}},
		&v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: "user"}}},
	)
	if err := k.Store.Commit(ctx, st, evs...); err != nil {
		t.Fatal(err)
	}
	if _, err := stores.Index.Put(ctx, &lifecycle.Session{
		ID: sid, BusinessLine: "bl", EndUser: "u1", TargetID: "t1",
		CreatedAt: clk.Now(), LastInputAt: clk.Now(), ClosedAt: clk.Now(),
	}); err != nil {
		t.Fatal(err)
	}

	ret := map[string]lifecycle.Retention{"bl": {ArchiveAfterClose: 10 * time.Minute}}
	j := k.Janitor("j-partial", ret)
	clk.Advance(30 * time.Minute)

	beforeEvents := gatherArchiveMetricValue(t, "yanshi_archive_compacted_events_total", nil)
	beforeBytes := gatherArchiveMetricValue(t, "yanshi_archive_compacted_bytes_total", nil)
	beforeErrRuns := gatherArchiveMetricValue(t, "yanshi_archive_compactions_total", map[string]string{"trigger": "closed", "result": "error"})

	if err := j.Sweep(ctx); err != nil {
		t.Fatalf("Sweep: %v", err)
	}

	manifest, ok, err := stores.Archives.GetManifest(ctx, sid)
	if err != nil || !ok || len(manifest.Segments) != 1 || manifest.ArchivedThroughSeq == 0 || manifest.ArchivedThroughSeq >= st.Seq {
		t.Fatalf("manifest after partial failure = (%+v, %v, %v), want 1 committed segment < %d", manifest, ok, err, st.Seq)
	}

	gotEvents := gatherArchiveMetricValue(t, "yanshi_archive_compacted_events_total", nil) - beforeEvents
	gotBytes := gatherArchiveMetricValue(t, "yanshi_archive_compacted_bytes_total", nil) - beforeBytes
	gotErrRuns := gatherArchiveMetricValue(t, "yanshi_archive_compactions_total", map[string]string{"trigger": "closed", "result": "error"}) - beforeErrRuns

	if gotErrRuns != 1 {
		t.Fatalf("error compaction runs delta = %v, want 1", gotErrRuns)
	}
	if gotEvents != float64(manifest.ArchivedThroughSeq) {
		t.Fatalf("compacted events delta = %v, want %d", gotEvents, manifest.ArchivedThroughSeq)
	}
	if gotBytes != float64(manifest.Segments[0].SizeBytes) {
		t.Fatalf("compacted bytes delta = %v, want %d", gotBytes, manifest.Segments[0].SizeBytes)
	}
}
