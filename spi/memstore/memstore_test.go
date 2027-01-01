package memstore_test

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
	"github.com/ruipengliu/yanshi/spi/storagetest"
)

func TestMemstoreConformance(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) storagetest.Harness {
		var mu sync.Mutex
		now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
		nowFn := func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		}
		advance := func(d time.Duration) {
			mu.Lock()
			now = now.Add(d)
			mu.Unlock()
		}
		eng := memstore.New(memstore.Options{Now: nowFn})
		return storagetest.Harness{Backend: eng, Now: nowFn, Advance: advance}
	})
}

func TestMemstoreDirConformance(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) storagetest.Harness {
		var mu sync.Mutex
		now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
		nowFn := func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		}
		advance := func(d time.Duration) {
			mu.Lock()
			now = now.Add(d)
			mu.Unlock()
		}
		dir := t.TempDir()
		eng, err := memstore.OpenDir(t.Context(), dir, true, memstore.Options{Now: nowFn, DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDir: %v", err)
		}
		t.Cleanup(func() { _ = eng.Close() })
		return storagetest.Harness{Backend: eng, Now: nowFn, Advance: advance}
	})
}

func TestMemstoreDirRestartLockAndFailClosed(t *testing.T) {
	ctx := t.Context()
	dir := filepath.Join(t.TempDir(), "state")

	// Uninitialized OpenDir(migrate=false) must fail closed.
	if _, err := memstore.OpenDir(ctx, dir, false, memstore.Options{}); err == nil {
		t.Fatal("expected uninitialized OpenDir to fail closed")
	}
	// DiagnoseDir must be strictly read-only and never create the directory.
	items := memstore.DiagnoseDir(ctx, dir)
	if len(items) == 0 || items[0].Status != storage.DiagnosticFail {
		t.Fatalf("DiagnoseDir on missing dir = %+v", items)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("DiagnoseDir must not create directory, stat err=%v", err)
	}

	applied, err := memstore.MigrateDir(ctx, dir, memstore.Options{})
	if err != nil || applied != 1 {
		t.Fatalf("MigrateDir = (%d, %v), want (1, nil)", applied, err)
	}
	applied, err = memstore.MigrateDir(ctx, dir, memstore.Options{})
	if err != nil || applied != 0 {
		t.Fatalf("idempotent MigrateDir = (%d, %v), want (0, nil)", applied, err)
	}

	eng, err := memstore.OpenDir(ctx, dir, false, memstore.Options{CompactThresholdFrames: 4})
	if err != nil {
		t.Fatalf("OpenDir: %v", err)
	}
	// Exclusive lock rejects a second process.
	if _, err := memstore.OpenDir(ctx, dir, false, memstore.Options{}); err == nil {
		t.Fatal("expected exclusive lock error on concurrent OpenDir")
	}

	core := eng.CoreStores()
	sid := "ses_v1_000_000_dur"
	scope := storage.Scope{SessionID: sid, BusinessLine: "acme", EndUser: "alice"}
	env := storage.OutboxEnvelope{
		EnvelopeID:   storage.OutboxID(sid, 1, storage.OutboxExecutionCompleted),
		BusinessLine: "acme",
		SessionID:    sid,
		Seq:          1,
		Kind:         storage.OutboxExecutionCompleted,
	}
	if _, err := core.Log.Append(ctx, scope, 0, []storage.OutboxEnvelope{env}, &v1.Event{
		Id:      "ev1",
		Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "acme", EndUser: "alice"}},
	}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if _, err := core.Index.Put(ctx, &storage.SessionRecord{ID: sid, BusinessLine: "acme", EndUser: "alice", TargetID: "helper"}); err != nil {
		t.Fatalf("Index.Put: %v", err)
	}
	// Trigger WAL compaction across >= 4 frames.
	for i := uint64(2); i <= 6; i++ {
		if _, err := core.Log.Append(ctx, scope, i-1, nil, &v1.Event{
			Id:      "ev",
			Payload: &v1.Event_OutputDelivered{OutputDelivered: &v1.OutputDelivered{EffectId: "ef"}},
		}); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}
	headCursor, err := core.Outbox.Head(ctx, storage.OutboxRequest{BusinessLine: "acme"})
	if err != nil {
		t.Fatalf("Outbox.Head: %v", err)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Restart preserves logs, sessions, and outbox epoch/cursor.
	eng2, err := memstore.OpenDir(ctx, dir, false, memstore.Options{})
	if err != nil {
		t.Fatalf("re-OpenDir: %v", err)
	}
	core2 := eng2.CoreStores()
	evs, err := core2.Log.Read(ctx, sid, 0, 0)
	if err != nil || len(evs) != 6 {
		t.Fatalf("Read after restart = (%d, %v), want 6", len(evs), err)
	}
	page, err := core2.Outbox.Read(ctx, storage.OutboxRequest{BusinessLine: "acme", After: headCursor})
	if err != nil || len(page.Events) != 0 {
		t.Fatalf("Outbox.Read with persisted cursor = (%+v, %v), want valid empty page", page, err)
	}
	if err := eng2.Close(); err != nil {
		t.Fatalf("Close 2: %v", err)
	}

	// DiagnoseDir passes cleanly on valid directory.
	for _, it := range memstore.DiagnoseDir(ctx, dir) {
		if it.Status == storage.DiagnosticFail {
			t.Fatalf("DiagnoseDir unexpected fail: %+v", it)
		}
	}

	// Truncated torn tail bytes at EOF recover safely to last valid LSN.
	walPath := filepath.Join(dir, "wal.log")
	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{0x00, 0x00, 0x00, 0x08, 0xde, 0xad}); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	eng3, err := memstore.OpenDir(ctx, dir, false, memstore.Options{})
	if err != nil {
		t.Fatalf("OpenDir should truncate torn tail safely: %v", err)
	}
	evs, err = eng3.CoreStores().Log.Read(ctx, sid, 0, 0)
	if err != nil || len(evs) != 6 {
		t.Fatalf("Read after torn tail = (%d, %v), want 6", len(evs), err)
	}
	_ = eng3.Close()

	// Explicit epoch rotation invalidates old cursor.
	if err := memstore.RotateOutboxEpochDir(ctx, dir, memstore.Options{}); err != nil {
		t.Fatalf("RotateOutboxEpochDir: %v", err)
	}
	eng4, err := memstore.OpenDir(ctx, dir, false, memstore.Options{})
	if err != nil {
		t.Fatalf("OpenDir 4: %v", err)
	}
	defer func() { _ = eng4.Close() }()
	if _, err := eng4.CoreStores().Outbox.Read(ctx, storage.OutboxRequest{BusinessLine: "acme", After: headCursor}); err == nil {
		t.Fatal("expected old cursor to fail after epoch rotation")
	}

	// Corrupt snapshot fails closed.
	snapPath := filepath.Join(dir, "snapshot.bin")
	snapRaw, err := os.ReadFile(snapPath)
	if err != nil {
		t.Fatal(err)
	}
	snapRaw[len(snapRaw)-1] ^= 0xff
	if err := os.WriteFile(snapPath, snapRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := memstore.OpenDir(ctx, dir, false, memstore.Options{}); err == nil {
		t.Fatal("expected corrupt snapshot to fail closed")
	}
}
