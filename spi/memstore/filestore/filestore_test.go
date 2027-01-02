package filestore

import (
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
	"github.com/ruipengliu/yanshi/spi/storagetest"
)

func appendTestEvents(ctx context.Context, tx storage.SessionTx, scope storage.Scope, expectedSeq uint64, outbox []storage.OutboxEnvelope, events ...*v1.Event) (uint64, error) {
	res, err := tx.Transact(ctx, scope, func(_ context.Context, _ storage.SessionView) (storage.SessionCommit, error) {
		return storage.SessionCommit{
			ExpectedSeq: expectedSeq,
			Events:      events,
			Outbox:      outbox,
		}, nil
	})
	return res.HeadSeq, err
}

func TestFileStoreDirConformance(t *testing.T) {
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
		eng, err := OpenDir(t.Context(), dir, true, Options{
			Options:     memstore.Options{Now: nowFn},
			DisableSync: true,
		})
		if err != nil {
			t.Fatalf("OpenDir: %v", err)
		}
		t.Cleanup(func() { _ = eng.Close(context.Background()) })
		return storagetest.Harness{Backend: eng, Now: nowFn, Advance: advance}
	})
}

func TestFileStoreRestartLockAndFailClosed(t *testing.T) {
	ctx := t.Context()
	dir := filepath.Join(t.TempDir(), "state")

	// Uninitialized OpenDir(migrate=false) must fail closed.
	if _, err := OpenDir(ctx, dir, false, Options{}); err == nil {
		t.Fatal("expected uninitialized OpenDir to fail closed")
	}
	// DiagnoseDir must be strictly read-only and never create the directory.
	items := DiagnoseDir(ctx, dir)
	if len(items) == 0 || items[0].Status != storage.DiagnosticFail {
		t.Fatalf("DiagnoseDir on missing dir = %+v", items)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("DiagnoseDir must not create directory, stat err=%v", err)
	}

	applied, err := MigrateDir(ctx, dir, Options{})
	if err != nil || applied != 1 {
		t.Fatalf("MigrateDir = (%d, %v), want (1, nil)", applied, err)
	}
	applied, err = MigrateDir(ctx, dir, Options{})
	if err != nil || applied != 0 {
		t.Fatalf("idempotent MigrateDir = (%d, %v), want (0, nil)", applied, err)
	}

	eng, err := OpenDir(ctx, dir, false, Options{CompactThresholdFrames: 4})
	if err != nil {
		t.Fatalf("OpenDir: %v", err)
	}
	// Exclusive lock rejects a second process.
	if _, err := OpenDir(ctx, dir, false, Options{}); err == nil {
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
	if _, err := appendTestEvents(ctx, core.SessionTx, scope, 0, []storage.OutboxEnvelope{env}, &v1.Event{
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
		if _, err := appendTestEvents(ctx, core.SessionTx, scope, i-1, nil, testOutputEvent("ev")); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}
	headCursor, err := core.Outbox.Head(ctx, storage.OutboxRequest{BusinessLine: "acme"})
	if err != nil {
		t.Fatalf("Outbox.Head: %v", err)
	}
	if err := eng.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Restart preserves logs, sessions, and outbox epoch/cursor.
	eng2, err := OpenDir(ctx, dir, false, Options{})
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
	if err := eng2.Close(ctx); err != nil {
		t.Fatalf("Close 2: %v", err)
	}

	// DiagnoseDir passes cleanly on valid directory.
	for _, it := range DiagnoseDir(ctx, dir) {
		if it.Status == storage.DiagnosticFail {
			t.Fatalf("DiagnoseDir unexpected fail: %+v", it)
		}
	}

	// Explicit epoch rotation invalidates old cursor.
	if err := RotateOutboxEpochDir(ctx, dir, Options{}); err != nil {
		t.Fatalf("RotateOutboxEpochDir: %v", err)
	}
	eng4, err := OpenDir(ctx, dir, false, Options{})
	if err != nil {
		t.Fatalf("OpenDir 4: %v", err)
	}
	defer func() { _ = eng4.Close(ctx) }()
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
	if _, err := OpenDir(ctx, dir, false, Options{}); err == nil {
		t.Fatal("expected corrupt snapshot to fail closed")
	}
}

func TestFileStoreTornTailVsBitRot(t *testing.T) {
	ctx := t.Context()
	dir := filepath.Join(t.TempDir(), "state")
	if _, err := MigrateDir(ctx, dir, Options{DisableSync: true}); err != nil {
		t.Fatalf("MigrateDir: %v", err)
	}
	eng, err := OpenDir(ctx, dir, false, Options{DisableSync: true, CompactThresholdFrames: 100})
	if err != nil {
		t.Fatalf("OpenDir: %v", err)
	}
	sid := "ses_v1_000_000_crc"
	scope := storage.Scope{SessionID: sid, BusinessLine: "acme", EndUser: "alice"}
	if _, err := appendTestEvents(ctx, eng.CoreStores().SessionTx, scope, 0, nil, testCreatedEvent("acme", "alice")); err != nil {
		t.Fatalf("Append 1: %v", err)
	}
	if _, err := appendTestEvents(ctx, eng.CoreStores().SessionTx, scope, 1, nil, testOutputEvent("e2")); err != nil {
		t.Fatalf("Append 2: %v", err)
	}
	if _, err := appendTestEvents(ctx, eng.CoreStores().SessionTx, scope, 2, nil, testOutputEvent("e3")); err != nil {
		t.Fatalf("Append 3: %v", err)
	}
	if err := eng.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}

	walPath := filepath.Join(dir, walFileName)
	origWAL, err := os.ReadFile(walPath)
	if err != nil || len(origWAL) == 0 {
		t.Fatalf("read origWAL = (%d, %v)", len(origWAL), err)
	}

	// 1. 物理截断尾帧（长度不足帧头 + CRC = 17 字节）-> DiagnoseDir 告警且 OpenDir 安全截断恢复至上一 LSN。
	shortTail := append(append([]byte(nil), origWAL...), 0x00, 0x00, 0x00, 0x08, 0xde, 0xad)
	if err := os.WriteFile(walPath, shortTail, 0o600); err != nil {
		t.Fatal(err)
	}
	if st := findDiagStatus(DiagnoseDir(ctx, dir), "storage.file.wal"); st != storage.DiagnosticWarn {
		t.Fatalf("DiagnoseDir short torn tail status = %q, want warn", st)
	}
	reopened, err := OpenDir(ctx, dir, false, Options{DisableSync: true, CompactThresholdFrames: 100})
	if err != nil {
		t.Fatalf("OpenDir short torn tail: %v", err)
	}
	if evs, err := reopened.CoreStores().Log.Read(ctx, sid, 0, 0); err != nil || len(evs) != 3 {
		t.Fatalf("Read after short torn tail = (%d, %v), want 3", len(evs), err)
	}
	if err := reopened.Close(ctx); err != nil {
		t.Fatal(err)
	}

	// 2. 物理截断尾帧（帧头完整但剩余字节不足声明帧长）-> 安全截断恢复至上一 LSN。
	partialFrame := make([]byte, 13+20)
	binary.BigEndian.PutUint32(partialFrame[0:4], 200) // 声明 200 字节负载，仅落盘 20 字节
	binary.BigEndian.PutUint64(partialFrame[4:12], 4)
	partialFrame[12] = 1
	if err := os.WriteFile(walPath, append(append([]byte(nil), origWAL...), partialFrame...), 0o600); err != nil {
		t.Fatal(err)
	}
	if st := findDiagStatus(DiagnoseDir(ctx, dir), "storage.file.wal"); st != storage.DiagnosticWarn {
		t.Fatalf("DiagnoseDir partial payload torn tail status = %q, want warn", st)
	}
	reopened, err = OpenDir(ctx, dir, false, Options{DisableSync: true, CompactThresholdFrames: 100})
	if err != nil {
		t.Fatalf("OpenDir partial payload torn tail: %v", err)
	}
	if evs, err := reopened.CoreStores().Log.Read(ctx, sid, 0, 0); err != nil || len(evs) != 3 {
		t.Fatalf("Read after partial payload torn tail = (%d, %v), want 3", len(evs), err)
	}
	if err := reopened.Close(ctx); err != nil {
		t.Fatal(err)
	}

	// 3. 完整长度尾帧发生 1-bit 翻转（负载字节翻转与 CRC 字节翻转）-> OpenDir 与 DiagnoseDir 必须 Fail-Closed！
	for _, tc := range []struct {
		name   string
		offset int
	}{
		{"payload_bit_flip", len(origWAL) - 6},
		{"crc_bit_flip", len(origWAL) - 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			corrupt := append([]byte(nil), origWAL...)
			corrupt[tc.offset] ^= 0x01
			if err := os.WriteFile(walPath, corrupt, 0o600); err != nil {
				t.Fatal(err)
			}
			if st := findDiagStatus(DiagnoseDir(ctx, dir), "storage.file.wal"); st != storage.DiagnosticFail {
				t.Fatalf("DiagnoseDir(%s) wal status = %q, want fail", tc.name, st)
			}
			if _, err := OpenDir(ctx, dir, false, Options{DisableSync: true}); err == nil {
				t.Fatalf("OpenDir(%s) must fail closed on complete tail frame bit-rot", tc.name)
			}
		})
	}
}

type faultWALFile struct {
	walFile
	mu          sync.Mutex
	shortWrite  bool
	writeErr    error
	syncErr     error
	truncateErr error
}

func (f *faultWALFile) Write(p []byte) (int, error) {
	f.mu.Lock()
	shortWrite := f.shortWrite
	werr := f.writeErr
	f.mu.Unlock()
	if shortWrite && len(p) > 4 {
		n, _ := f.walFile.Write(p[:len(p)/2])
		if werr != nil {
			return n, werr
		}
		return n, nil
	}
	if werr != nil {
		return 0, werr
	}
	return f.walFile.Write(p)
}

func (f *faultWALFile) Sync() error {
	f.mu.Lock()
	serr := f.syncErr
	f.mu.Unlock()
	if serr != nil {
		return serr
	}
	return f.walFile.Sync()
}

func (f *faultWALFile) Truncate(size int64) error {
	f.mu.Lock()
	terr := f.truncateErr
	f.mu.Unlock()
	if terr != nil {
		return terr
	}
	return f.walFile.Truncate(size)
}

func attachTestJournal(t *testing.T, dir string, cf int, disableSync bool, opts ...memstore.Options) (*memstore.Engine, *journal, *faultWALFile) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	var mopts memstore.Options
	if len(opts) > 0 {
		mopts = opts[0]
	}
	eng := memstore.New(mopts)
	body, err := eng.ExportSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if err := writeSnapshotFile(dir, 0, body, true); err != nil {
		t.Fatal(err)
	}
	wf, err := os.OpenFile(filepath.Join(dir, walFileName), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	fw := &faultWALFile{walFile: wf}
	j := &journal{
		dir:           dir,
		walFile:       fw,
		disableSync:   disableSync,
		compactFrames: cf,
		compactBytes:  defaultCompactBytes,
	}
	eng.AttachJournal(j)
	return eng, j, fw
}

func TestFileStoreAppendRollbackAndCircuitBreaker(t *testing.T) {
	ctx := t.Context()
	dir := filepath.Join(t.TempDir(), "state")
	eng, j, fw := attachTestJournal(t, dir, 100, false)
	defer func() { _ = eng.Close(ctx) }()

	core := eng.CoreStores()
	sid := "ses_v1_000_000_fault"
	scope := storage.Scope{SessionID: sid, BusinessLine: "acme", EndUser: "alice"}
	if _, err := appendTestEvents(ctx, core.SessionTx, scope, 0, nil, testCreatedEvent("acme", "alice")); err != nil {
		t.Fatalf("Append 1: %v", err)
	}
	prevOffset := j.walBytes
	if prevOffset <= 0 || j.CurrentLSN() != 1 {
		t.Fatalf("unexpected initial journal state: lsn=%d walBytes=%d", j.CurrentLSN(), prevOffset)
	}

	// 1. 写入发生半写故障但 Truncate+Seek 回滚成功 -> 文件偏移严格回滚、内存零残留、后续写入可恢复。
	fw.mu.Lock()
	fw.shortWrite = true
	fw.writeErr = errors.New("injected disk full")
	fw.mu.Unlock()

	if _, err := appendTestEvents(ctx, core.SessionTx, scope, 1, nil, testOutputEvent("e2_fail")); err == nil {
		t.Fatal("expected Append to fail on injected short write")
	}
	if j.Err() != nil {
		t.Fatalf("journal must remain healthy when rollback succeeds, got err=%v", j.Err())
	}
	if rep := eng.Health().CheckHealth(ctx, map[spi.Role]bool{}); !rep.Ready {
		t.Fatalf("engine health must stay ready after clean rollback, got %+v", rep)
	}
	if j.CurrentLSN() != 1 || j.walBytes != prevOffset {
		t.Fatalf("journal counters mutated on failed append: lsn=%d walBytes=%d want (1, %d)", j.CurrentLSN(), j.walBytes, prevOffset)
	}
	if st, err := fw.Stat(); err != nil || st.Size() != prevOffset {
		t.Fatalf("WAL file not truncated back to prevOffset: size=%d want %d (err=%v)", st.Size(), prevOffset, err)
	}
	if evs, err := core.Log.Read(ctx, sid, 0, 0); err != nil || len(evs) != 1 {
		t.Fatalf("memory state leaked after WAL failure: len=%d err=%v", len(evs), err)
	}

	// 清除故障后再次写入必须成功并可正常重启恢复。
	fw.mu.Lock()
	fw.shortWrite = false
	fw.writeErr = nil
	fw.mu.Unlock()
	if _, err := appendTestEvents(ctx, core.SessionTx, scope, 1, nil, testOutputEvent("e2_ok")); err != nil {
		t.Fatalf("Append 2 after rollback: %v", err)
	}

	// 2. Sync 失败且 Truncate 回滚失败 -> 永久进入 Fail-Closed 熔断态（ErrUnavailable），健康检查失败且内存零残留。
	fw.mu.Lock()
	fw.syncErr = errors.New("injected fsync EIO")
	fw.truncateErr = errors.New("injected truncate EIO")
	fw.mu.Unlock()

	_, err := appendTestEvents(ctx, core.SessionTx, scope, 2, nil, testOutputEvent("e3_trip"))
	if !errors.Is(err, storage.ErrUnavailable) || !eng.IsUnavailable(err) {
		t.Fatalf("Append on rollback failure = %v, want storage.ErrUnavailable", err)
	}
	if rep := eng.Health().CheckHealth(ctx, map[spi.Role]bool{}); rep.Ready || !errors.Is(rep.Err, storage.ErrUnavailable) {
		t.Fatalf("Health after circuit breaker trip = %+v, want unhealthy ErrUnavailable", rep)
	}
	if evs, err := core.Log.Read(ctx, sid, 0, 0); err != nil || len(evs) != 2 {
		t.Fatalf("memory state leaked after circuit breaker trip: len=%d err=%v", len(evs), err)
	}

	// 即使底层磁盘恢复，已熔断 journal 仍必须持续 Fail-Closed 返回 ErrUnavailable。
	fw.mu.Lock()
	fw.syncErr = nil
	fw.truncateErr = nil
	fw.mu.Unlock()

	_, err = appendTestEvents(ctx, core.SessionTx, scope, 2, nil, testOutputEvent("e3_after_trip"))
	if !errors.Is(err, storage.ErrUnavailable) || !eng.IsUnavailable(err) {
		t.Fatalf("Append after broken journal = %v, want storage.ErrUnavailable", err)
	}
}

func TestFileStoreCompactionBackoffAndLockFreeConcurrency(t *testing.T) {
	ctx := t.Context()

	t.Run("backoff_on_failure", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "backoff")
		var compactErrCalls atomic.Int32
		var lastCallbackErr atomic.Value
		eng, j, _ := attachTestJournal(t, dir, 4, true, memstore.Options{
			OnCompactError: func(err error) {
				compactErrCalls.Add(1)
				lastCallbackErr.Store(err)
			},
		})
		var snapCalls atomic.Int32
		var failSnap atomic.Bool
		failSnap.Store(true)
		injectedErr := errors.New("injected snapshot disk full")
		j.writeSnapFn = func(d string, lsn uint64, body []byte, disableSync bool) error {
			snapCalls.Add(1)
			if failSnap.Load() {
				return injectedErr
			}
			return writeSnapshotFile(d, lsn, body, disableSync)
		}

		core := eng.CoreStores()
		sid := "ses_v1_000_000_backoff"
		scope := storage.Scope{SessionID: sid, BusinessLine: "acme", EndUser: "alice"}
		if _, err := appendTestEvents(ctx, core.SessionTx, scope, 0, nil, testCreatedEvent("acme", "alice")); err != nil {
			t.Fatal(err)
		}
		// 写入到第 4 帧触发首次压缩失败，进入退避窗口（4 + 64 = 68）。
		for seq := uint64(2); seq <= 24; seq++ {
			if _, err := appendTestEvents(ctx, core.SessionTx, scope, seq-1, nil, testOutputEvent("e")); err != nil {
				t.Fatalf("Append %d: %v", seq, err)
			}
		}
		if got := snapCalls.Load(); got != 1 {
			t.Fatalf("snapshot calls during backoff window = %d, want 1 (must not re-export on every write)", got)
		}
		if got := compactErrCalls.Load(); got != 1 {
			t.Fatalf("OnCompactError calls = %d, want 1", got)
		}
		if err, _ := lastCallbackErr.Load().(error); !errors.Is(err, injectedErr) {
			t.Fatalf("OnCompactError err = %v, want %v", err, injectedErr)
		}
		if !errors.Is(eng.LastCompactError(), injectedErr) {
			t.Fatalf("LastCompactError = %v, want %v", eng.LastCompactError(), injectedErr)
		}

		// 清除故障并越过退避阈值（到达第 68 帧），压缩应重试并成功清零错误状态。
		failSnap.Store(false)
		for seq := uint64(25); seq <= 68; seq++ {
			if _, err := appendTestEvents(ctx, core.SessionTx, scope, seq-1, nil, testOutputEvent("e")); err != nil {
				t.Fatalf("Append %d: %v", seq, err)
			}
		}
		if got := snapCalls.Load(); got != 2 {
			t.Fatalf("snapshot calls after backoff window = %d, want 2", got)
		}
		if eng.LastCompactError() != nil {
			t.Fatalf("LastCompactError after recovery = %v, want nil", eng.LastCompactError())
		}
		if err := eng.Close(ctx); err != nil {
			t.Fatal(err)
		}
		reopened, err := OpenDir(ctx, dir, false, Options{DisableSync: true})
		if err != nil {
			t.Fatalf("reopen after backoff recovery: %v", err)
		}
		defer func() { _ = reopened.Close(ctx) }()
		if evs, err := reopened.CoreStores().Log.Read(ctx, sid, 0, 0); err != nil || len(evs) != 68 {
			t.Fatalf("recovered events = (%d, %v), want 68", len(evs), err)
		}
	})

	t.Run("lock_free_concurrent_read_write_dual_segment_rotation", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "lockfree")
		eng, j, _ := attachTestJournal(t, dir, 4, true)
		snapStarted := make(chan uint64, 1)
		releaseSnap := make(chan struct{})
		var hooked atomic.Bool
		j.writeSnapFn = func(d string, lsn uint64, body []byte, disableSync bool) error {
			if hooked.CompareAndSwap(false, true) {
				snapStarted <- lsn
				<-releaseSnap
			}
			return writeSnapshotFile(d, lsn, body, disableSync)
		}

		core := eng.CoreStores()
		sid1 := "ses_v1_000_000_lf1"
		sid2 := "ses_v1_000_000_lf2"
		scope1 := storage.Scope{SessionID: sid1, BusinessLine: "acme", EndUser: "alice"}
		scope2 := storage.Scope{SessionID: sid2, BusinessLine: "acme", EndUser: "bob"}

		if _, err := appendTestEvents(ctx, core.SessionTx, scope1, 0, nil, testCreatedEvent("acme", "alice")); err != nil {
			t.Fatal(err)
		}
		if _, err := appendTestEvents(ctx, core.SessionTx, scope1, 1, nil, testOutputEvent("e2")); err != nil {
			t.Fatal(err)
		}
		if _, err := appendTestEvents(ctx, core.SessionTx, scope1, 2, nil, testOutputEvent("e3")); err != nil {
			t.Fatal(err)
		}

		// 第 4 次写入在锁外触发快照压缩并暂停在 writeSnapFn 内。
		append4Done := make(chan error, 1)
		go func() {
			_, err := appendTestEvents(ctx, core.SessionTx, scope1, 3, nil, testOutputEvent("e4"))
			append4Done <- err
		}()

		var snapLSN uint64
		select {
		case snapLSN = <-snapStarted:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for compaction to start")
		}
		if snapLSN != 4 {
			t.Fatalf("snapLSN = %d, want 4", snapLSN)
		}

		// 快照磁盘落盘期间：内存只读请求与并发新帧写入均不得阻塞于 Engine.mu / 快照盘写。
		readDone := make(chan error, 1)
		go func() {
			evs, err := core.Log.Read(ctx, sid1, 0, 0)
			if err != nil {
				readDone <- err
				return
			}
			if len(evs) != 4 {
				readDone <- errors.New("unexpected event count during compaction")
				return
			}
			readDone <- nil
		}()
		select {
		case err := <-readDone:
			if err != nil {
				t.Fatalf("concurrent Read during compaction failed: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("concurrent Read blocked while snapshot compaction was writing to disk")
		}

		// 在快照压缩期间并发追加 3 个新帧（LSN 5, 6, 7），触发双段 WAL 轮转（wal.log -> wal.prev + 空 wal.log）。
		if _, err := appendTestEvents(ctx, core.SessionTx, scope1, 4, nil, testOutputEvent("e5")); err != nil {
			t.Fatalf("concurrent Append sid1 seq 5: %v", err)
		}
		if _, err := appendTestEvents(ctx, core.SessionTx, scope2, 0, nil, testCreatedEvent("acme", "bob")); err != nil {
			t.Fatalf("concurrent Append sid2 seq 1: %v", err)
		}
		if _, err := appendTestEvents(ctx, core.SessionTx, scope2, 1, nil, testOutputEvent("b2")); err != nil {
			t.Fatalf("concurrent Append sid2 seq 2: %v", err)
		}

		close(releaseSnap)
		if err := <-append4Done; err != nil {
			t.Fatalf("Append 4 failed: %v", err)
		}

		j.mu.Lock()
		gotLSN, gotCompacted, gotFrames, gotPrevMax, gotWALBytes := j.lsn, j.lastCompactedLSN, j.framesSinceSnap, j.prevMaxLSN, j.walBytes
		j.mu.Unlock()
		if gotLSN != 7 || gotCompacted != 4 || gotFrames != 3 || gotPrevMax != 7 || gotWALBytes != 0 {
			t.Fatalf("post-rotation journal = (lsn=%d, compacted=%d, frames=%d, prevMax=%d, walBytes=%d), want (7, 4, 3, 7, 0)",
				gotLSN, gotCompacted, gotFrames, gotPrevMax, gotWALBytes)
		}
		// 断言双段文件已生成：wal.prev 非空，新 wal.log 大小为 0。
		if st, err := os.Stat(filepath.Join(dir, walPrevFileName)); err != nil || st.Size() == 0 {
			t.Fatalf("wal.prev stat = (%v, %v), want non-empty sealed segment", st, err)
		}
		if st, err := os.Stat(filepath.Join(dir, walFileName)); err != nil || st.Size() != 0 {
			t.Fatalf("fresh wal.log stat = (%v, %v), want empty active segment", st, err)
		}
		// 关闭并重开（携带 wal.prev + 新 wal.log），验证双段恢复 100% 完整且 DiagnoseDir 全绿。
		if err := eng.Close(ctx); err != nil {
			t.Fatal(err)
		}
		if st := findDiagStatus(DiagnoseDir(ctx, dir), "storage.file.wal"); st != storage.DiagnosticPass {
			t.Fatalf("DiagnoseDir with wal.prev+wal.log status = %q, want pass", st)
		}
		reopened, err := OpenDir(ctx, dir, false, Options{DisableSync: true, CompactThresholdFrames: 4})
		if err != nil {
			t.Fatalf("reopen after dual-segment rotation: %v", err)
		}
		if evs, err := reopened.CoreStores().Log.Read(ctx, sid1, 0, 0); err != nil || len(evs) != 5 {
			t.Fatalf("reopened sid1 = (%d, %v), want 5", len(evs), err)
		}
		if evs, err := reopened.CoreStores().Log.Read(ctx, sid2, 0, 0); err != nil || len(evs) != 2 {
			t.Fatalf("reopened sid2 = (%d, %v), want 2", len(evs), err)
		}
		// 追加第 8 帧触发下一轮压缩（framesSinceSnap 3 -> 4），断言旧 wal.prev 被干净删除。
		if _, err := appendTestEvents(ctx, reopened.CoreStores().SessionTx, scope2, 2, nil, testOutputEvent("b3")); err != nil {
			t.Fatalf("Append seq 3 on reopened engine: %v", err)
		}
		if _, err := os.Stat(filepath.Join(dir, walPrevFileName)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected wal.prev to be deleted after covering compaction, stat err = %v", err)
		}
		if err := reopened.Close(ctx); err != nil {
			t.Fatal(err)
		}
		// 再次重开验证第 8 帧也已持久化到新快照中。
		reopened2, err := OpenDir(ctx, dir, false, Options{DisableSync: true})
		if err != nil {
			t.Fatalf("reopen after wal.prev cleanup: %v", err)
		}
		defer func() { _ = reopened2.Close(ctx) }()
		if evs, err := reopened2.CoreStores().Log.Read(ctx, sid2, 0, 0); err != nil || len(evs) != 3 {
			t.Fatalf("reopened2 sid2 = (%d, %v), want 3", len(evs), err)
		}
	})
}

func TestFileStoreOutboxWatermarkArchiveGuard(t *testing.T) {
	ctx := t.Context()
	dir := filepath.Join(t.TempDir(), "wm")
	now := time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC)
	eng, err := OpenDir(ctx, dir, true, Options{
		Options:     memstore.Options{Now: func() time.Time { return now }},
		DisableSync: true,
	})
	if err != nil {
		t.Fatalf("OpenDir: %v", err)
	}

	core := eng.CoreStores()
	sid := "ses_v1_000_000_wm"
	scope := storage.Scope{SessionID: sid, BusinessLine: "acme", EndUser: "alice"}

	if _, err := appendTestEvents(ctx, core.SessionTx, scope, 0, nil, testCreatedEvent("acme", "alice"), testOutputEvent("e2")); err != nil {
		t.Fatalf("Append 1..2: %v", err)
	}
	m, ok, err := core.Archives.GetManifest(ctx, sid)
	if err != nil || ok || m.SafeThroughSeq != 2 {
		t.Fatalf("initial GetManifest = (%+v, %v, %v), want ok=false safe=2", m, ok, err)
	}

	// 钉住 Outbox 事务水位：之后提交的 seq 3..4 不得越过安全归档水位。
	release := eng.HoldOutboxWatermark()
	env3 := storage.OutboxEnvelope{
		EnvelopeID:   storage.OutboxID(sid, 3, storage.OutboxExecutionCompleted),
		BusinessLine: "acme",
		SessionID:    sid,
		Seq:          3,
		Kind:         storage.OutboxExecutionCompleted,
	}
	if _, err := appendTestEvents(ctx, core.SessionTx, scope, 2, []storage.OutboxEnvelope{env3}, testOutputEvent("e3"), testOutputEvent("e4")); err != nil {
		t.Fatalf("Append 3..4: %v", err)
	}
	m, ok, err = core.Archives.GetManifest(ctx, sid)
	if err != nil || ok || m.SafeThroughSeq != 2 {
		t.Fatalf("pinned GetManifest = (%+v, %v, %v), want ok=false safe=2", m, ok, err)
	}

	kTooFar := "archives/wm/1-3.yseg"
	kSeg1 := "archives/wm/1-2.yseg"
	kSeg2 := "archives/wm/3-4.yseg"
	for _, k := range []string{kTooFar, kSeg1, kSeg2} {
		if err := core.Archives.StageArchiveObject(ctx, sid, k, now, now.Add(15*time.Minute)); err != nil {
			t.Fatalf("StageArchiveObject %s: %v", k, err)
		}
	}

	// 试图归档越过水位的段 [1..3] 必须返回 storage.ErrNotReady。
	snap3 := &v1.SessionSnapshot{Version: 62, SessionId: sid, Seq: 3, Created: &v1.SessionCreated{BusinessLine: "acme", EndUser: "alice"}}
	if err := core.Archives.CommitStagedArchiveAndPrune(ctx, sid, storage.ArchiveSegment{
		FromSeq: 1, ToSeq: 3, BlobKey: kTooFar, SHA256: strings.Repeat("a", 64), SizeBytes: 96, SealedAt: now,
	}, snap3); !errors.Is(err, storage.ErrNotReady) {
		t.Fatalf("CommitStagedArchiveAndPrune past watermark = %v, want ErrNotReady", err)
	}

	// 水位以内的段 [1..2] 允许正常提交。
	snap2 := &v1.SessionSnapshot{Version: 62, SessionId: sid, Seq: 2, Created: &v1.SessionCreated{BusinessLine: "acme", EndUser: "alice"}}
	if err := core.Archives.CommitStagedArchiveAndPrune(ctx, sid, storage.ArchiveSegment{
		FromSeq: 1, ToSeq: 2, BlobKey: kSeg1, SHA256: strings.Repeat("b", 64), SizeBytes: 64, SealedAt: now,
	}, snap2); err != nil {
		t.Fatalf("CommitStagedArchiveAndPrune [1..2] within watermark: %v", err)
	}

	// 段 [3..4] 在水位释放前仍被拒绝（ErrNotReady）。
	snap4 := &v1.SessionSnapshot{Version: 62, SessionId: sid, Seq: 4, Created: &v1.SessionCreated{BusinessLine: "acme", EndUser: "alice"}}
	if err := core.Archives.CommitStagedArchiveAndPrune(ctx, sid, storage.ArchiveSegment{
		FromSeq: 3, ToSeq: 4, BlobKey: kSeg2, SHA256: strings.Repeat("c", 64), SizeBytes: 64, SealedAt: now.Add(time.Second),
	}, snap4); !errors.Is(err, storage.ErrNotReady) {
		t.Fatalf("CommitStagedArchiveAndPrune [3..4] while pinned = %v, want ErrNotReady", err)
	}

	// 释放水位（并验证 release 幂等）后，SafeThroughSeq 推进到 4，[3..4] 提交成功。
	release()
	release()
	m, ok, err = core.Archives.GetManifest(ctx, sid)
	if err != nil || !ok || m.ArchivedThroughSeq != 2 || m.SafeThroughSeq != 4 || len(m.Segments) != 1 {
		t.Fatalf("GetManifest after release = (%+v, %v, %v), want archived=2 safe=4 segs=1", m, ok, err)
	}
	if err := core.Archives.CommitStagedArchiveAndPrune(ctx, sid, storage.ArchiveSegment{
		FromSeq: 3, ToSeq: 4, BlobKey: kSeg2, SHA256: strings.Repeat("c", 64), SizeBytes: 64, SealedAt: now.Add(time.Second),
	}, snap4); err != nil {
		t.Fatalf("CommitStagedArchiveAndPrune [3..4] after release: %v", err)
	}
	if err := eng.Close(ctx); err != nil {
		t.Fatal(err)
	}

	// 重启后多段归档清单与裁剪后锚点完整保留。
	eng2, err := OpenDir(ctx, dir, false, Options{DisableSync: true})
	if err != nil {
		t.Fatalf("reopen after multi-segment archive: %v", err)
	}
	defer func() { _ = eng2.Close(ctx) }()
	m2, ok, err := eng2.CoreStores().Archives.GetManifest(ctx, sid)
	if err != nil || !ok || m2.ArchivedThroughSeq != 4 || m2.SafeThroughSeq != 4 || len(m2.Segments) != 2 ||
		m2.Segments[0].BlobKey != kSeg1 || m2.Segments[1].BlobKey != kSeg2 {
		t.Fatalf("reopened GetManifest = (%+v, %v, %v)", m2, ok, err)
	}
	// 请求已被归档裁剪的前缀（after=0 < baseSeq=3）必须 O(1) 返回 ErrInvalidPage。
	if _, err := eng2.CoreStores().Log.Read(ctx, sid, 0, 0); !errors.Is(err, storage.ErrInvalidPage) {
		t.Fatalf("Read pruned prefix err = %v, want ErrInvalidPage", err)
	}
	evs, err := eng2.CoreStores().Log.Read(ctx, sid, 3, 0)
	if err != nil || len(evs) != 1 || evs[0].GetSeq() != 4 {
		t.Fatalf("reopened anchor event = (%d, %v), want [seq=4]", len(evs), err)
	}
}

func findDiagStatus(items []storage.DiagnosticItem, name string) string {
	for _, it := range items {
		if it.Name == name {
			return it.Status
		}
	}
	return ""
}

func testCreatedEvent(bl, eu string) *v1.Event {
	return &v1.Event{
		Id:      "ev_created",
		Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: bl, EndUser: eu}},
	}
}

func testOutputEvent(id string) *v1.Event {
	return &v1.Event{
		Id: id,
		Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId:   id,
			Kind:       v1.EffectKind_EFFECT_KIND_OUTPUT,
			Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{}},
		}},
	}
}

func TestCompactUncoveredPrevAdvancesBackoff(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, walFileName)
	wf, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	j := &journal{
		dir:              dir,
		walFile:          wf,
		lsn:              10,
		lastCompactedLSN: 2,
		prevMaxLSN:       8,
		framesSinceSnap:  8,
		walBytes:         2048,
		disableSync:      true,
		compactFrames:    4,
		compactBytes:     1024,
	}
	defer func() { _ = j.Close() }()

	if !j.ShouldCompact() {
		t.Fatal("expected ShouldCompact=true before Compact")
	}
	// lsn=5 < prevMaxLSN=8: wal.prev 未被覆盖，wal.log 未截断也未轮转。
	if err := j.Compact(5, []byte(`{}`)); err != nil {
		t.Fatalf("Compact(5): %v", err)
	}
	if j.ShouldCompact() {
		t.Fatal("ShouldCompact must be false immediately after prevMaxLSN > lsn Compact")
	}
	// 后续单次小 Append 不得立即重触发 ShouldCompact。
	if err := j.Append(1, []byte(`{"k":"v"}`)); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if j.ShouldCompact() {
		t.Fatal("small Append after prevMaxLSN > lsn Compact must not immediately re-trigger ShouldCompact")
	}
}
