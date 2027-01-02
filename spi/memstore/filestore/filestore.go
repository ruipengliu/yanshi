// Package filestore provides Yanshi's zero-dependency single-directory durable
// storage driver layered over spi/memstore using atomic SHA-256 snapshots and a
// CRC32C write-ahead journal with exclusive POSIX file locking.
package filestore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"

	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
)

const (
	snapshotMagic         = "YANSHIFS"
	snapshotFormatVersion = uint32(1)
	snapshotFileName      = "snapshot.bin"
	walFileName           = "wal.log"
	walPrevFileName       = "wal.prev"
	lockFileName          = "LOCK"
	defaultCompactFrames  = 8000
	defaultCompactBytes   = int64(16 << 20)
	maxWALFrameBytes      = 64 << 20
)

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

// Options configures a single-directory durable memstore engine.
type Options struct {
	memstore.Options
	// DisableSync skips fsync when using OpenDir (intended for non-durability unit tests only).
	DisableSync bool
	// CompactThresholdFrames controls automatic WAL compaction (0 uses default).
	CompactThresholdFrames int
	// CompactThresholdBytes controls automatic WAL compaction (0 uses default).
	CompactThresholdBytes int64
}

type walFile interface {
	io.Reader
	io.Writer
	io.Seeker
	io.Closer
	Sync() error
	Truncate(size int64) error
	Stat() (os.FileInfo, error)
}

type journal struct {
	compactMu          sync.Mutex
	mu                 sync.Mutex
	dir                string
	lockFile           *os.File
	walFile            walFile
	lsn                uint64
	lastCompactedLSN   uint64
	prevMaxLSN         uint64
	framesSinceSnap    int
	walBytes           int64
	disableSync        bool
	compactFrames      int
	compactBytes       int64
	broken             error
	lastCompactErr     error
	backoffUntilFrames int
	backoffUntilBytes  int64
	closed             bool
	writeSnapFn        func(dir string, lsn uint64, body []byte, disableSync bool) error
	openWALFn          func(path string) (walFile, error)
}

func (j *journal) Close() error {
	j.compactMu.Lock()
	defer j.compactMu.Unlock()
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return nil
	}
	j.closed = true
	var err error
	if j.walFile != nil {
		err = errors.Join(err, j.walFile.Close())
	}
	if j.lockFile != nil {
		err = errors.Join(err, unlockFile(j.lockFile), j.lockFile.Close())
	}
	return err
}

func (j *journal) Err() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return storage.ErrUnavailable
	}
	if j.broken != nil {
		return fmt.Errorf("%w: journal broken: %w", storage.ErrUnavailable, j.broken)
	}
	return nil
}

func (j *journal) CurrentLSN() uint64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.lsn
}

func (j *journal) ShouldCompact() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed || j.broken != nil {
		return false
	}
	minFrames := max(j.compactFrames, j.backoffUntilFrames)
	minBytes := max(j.compactBytes, j.backoffUntilBytes)
	return j.framesSinceSnap >= minFrames || j.walBytes >= minBytes
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	cerr := d.Close()
	if err != nil {
		return err
	}
	return cerr
}

func encodeWALFrame(lsn uint64, op uint8, payload []byte) []byte {
	if len(payload) > math.MaxUint32 {
		panic("filestore: WAL frame payload exceeds uint32 length")
	}
	frame := make([]byte, 4+8+1+len(payload)+4)
	binary.BigEndian.PutUint32(frame[0:4], uint32(len(payload))) //nolint:gosec // checked above against math.MaxUint32
	binary.BigEndian.PutUint64(frame[4:12], lsn)
	frame[12] = op
	copy(frame[13:], payload)
	crc := crc32.Checksum(frame[4:13+len(payload)], crc32cTable)
	binary.BigEndian.PutUint32(frame[13+len(payload):], crc)
	return frame
}

func (j *journal) Append(op uint8, payload []byte) error {
	if len(payload) > maxWALFrameBytes {
		return fmt.Errorf("%w: wal frame exceeds limit", storage.ErrInvalid)
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return storage.ErrUnavailable
	}
	if j.broken != nil {
		return fmt.Errorf("%w: journal broken: %w", storage.ErrUnavailable, j.broken)
	}
	prevOffset := j.walBytes
	nextLSN := j.lsn + 1
	frame := encodeWALFrame(nextLSN, op, payload)
	n, err := j.walFile.Write(frame)
	if err == nil && n != len(frame) {
		err = io.ErrShortWrite
	}
	if err == nil && !j.disableSync {
		err = j.walFile.Sync()
	}
	if err != nil {
		truncErr := j.walFile.Truncate(prevOffset)
		_, seekErr := j.walFile.Seek(prevOffset, io.SeekStart)
		if truncErr != nil || seekErr != nil {
			j.broken = errors.Join(err, truncErr, seekErr)
			return fmt.Errorf("%w: journal broken: %w", storage.ErrUnavailable, j.broken)
		}
		return err
	}
	j.lsn = nextLSN
	j.framesSinceSnap++
	j.walBytes += int64(len(frame))
	return nil
}

func (j *journal) Compact(lsn uint64, snapshot []byte) error {
	j.compactMu.Lock()
	defer j.compactMu.Unlock()

	j.mu.Lock()
	if j.closed {
		j.mu.Unlock()
		return storage.ErrUnavailable
	}
	if j.broken != nil {
		err := fmt.Errorf("%w: journal broken: %w", storage.ErrUnavailable, j.broken)
		j.mu.Unlock()
		return err
	}
	if lsn == 0 || lsn <= j.lastCompactedLSN {
		j.mu.Unlock()
		return nil
	}
	writeSnap := j.writeSnapFn
	if writeSnap == nil {
		writeSnap = writeSnapshotFile
	}
	dir := j.dir
	disableSync := j.disableSync
	j.mu.Unlock()

	// 在不持有 Engine.mu 与 j.mu 的情况下将快照原子落盘，避免阻塞并发读与追加。
	snapErr := writeSnap(dir, lsn, snapshot, disableSync)

	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return storage.ErrUnavailable
	}
	if snapErr != nil {
		j.lastCompactErr = snapErr
		j.backoffUntilFrames = j.framesSinceSnap + max(64, j.compactFrames/4)
		j.backoffUntilBytes = j.walBytes + max(int64(256<<10), j.compactBytes/4)
		return snapErr
	}
	if j.broken != nil {
		return fmt.Errorf("%w: journal broken: %w", storage.ErrUnavailable, j.broken)
	}
	j.lastCompactedLSN = lsn
	// 1. 清理已被新快照完全覆盖的旧封存段 wal.prev。
	if j.prevMaxLSN > 0 && j.prevMaxLSN <= lsn {
		if err := os.Remove(filepath.Join(j.dir, walPrevFileName)); err != nil && !errors.Is(err, os.ErrNotExist) {
			j.broken = err
			return fmt.Errorf("%w: journal broken: %w", storage.ErrUnavailable, j.broken)
		}
		if !j.disableSync {
			if err := syncDir(j.dir); err != nil {
				j.broken = err
				return fmt.Errorf("%w: journal broken: %w", storage.ErrUnavailable, j.broken)
			}
		}
		j.prevMaxLSN = 0
	}
	// 2. 压缩期间无并发新帧：直接原地截断当前 wal.log。
	if j.lsn <= lsn {
		if err := j.walFile.Truncate(0); err != nil {
			j.broken = err
			return fmt.Errorf("%w: journal broken: %w", storage.ErrUnavailable, j.broken)
		}
		if _, err := j.walFile.Seek(0, io.SeekStart); err != nil {
			j.broken = err
			return fmt.Errorf("%w: journal broken: %w", storage.ErrUnavailable, j.broken)
		}
		if !j.disableSync {
			if err := j.walFile.Sync(); err != nil {
				j.broken = err
				return fmt.Errorf("%w: journal broken: %w", storage.ErrUnavailable, j.broken)
			}
		}
		j.framesSinceSnap = 0
		j.walBytes = 0
		j.lastCompactErr = nil
		j.backoffUntilFrames = 0
		j.backoffUntilBytes = 0
		return nil
	}
	// 3. 压缩期间有并发新帧写入 wal.log：O(1) 轮转 wal.log -> wal.prev 并创建空 wal.log（零重读重写）。
	if j.prevMaxLSN == 0 {
		if err := j.rotateWALLocked(lsn); err != nil {
			j.broken = err
			return fmt.Errorf("%w: journal broken: %w", storage.ErrUnavailable, j.broken)
		}
		return nil
	}
	// 极端情况：旧 wal.prev 尚未被本次 snapLSN 覆盖，保持现有文件待下轮覆盖后清理轮转。
	// 此时 wal.log 未截断也未轮转，j.walBytes 未清零；推进退避阈值避免后续每次 Append 紧循环触发全量快照。
	j.framesSinceSnap = int(j.lsn - lsn) //nolint:gosec // bounded by uncompacted frame count
	j.lastCompactErr = nil
	j.backoffUntilFrames = j.framesSinceSnap + max(64, j.compactFrames/4)
	j.backoffUntilBytes = j.walBytes + max(int64(256<<10), j.compactBytes/4)
	return nil
}

func (j *journal) rotateWALLocked(snapLSN uint64) error {
	if !j.disableSync {
		if err := j.walFile.Sync(); err != nil {
			return err
		}
	}
	if err := j.walFile.Close(); err != nil {
		return err
	}
	j.walFile = nil
	walPath := filepath.Join(j.dir, walFileName)
	prevPath := filepath.Join(j.dir, walPrevFileName)
	if err := os.Rename(walPath, prevPath); err != nil {
		return err
	}
	openWAL := j.openWALFn
	if openWAL == nil {
		openWAL = func(p string) (walFile, error) {
			return os.OpenFile(p, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		}
	}
	newF, err := openWAL(walPath)
	if err != nil {
		return err
	}
	if !j.disableSync {
		if err := syncDir(j.dir); err != nil {
			_ = newF.Close()
			return err
		}
	}
	j.walFile = newF
	j.prevMaxLSN = j.lsn
	j.walBytes = 0
	j.framesSinceSnap = int(j.lsn - snapLSN) //nolint:gosec // bounded by uncompacted frame count
	j.lastCompactErr = nil
	j.backoffUntilFrames = 0
	j.backoffUntilBytes = 0
	return nil
}

func writeSnapshotFile(dir string, lsn uint64, body []byte, disableSync bool) error {
	tmp, err := os.CreateTemp(dir, ".snap-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	var hdr [len(snapshotMagic) + 12]byte
	copy(hdr[:], snapshotMagic)
	binary.BigEndian.PutUint32(hdr[len(snapshotMagic):len(snapshotMagic)+4], snapshotFormatVersion)
	binary.BigEndian.PutUint64(hdr[len(snapshotMagic)+4:], lsn)

	h := sha256.New()
	mw := io.MultiWriter(tmp, h)
	if _, err := mw.Write(hdr[:]); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := mw.Write(body); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(h.Sum(nil)); err != nil {
		_ = tmp.Close()
		return err
	}
	if !disableSync {
		if err := tmp.Sync(); err != nil {
			_ = tmp.Close()
			return err
		}
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, filepath.Join(dir, snapshotFileName)); err != nil {
		return err
	}
	cleanup = false
	if !disableSync {
		return syncDir(dir)
	}
	return nil
}

func readSnapshotFile(path string) (uint64, []byte, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, nil, err
	}
	const minSize = len(snapshotMagic) + 4 + 8 + sha256.Size
	if len(raw) < minSize {
		return 0, nil, errors.New("filestore: corrupt snapshot header")
	}
	if string(raw[:len(snapshotMagic)]) != snapshotMagic {
		return 0, nil, errors.New("filestore: invalid snapshot magic")
	}
	content := raw[:len(raw)-sha256.Size]
	wantSum := raw[len(raw)-sha256.Size:]
	gotSum := sha256.Sum256(content)
	if !bytes.Equal(gotSum[:], wantSum) {
		return 0, nil, errors.New("filestore: snapshot checksum mismatch")
	}
	ver := binary.BigEndian.Uint32(content[len(snapshotMagic) : len(snapshotMagic)+4])
	if ver != snapshotFormatVersion {
		return 0, nil, fmt.Errorf("filestore: unsupported snapshot format version %d", ver)
	}
	lsn := binary.BigEndian.Uint64(content[len(snapshotMagic)+4 : len(snapshotMagic)+12])
	return lsn, content[len(snapshotMagic)+12:], nil
}

// OpenDir opens (and optionally initializes when migrate is true) a durable
// single-directory memstore Engine protected by an exclusive file lock.
func OpenDir(ctx context.Context, dir string, migrate bool, opts Options) (*memstore.Engine, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if dir == "" {
		return nil, fmt.Errorf("%w: empty data directory", storage.ErrInvalid)
	}
	if migrate {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, err
		}
	} else {
		info, err := os.Stat(dir)
		if err != nil || !info.IsDir() {
			return nil, errors.New("file storage uninitialized: run yanshi migrate first")
		}
	}
	lockPath := filepath.Join(dir, lockFileName)
	lockFile, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := lockFileExclusive(lockFile); err != nil {
		_ = lockFile.Close()
		return nil, err
	}
	keepLock := false
	defer func() {
		if !keepLock {
			_ = unlockFile(lockFile)
			_ = lockFile.Close()
		}
	}()

	eng := memstore.New(opts.Options)
	snapPath := filepath.Join(dir, snapshotFileName)
	var appliedLSN uint64
	if _, err := os.Stat(snapPath); errors.Is(err, os.ErrNotExist) {
		if !migrate {
			return nil, errors.New("file storage uninitialized: run yanshi migrate first")
		}
		body, err := eng.ExportSnapshot()
		if err != nil {
			return nil, err
		}
		if err := writeSnapshotFile(dir, 0, body, opts.DisableSync); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	} else {
		lsn, body, err := readSnapshotFile(snapPath)
		if err != nil {
			return nil, err
		}
		if err := eng.ImportSnapshot(body); err != nil {
			return nil, err
		}
		appliedLSN = lsn
	}

	curLSN := appliedLSN
	var prevMaxLSN uint64
	walPath := filepath.Join(dir, walFileName)
	prevPath := filepath.Join(dir, walPrevFileName)

	// 按顺序先重放已封存的 wal.prev（若存在），再重放当前活跃的 wal.log。
	if prevFile, err := os.OpenFile(prevPath, os.O_RDWR, 0o600); err == nil {
		nextLSN, maxSeen, validOffset, torn, _, rerr := replayWALSegment(eng, prevFile, appliedLSN, curLSN)
		if rerr != nil {
			_ = prevFile.Close()
			return nil, rerr
		}
		if torn {
			if st, serr := os.Stat(walPath); serr == nil && st.Size() > 0 {
				_ = prevFile.Close()
				return nil, errors.New("filestore: incomplete wal.prev followed by active wal.log")
			}
			if err := prevFile.Truncate(validOffset); err != nil {
				_ = prevFile.Close()
				return nil, err
			}
			if !opts.DisableSync {
				if err := prevFile.Sync(); err != nil {
					_ = prevFile.Close()
					return nil, err
				}
			}
		}
		if err := prevFile.Close(); err != nil {
			return nil, err
		}
		curLSN = nextLSN
		if maxSeen <= appliedLSN {
			if err := os.Remove(prevPath); err != nil && !errors.Is(err, os.ErrNotExist) {
				return nil, err
			}
			if !opts.DisableSync {
				if err := syncDir(dir); err != nil {
					return nil, err
				}
			}
		} else {
			prevMaxLSN = maxSeen
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	walFile, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	lsn, _, validOffset, truncated, walSize, err := replayWALSegment(eng, walFile, appliedLSN, curLSN)
	if err != nil {
		_ = walFile.Close()
		return nil, err
	}
	if truncated {
		if err := walFile.Truncate(validOffset); err != nil {
			_ = walFile.Close()
			return nil, err
		}
		if !opts.DisableSync {
			if err := walFile.Sync(); err != nil {
				_ = walFile.Close()
				return nil, err
			}
		}
	}
	if _, err := walFile.Seek(validOffset, io.SeekStart); err != nil {
		_ = walFile.Close()
		return nil, err
	}

	cf := opts.CompactThresholdFrames
	if cf <= 0 {
		cf = defaultCompactFrames
	}
	cb := opts.CompactThresholdBytes
	if cb <= 0 {
		cb = defaultCompactBytes
	}
	eng.AttachJournal(&journal{
		dir:              dir,
		lockFile:         lockFile,
		walFile:          walFile,
		lsn:              lsn,
		lastCompactedLSN: appliedLSN,
		prevMaxLSN:       prevMaxLSN,
		framesSinceSnap:  int(lsn - appliedLSN), //nolint:gosec // bounded by WAL replay count
		walBytes:         walSize,
		disableSync:      opts.DisableSync,
		compactFrames:    cf,
		compactBytes:     cb,
	})
	keepLock = true
	return eng, nil
}

// MigrateDir initializes a directory-backed store if needed and verifies snapshot integrity.
func MigrateDir(ctx context.Context, dir string, opts Options) (applied int, err error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	snapPath := filepath.Join(dir, snapshotFileName)
	_, statErr := os.Stat(snapPath)
	existed := statErr == nil
	eng, err := OpenDir(ctx, dir, true, opts)
	if err != nil {
		return 0, err
	}
	if err := eng.Close(ctx); err != nil {
		return 0, err
	}
	if !existed {
		return 1, nil
	}
	return 0, nil
}

// RotateOutboxEpochDir rotates the outbox stream epoch on a closed durable directory.
func RotateOutboxEpochDir(ctx context.Context, dir string, opts Options) error {
	eng, err := OpenDir(ctx, dir, false, opts)
	if err != nil {
		return err
	}
	defer func() { _ = eng.Close(ctx) }()
	return eng.CoreStores().Outbox.RotateEpoch(ctx)
}

// DiagnoseDir executes strictly read-only integrity and stats diagnostics for `yanshi doctor`.
// It never creates directories, acquires exclusive locks, or truncates WAL files.
func DiagnoseDir(ctx context.Context, dir string) []storage.DiagnosticItem {
	if err := ctx.Err(); err != nil {
		return []storage.DiagnosticItem{{Name: "storage.file.dir", Status: storage.DiagnosticFail, Summary: "context cancelled"}}
	}
	if dir == "" {
		return []storage.DiagnosticItem{{Name: "storage.file.config", Status: storage.DiagnosticFail, Summary: "missing data directory", Hint: "set strategies.storage.config.dir"}}
	}
	info, err := os.Stat(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []storage.DiagnosticItem{{
				Name:    "storage.file.dir",
				Status:  storage.DiagnosticFail,
				Summary: "storage directory does not exist",
				Hint:    "run: yanshi migrate -config <path>",
			}}
		}
		return []storage.DiagnosticItem{{Name: "storage.file.dir", Status: storage.DiagnosticFail, Summary: "storage directory unreadable"}}
	}
	if !info.IsDir() {
		return []storage.DiagnosticItem{{Name: "storage.file.dir", Status: storage.DiagnosticFail, Summary: "configured path is not a directory"}}
	}
	var items []storage.DiagnosticItem
	dirItem := storage.DiagnosticItem{Name: "storage.file.dir", Status: storage.DiagnosticPass, Summary: "storage directory accessible"}
	if info.Mode().Perm()&0o077 != 0 {
		dirItem.Status = storage.DiagnosticWarn
		dirItem.Hint = "restrict directory permissions to 0700"
	}
	items = append(items, dirItem)

	liveUnlocked := true
	if lf, err := os.Open(filepath.Join(dir, lockFileName)); err == nil {
		unlocked, lerr := lockFileSharedNonBlock(lf)
		if unlocked {
			_ = unlockFile(lf)
		}
		_ = lf.Close()
		if lerr == nil && !unlocked {
			liveUnlocked = false
		}
	}

	snapPath := filepath.Join(dir, snapshotFileName)
	lsn, body, err := readSnapshotFile(snapPath)
	if err != nil {
		items = append(items, storage.DiagnosticItem{
			Name:    "storage.file.snapshot",
			Status:  storage.DiagnosticFail,
			Summary: "snapshot missing or integrity check failed",
			Hint:    "run yanshi migrate for a fresh directory or restore snapshot.bin",
		})
		return items
	}
	eng := memstore.New(memstore.Options{})
	if err := eng.ImportSnapshot(body); err != nil {
		items = append(items, storage.DiagnosticItem{
			Name:    "storage.file.snapshot",
			Status:  storage.DiagnosticFail,
			Summary: "snapshot missing or integrity check failed",
			Hint:    "run yanshi migrate for a fresh directory or restore snapshot.bin",
		})
		return items
	}
	snapStats := eng.SnapshotStats()
	items = append(items, storage.DiagnosticItem{
		Name:    "storage.file.snapshot",
		Status:  storage.DiagnosticPass,
		Summary: fmt.Sprintf("format=v%d applied_lsn=%d sessions=%d", snapshotFormatVersion, lsn, snapStats.Sessions),
	})

	prevPath := filepath.Join(dir, walPrevFileName)
	walPath := filepath.Join(dir, walFileName)
	endLSN := lsn
	var hasWAL bool
	var prevTorn, currTorn bool
	var walErr error
	segments := 0

	if pf, err := os.Open(prevPath); err == nil {
		hasWAL = true
		segments++
		nextLSN, _, _, torn, _, rerr := replayWALSegment(eng, pf, lsn, endLSN)
		_ = pf.Close()
		if rerr != nil {
			walErr = rerr
		} else {
			endLSN = nextLSN
			prevTorn = torn
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		hasWAL = true
		walErr = err
	}

	if walErr == nil {
		if wf, err := os.Open(walPath); err == nil {
			hasWAL = true
			segments++
			if prevTorn {
				if st, serr := wf.Stat(); serr == nil && st.Size() > 0 {
					walErr = errors.New("filestore: incomplete wal.prev followed by active wal.log")
				}
			}
			if walErr == nil {
				nextLSN, _, _, torn, _, rerr := replayWALSegment(eng, wf, lsn, endLSN)
				if rerr != nil {
					walErr = rerr
				} else {
					endLSN = nextLSN
					currTorn = torn
				}
			}
			_ = wf.Close()
		} else if !errors.Is(err, os.ErrNotExist) {
			hasWAL = true
			walErr = err
		}
	}

	if hasWAL {
		switch {
		case walErr != nil:
			items = append(items, storage.DiagnosticItem{
				Name:    "storage.file.wal",
				Status:  storage.DiagnosticFail,
				Summary: "WAL integrity check failed",
			})
		case (prevTorn || currTorn) && liveUnlocked:
			items = append(items, storage.DiagnosticItem{
				Name:    "storage.file.wal",
				Status:  storage.DiagnosticWarn,
				Summary: fmt.Sprintf("incomplete tail frame detected at lsn=%d", endLSN),
				Hint:    "restart service to truncate torn tail frame safely",
			})
		default:
			items = append(items, storage.DiagnosticItem{
				Name:    "storage.file.wal",
				Status:  storage.DiagnosticPass,
				Summary: fmt.Sprintf("wal verified through lsn=%d segments=%d", endLSN, segments),
			})
		}
		stats := eng.SnapshotStats()
		items = append(items, storage.DiagnosticItem{
			Name:    "storage.file.archive_objects",
			Status:  storage.DiagnosticPass,
			Summary: fmt.Sprintf("staging=%d active=%d obsolete=%d", stats.ArchiveStaging, stats.ArchiveActive, stats.ArchiveObsolete),
		})
		items = append(items, storage.DiagnosticItem{
			Name:    "storage.file.outbox",
			Status:  storage.DiagnosticPass,
			Summary: fmt.Sprintf("retained_rows=%d", stats.OutboxRows),
		})
	}
	return items
}

func replayWALSegment(eng *memstore.Engine, f *os.File, appliedLSN, curLSN uint64) (lsn uint64, maxSeenLSN uint64, validOffset int64, tornTail bool, walBytes int64, err error) {
	info, err := f.Stat()
	if err != nil {
		return 0, 0, 0, false, 0, err
	}
	fileSize := info.Size()
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return 0, 0, 0, false, 0, err
	}
	lsn = curLSN
	var offset int64
	var hdr [13]byte
	for offset < fileSize {
		rem := fileSize - offset
		if rem < int64(len(hdr)+4) {
			return lsn, maxSeenLSN, offset, true, offset, nil
		}
		if _, err := io.ReadFull(f, hdr[:]); err != nil {
			return 0, 0, 0, false, 0, err
		}
		plen := int64(binary.BigEndian.Uint32(hdr[0:4]))
		if plen < 0 || plen > maxWALFrameBytes {
			return 0, 0, 0, false, 0, errors.New("filestore: invalid WAL frame length")
		}
		frameLen := int64(len(hdr)) + plen + 4
		if offset+frameLen > fileSize {
			// Incomplete final frame from crash before write completed.
			return lsn, maxSeenLSN, offset, true, offset, nil
		}
		rest := make([]byte, plen+4)
		if _, err := io.ReadFull(f, rest); err != nil {
			return 0, 0, 0, false, 0, err
		}
		payload := rest[:plen]
		wantCRC := binary.BigEndian.Uint32(rest[plen:])
		crc := crc32.New(crc32cTable)
		_, _ = crc.Write(hdr[4:])
		_, _ = crc.Write(payload)
		if crc.Sum32() != wantCRC {
			// 已完整读取整帧仍发生 CRC32C 失配属于磁盘位翻转（bit-rot），哪怕位于文件末帧也必须安全失败。
			return 0, 0, 0, false, 0, errors.New("filestore: WAL checksum mismatch")
		}
		frameLSN := binary.BigEndian.Uint64(hdr[4:12])
		op := hdr[12]
		offset += frameLen
		if frameLSN > maxSeenLSN {
			maxSeenLSN = frameLSN
		}
		if frameLSN <= appliedLSN {
			continue
		}
		if frameLSN != lsn+1 {
			return 0, 0, 0, false, 0, fmt.Errorf("filestore: WAL LSN gap (got %d, want %d)", frameLSN, lsn+1)
		}
		if err := eng.ReplayOp(op, payload); err != nil {
			return 0, 0, 0, false, 0, err
		}
		lsn = frameLSN
	}
	return lsn, maxSeenLSN, offset, false, offset, nil
}
