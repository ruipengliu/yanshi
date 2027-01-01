package memstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi/storage"
)

const (
	snapshotMagic         = "YANSHIFS"
	snapshotFormatVersion = uint32(1)
	snapshotFileName      = "snapshot.bin"
	walFileName           = "wal.log"
	lockFileName          = "LOCK"
	defaultCompactFrames  = 8000
	defaultCompactBytes   = int64(16 << 20)
	maxWALFrameBytes      = 64 << 20
)

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

type walOp uint8

const (
	walOpAppend walOp = iota + 1
	walOpDeleteLog
	walOpStageArchive
	walOpCommitArchive
	walOpFenceArchive
	walOpReclaimArchive
	walOpCompleteArchiveDel
	walOpDeleteArchive
	walOpInsertEffect
	walOpUpdateEffect
	walOpClaimEffects
	walOpPutProposal
	walOpDeleteEffects
	walOpSessionCommit
	walOpQueueEnqueue
	walOpQueueRemove
	walOpQueueClaim
	walOpQueueRenew
	walOpQueuePark
	walOpQueueRelease
	walOpOutboxMaintain
	walOpOutboxRotate
	walOpOutboxDeleteSession
	walOpConfirmCreation
	walOpMarkSession
	walOpCompleteSession
	walOpCreateDelRequest
	walOpPutEndUser
	walOpDeleteEndUser
	walOpPutSession
	walOpDeleteSession
	walOpPutArtifact
	walOpBlockArtifacts
	walOpDeleteArtifact
	walOpPutSnapshot
	walOpDeleteSnapshot
	walOpBackfillInput
	walOpDeleteInputIndex
	walOpBackfillInter
	walOpDeleteInterIndex
	walOpPutNode
	walOpDeleteNodesEU
	walOpPutInbox
	walOpAckInbox
	walOpRemoveInboxSession
)

type walAppend struct {
	Scope       storage.Scope
	ExpectedSeq uint64
	Wake        *storage.Wake
	Outbox      []storage.OutboxEnvelope
	Events      [][]byte
}

type walCommitArchive struct {
	Manifest      storage.ArchiveManifest
	SnapshotBytes []byte
	RequireStaged bool
}

type walFenceArchive struct {
	SessionID string
	Now       time.Time
}

type walReceiptWrite struct {
	Key       storage.EffectKey
	ReceiptID string
	Receipt   storage.EffectReceipt
	CreatedAt time.Time
}

type walUpdateEffect struct {
	Effect   storage.Effect
	Receipts []walReceiptWrite
}

type walClaimEffects struct {
	Keys       []storage.EffectKey
	Now        time.Time
	LeaseUntil time.Time
}

type walSessionCommit struct {
	Scope       storage.Scope
	ExpectedSeq uint64
	Events      [][]byte
	Outbox      []storage.OutboxEnvelope
	Wake        *storage.Wake
	Proposal    *storage.ProposalReceipt
	Effects     map[string]storage.Effect
	EffectList  []storage.Effect
	Receipts    []walReceiptWrite
}

type walQueueEnqueue struct {
	Janitor   bool
	SessionID string
	Wake      storage.Wake
}

type walQueueKey struct {
	Janitor   bool
	SessionID string
}

type walQueueClaim struct {
	Janitor   bool
	SessionID string
	Holder    string
	Token     uint64
	Expires   time.Time
	Now       time.Time
}

type walQueueRenew struct {
	Janitor   bool
	SessionID string
	Token     uint64
	Expires   time.Time
}

type walQueuePark struct {
	Janitor   bool
	SessionID string
	Token     uint64
	Class     storage.WorkClass
	Until     time.Time
	Now       time.Time
}

type walQueueRelease struct {
	Janitor        bool
	SessionID      string
	Token          uint64
	Class          storage.WorkClass
	Done           bool
	HandledThrough uint64
	Now            time.Time
}

type walOutboxMaintain struct {
	Now   time.Time
	Batch int
}

type walMarkSession struct {
	Tombstone storage.SessionTombstone
	Envelope  storage.OutboxEnvelope
}

type walCompleteSession struct {
	SessionID string
	At        time.Time
}

type walBlockArtifacts struct {
	SessionID string
	At        time.Time
}

type walPutSnapshot struct {
	SessionID string
	Seq       uint64
	Data      []byte
}

type walBackfill struct {
	SessionID string
	After     uint64
	Events    [][]byte
}

type walPutNode struct {
	Node              storage.NodeInfo
	CapabilitiesRaw   [][]byte
	DispatchSelectRaw []byte
	Gen               uint64
}

type walPutInbox struct {
	EndUser string
	NodeID  string
	Row     inboxRowJSON
}

type inboxRowJSON struct {
	CallID    string `json:"call_id"`
	SessionID string `json:"session_id"`
	Payload   []byte `json:"payload"`
	Version   uint64 `json:"version"`
}

type walAckInbox struct {
	EndUser   string
	NodeID    string
	CallID    string
	DropEmpty bool
}

type walRemoveInboxSession struct {
	EndUser   string
	SessionID string
}

type walSessionCommitJSON struct {
	Scope       storage.Scope            `json:"scope"`
	ExpectedSeq uint64                   `json:"expected_seq"`
	Events      [][]byte                 `json:"events,omitempty"`
	Outbox      []storage.OutboxEnvelope `json:"outbox,omitempty"`
	Wake        *storage.Wake            `json:"wake,omitempty"`
	Proposal    *storage.ProposalReceipt `json:"proposal,omitempty"`
	Effects     []storage.Effect         `json:"effects,omitempty"`
	Receipts    []walReceiptWrite        `json:"receipts,omitempty"`
}

type snapshotLogJSON struct {
	SessionID string   `json:"session_id"`
	BaseSeq   uint64   `json:"base_seq"`
	Events    [][]byte `json:"events"`
}

type snapshotNodeJSON struct {
	Info              storage.NodeInfo `json:"info"`
	CapabilitiesRaw   [][]byte         `json:"capabilities_raw,omitempty"`
	DispatchSelectRaw []byte           `json:"dispatch_select_raw,omitempty"`
	Gen               uint64           `json:"gen"`
}

type snapshotInboxJSON struct {
	EndUser string         `json:"end_user"`
	NodeID  string         `json:"node_id"`
	Version uint64         `json:"version"`
	Items   []inboxRowJSON `json:"items"`
}

type snapshotEffectReceiptsJSON struct {
	Key      storage.EffectKey                `json:"key"`
	Receipts map[string]storage.EffectReceipt `json:"receipts"`
}

type snapshotStateJSON struct {
	Logs               []snapshotLogJSON                               `json:"logs,omitempty"`
	Archives           []storage.ArchiveManifest                       `json:"archives,omitempty"`
	ArchiveObjects     []storage.ArchiveObject                         `json:"archive_objects,omitempty"`
	Effects            []storage.Effect                                `json:"effects,omitempty"`
	EffectReceipts     []snapshotEffectReceiptsJSON                    `json:"effect_receipts,omitempty"`
	Proposals          []storage.ProposalReceipt                       `json:"proposals,omitempty"`
	Tombstones         []storage.SessionTombstone                      `json:"tombstones,omitempty"`
	ConfirmedCreations []string                                        `json:"confirmed_creations,omitempty"`
	DelRequests        []storage.DeletionRequest                       `json:"del_requests,omitempty"`
	EndUsers           []storage.EndUserTombstone                      `json:"end_users,omitempty"`
	Sessions           []storage.SessionRecord                         `json:"sessions,omitempty"`
	Artifacts          []storage.ArtifactMeta                          `json:"artifacts,omitempty"`
	Snapshots          []walPutSnapshot                                `json:"snapshots,omitempty"`
	Nodes              []snapshotNodeJSON                              `json:"nodes,omitempty"`
	Inbox              []snapshotInboxJSON                             `json:"inbox,omitempty"`
	Queue              []queueItem                                     `json:"queue,omitempty"`
	QueueNext          uint64                                          `json:"queue_next"`
	JanitorQueue       []queueItem                                     `json:"janitor_queue,omitempty"`
	JanitorQueueNext   uint64                                          `json:"janitor_queue_next"`
	InputState         map[string]storage.InputIndexState              `json:"input_state,omitempty"`
	InputRows          map[string][]storage.InputAcceptance            `json:"input_rows,omitempty"`
	InterWatermark     map[string]uint64                               `json:"inter_watermark,omitempty"`
	InterRows          map[string]map[string]storage.InteractionRecord `json:"inter_rows,omitempty"`
	InterRuns          map[string]map[string]string                    `json:"inter_runs,omitempty"`
	OutboxRows         []outboxRow                                     `json:"outbox_rows,omitempty"`
	OutboxNextOrdinal  uint64                                          `json:"outbox_next_ordinal"`
	OutboxNextWM       uint64                                          `json:"outbox_next_wm"`
	OutboxState        outboxStreamState                               `json:"outbox_state"`
	OutboxCheckpoints  []outboxCheckpoint                              `json:"outbox_checkpoints,omitempty"`
}

type journal struct {
	dir             string
	lockFile        *os.File
	walFile         *os.File
	lsn             uint64
	framesSinceSnap int
	walBytes        int64
	disableSync     bool
	compactFrames   int
	compactBytes    int64
	engine          *Engine
}

func (j *journal) close() error {
	var err error
	if j.walFile != nil {
		err = errors.Join(err, j.walFile.Close())
	}
	if j.lockFile != nil {
		err = errors.Join(err, unlockFile(j.lockFile), j.lockFile.Close())
	}
	return err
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

func encodeWALFrame(lsn uint64, op walOp, payload []byte) []byte {
	if len(payload) > math.MaxUint32 {
		panic("memstore: WAL frame payload exceeds uint32 length")
	}
	frame := make([]byte, 4+8+1+len(payload)+4)
	binary.BigEndian.PutUint32(frame[0:4], uint32(len(payload))) //nolint:gosec // checked above against math.MaxUint32
	binary.BigEndian.PutUint64(frame[4:12], lsn)
	frame[12] = byte(op)
	copy(frame[13:], payload)
	crc := crc32.Checksum(frame[4:13+len(payload)], crc32cTable)
	binary.BigEndian.PutUint32(frame[13+len(payload):], crc)
	return frame
}

func (j *journal) append(op walOp, v any) error {
	var payload []byte
	var err error
	switch x := v.(type) {
	case walSessionCommit:
		js := walSessionCommitJSON{
			Scope:       x.Scope,
			ExpectedSeq: x.ExpectedSeq,
			Events:      x.Events,
			Outbox:      x.Outbox,
			Wake:        x.Wake,
			Proposal:    x.Proposal,
			Effects:     x.EffectList,
			Receipts:    x.Receipts,
		}
		payload, err = json.Marshal(js)
	default:
		payload, err = json.Marshal(v)
	}
	if err != nil {
		return err
	}
	if len(payload) > maxWALFrameBytes {
		return fmt.Errorf("%w: wal frame exceeds limit", storage.ErrInvalid)
	}
	nextLSN := j.lsn + 1
	frame := encodeWALFrame(nextLSN, op, payload)
	if _, err := j.walFile.Write(frame); err != nil {
		return err
	}
	if !j.disableSync {
		if err := j.walFile.Sync(); err != nil {
			return err
		}
	}
	j.lsn = nextLSN
	j.framesSinceSnap++
	j.walBytes += int64(len(frame))
	return nil
}

// maybeCompactLocked runs after the corresponding in-memory mutation has been applied
// so the exported snapshot matches j.lsn exactly.
func (j *journal) maybeCompactLocked() error {
	if j.framesSinceSnap >= j.compactFrames || j.walBytes >= j.compactBytes {
		return j.checkpointLocked()
	}
	return nil
}

func (j *journal) checkpointLocked() error {
	snap, err := j.engine.exportSnapshotLocked()
	if err != nil {
		return err
	}
	if err := writeSnapshotFile(j.dir, j.lsn, snap, j.disableSync); err != nil {
		return err
	}
	if err := j.walFile.Truncate(0); err != nil {
		return err
	}
	if _, err := j.walFile.Seek(0, io.SeekStart); err != nil {
		return err
	}
	if !j.disableSync {
		if err := j.walFile.Sync(); err != nil {
			return err
		}
	}
	j.framesSinceSnap = 0
	j.walBytes = 0
	return nil
}

func writeSnapshotFile(dir string, lsn uint64, state snapshotStateJSON, disableSync bool) error {
	body, err := json.Marshal(state)
	if err != nil {
		return err
	}
	var buf bytes.Buffer
	buf.WriteString(snapshotMagic)
	var hdr [12]byte
	binary.BigEndian.PutUint32(hdr[0:4], snapshotFormatVersion)
	binary.BigEndian.PutUint64(hdr[4:12], lsn)
	buf.Write(hdr[:])
	buf.Write(body)
	sum := sha256.Sum256(buf.Bytes())
	buf.Write(sum[:])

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
	if _, err := tmp.Write(buf.Bytes()); err != nil {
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

func readSnapshotFile(path string) (uint64, snapshotStateJSON, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, snapshotStateJSON{}, err
	}
	const minSize = len(snapshotMagic) + 4 + 8 + sha256.Size
	if len(raw) < minSize {
		return 0, snapshotStateJSON{}, errors.New("memstore: corrupt snapshot header")
	}
	if string(raw[:len(snapshotMagic)]) != snapshotMagic {
		return 0, snapshotStateJSON{}, errors.New("memstore: invalid snapshot magic")
	}
	content := raw[:len(raw)-sha256.Size]
	wantSum := raw[len(raw)-sha256.Size:]
	gotSum := sha256.Sum256(content)
	if !bytes.Equal(gotSum[:], wantSum) {
		return 0, snapshotStateJSON{}, errors.New("memstore: snapshot checksum mismatch")
	}
	ver := binary.BigEndian.Uint32(content[len(snapshotMagic) : len(snapshotMagic)+4])
	if ver != snapshotFormatVersion {
		return 0, snapshotStateJSON{}, fmt.Errorf("memstore: unsupported snapshot format version %d", ver)
	}
	lsn := binary.BigEndian.Uint64(content[len(snapshotMagic)+4 : len(snapshotMagic)+12])
	var st snapshotStateJSON
	if err := json.Unmarshal(content[len(snapshotMagic)+12:], &st); err != nil {
		return 0, snapshotStateJSON{}, fmt.Errorf("memstore: decode snapshot: %w", err)
	}
	return lsn, st, nil
}

// OpenDir opens (and optionally initializes when migrate is true) a durable
// single-directory memstore Engine protected by an exclusive file lock.
func OpenDir(ctx context.Context, dir string, migrate bool, opts Options) (*Engine, error) {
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

	eng := New(opts)
	snapPath := filepath.Join(dir, snapshotFileName)
	var appliedLSN uint64
	if _, err := os.Stat(snapPath); errors.Is(err, os.ErrNotExist) {
		if !migrate {
			return nil, errors.New("file storage uninitialized: run yanshi migrate first")
		}
		state, err := eng.exportSnapshotLocked()
		if err != nil {
			return nil, err
		}
		if err := writeSnapshotFile(dir, 0, state, opts.DisableSync); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	} else {
		lsn, st, err := readSnapshotFile(snapPath)
		if err != nil {
			return nil, err
		}
		if err := eng.importSnapshotLocked(st); err != nil {
			return nil, err
		}
		appliedLSN = lsn
	}

	walPath := filepath.Join(dir, walFileName)
	walFile, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	lsn, validOffset, truncated, walSize, err := replayWAL(eng, walFile, appliedLSN)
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
	eng.wal = &journal{
		dir:           dir,
		lockFile:      lockFile,
		walFile:       walFile,
		lsn:           lsn,
		walBytes:      walSize,
		disableSync:   opts.DisableSync,
		compactFrames: cf,
		compactBytes:  cb,
		engine:        eng,
	}
	keepLock = true
	return eng, nil
}

// MigrateDir initializes a directory-backed memstore if needed and verifies snapshot integrity.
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
	if err := eng.Close(); err != nil {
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
	defer func() { _ = eng.Close() }()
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
	lsn, st, err := readSnapshotFile(snapPath)
	if err != nil {
		items = append(items, storage.DiagnosticItem{
			Name:    "storage.file.snapshot",
			Status:  storage.DiagnosticFail,
			Summary: "snapshot missing or integrity check failed",
			Hint:    "run yanshi migrate for a fresh directory or restore snapshot.bin",
		})
		return items
	}
	items = append(items, storage.DiagnosticItem{
		Name:    "storage.file.snapshot",
		Status:  storage.DiagnosticPass,
		Summary: fmt.Sprintf("format=v%d applied_lsn=%d sessions=%d", snapshotFormatVersion, lsn, len(st.Sessions)),
	})

	walPath := filepath.Join(dir, walFileName)
	if wf, err := os.Open(walPath); err == nil {
		defer func() { _ = wf.Close() }()
		eng := New(Options{})
		if err := eng.importSnapshotLocked(st); err == nil {
			endLSN, _, torn, _, rerr := replayWAL(eng, wf, lsn)
			if rerr != nil {
				items = append(items, storage.DiagnosticItem{
					Name:    "storage.file.wal",
					Status:  storage.DiagnosticFail,
					Summary: "WAL integrity check failed",
				})
			} else if torn && liveUnlocked {
				items = append(items, storage.DiagnosticItem{
					Name:    "storage.file.wal",
					Status:  storage.DiagnosticWarn,
					Summary: fmt.Sprintf("incomplete tail frame detected at lsn=%d", endLSN),
					Hint:    "restart service to truncate torn tail frame safely",
				})
			} else {
				items = append(items, storage.DiagnosticItem{
					Name:    "storage.file.wal",
					Status:  storage.DiagnosticPass,
					Summary: fmt.Sprintf("wal verified through lsn=%d", endLSN),
				})
			}
			var staging, active, obsolete int64
			for _, obj := range eng.archiveObjects {
				switch obj.State {
				case storage.ArchiveObjectStaging:
					staging++
				case storage.ArchiveObjectActive:
					active++
				case storage.ArchiveObjectObsolete:
					obsolete++
				}
			}
			items = append(items, storage.DiagnosticItem{
				Name:    "storage.file.archive_objects",
				Status:  storage.DiagnosticPass,
				Summary: fmt.Sprintf("staging=%d active=%d obsolete=%d", staging, active, obsolete),
			})
			items = append(items, storage.DiagnosticItem{
				Name:    "storage.file.outbox",
				Status:  storage.DiagnosticPass,
				Summary: fmt.Sprintf("retained_rows=%d", len(eng.outboxRows)),
			})
		}
	}
	return items
}

func replayWAL(eng *Engine, f *os.File, baseLSN uint64) (lsn uint64, validOffset int64, tornTail bool, walBytes int64, err error) {
	info, err := f.Stat()
	if err != nil {
		return 0, 0, false, 0, err
	}
	fileSize := info.Size()
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return 0, 0, false, 0, err
	}
	lsn = baseLSN
	var offset int64
	var hdr [13]byte
	for offset < fileSize {
		rem := fileSize - offset
		if rem < int64(len(hdr)+4) {
			return lsn, offset, true, offset, nil
		}
		if _, err := io.ReadFull(f, hdr[:]); err != nil {
			return 0, 0, false, 0, err
		}
		plen := int64(binary.BigEndian.Uint32(hdr[0:4]))
		if plen < 0 || plen > maxWALFrameBytes {
			return 0, 0, false, 0, errors.New("memstore: invalid WAL frame length")
		}
		frameLen := int64(len(hdr)) + plen + 4
		if offset+frameLen > fileSize {
			// Incomplete final frame from crash before write completed.
			return lsn, offset, true, offset, nil
		}
		rest := make([]byte, plen+4)
		if _, err := io.ReadFull(f, rest); err != nil {
			return 0, 0, false, 0, err
		}
		payload := rest[:plen]
		wantCRC := binary.BigEndian.Uint32(rest[plen:])
		crc := crc32.New(crc32cTable)
		_, _ = crc.Write(hdr[4:])
		_, _ = crc.Write(payload)
		if crc.Sum32() != wantCRC {
			if offset+frameLen == fileSize {
				// Treat checksum mismatch on the very last frame only as a torn tail; middle corruption fails closed.
				return lsn, offset, true, offset, nil
			}
			return 0, 0, false, 0, errors.New("memstore: WAL checksum mismatch in middle of log")
		}
		frameLSN := binary.BigEndian.Uint64(hdr[4:12])
		op := walOp(hdr[12])
		offset += frameLen
		if frameLSN <= baseLSN {
			continue
		}
		if frameLSN != lsn+1 {
			return 0, 0, false, 0, fmt.Errorf("memstore: WAL LSN gap (got %d, want %d)", frameLSN, lsn+1)
		}
		if err := eng.replayOpLocked(op, payload); err != nil {
			return 0, 0, false, 0, err
		}
		lsn = frameLSN
	}
	return lsn, offset, false, offset, nil
}

func (e *Engine) persistAppendLocked(scope storage.Scope, expectedSeq uint64, wake *storage.Wake, envelopes []storage.OutboxEnvelope, clones []*v1.Event) error {
	if e.wal == nil {
		return nil
	}
	raw := make([][]byte, len(clones))
	for i, ev := range clones {
		b, err := v1.MarshalEvent(ev)
		if err != nil {
			return err
		}
		raw[i] = b
	}
	return e.wal.append(walOpAppend, walAppend{
		Scope:       scope,
		ExpectedSeq: expectedSeq,
		Wake:        wake,
		Outbox:      envelopes,
		Events:      raw,
	})
}

func encodeNodeProto(info storage.NodeInfo) (capsRaw [][]byte, selRaw []byte, err error) {
	if len(info.Capabilities) > 0 {
		capsRaw = make([][]byte, len(info.Capabilities))
		for i, c := range info.Capabilities {
			b, err := v1.MarshalCapabilitySpec(c)
			if err != nil {
				return nil, nil, err
			}
			capsRaw[i] = b
		}
	}
	if info.DispatchSelection != nil {
		selRaw, err = v1.MarshalDispatchSelection(info.DispatchSelection)
		if err != nil {
			return nil, nil, err
		}
	}
	return capsRaw, selRaw, nil
}

func decodeNodeProto(info *storage.NodeInfo, capsRaw [][]byte, selRaw []byte) error {
	if len(capsRaw) > 0 {
		caps := make([]*v1.CapabilitySpec, len(capsRaw))
		for i, b := range capsRaw {
			c, err := v1.UnmarshalCapabilitySpec(b)
			if err != nil {
				return err
			}
			caps[i] = c
		}
		info.Capabilities = caps
	}
	if len(selRaw) > 0 {
		sel, err := v1.UnmarshalDispatchSelection(selRaw)
		if err != nil {
			return err
		}
		info.DispatchSelection = sel
	}
	return nil
}

func (e *Engine) persistNodeLocked(info storage.NodeInfo, gen uint64) error {
	if e.wal == nil {
		return nil
	}
	capsRaw, selRaw, err := encodeNodeProto(info)
	if err != nil {
		return err
	}
	rec := walPutNode{Node: info, CapabilitiesRaw: capsRaw, DispatchSelectRaw: selRaw, Gen: gen}
	rec.Node.Capabilities = nil
	rec.Node.DispatchSelection = nil
	return e.wal.append(walOpPutNode, rec)
}

func (e *Engine) replayOpLocked(op walOp, payload []byte) error {
	switch op {
	case walOpAppend:
		var m walAppend
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		evs := make([]*v1.Event, len(m.Events))
		for i, b := range m.Events {
			ev, err := v1.UnmarshalEvent(b)
			if err != nil {
				return err
			}
			evs[i] = ev
		}
		e.applyAppendLocked(m.Scope, m.ExpectedSeq, m.Wake, m.Outbox, evs)
	case walOpDeleteLog:
		var sid string
		if err := json.Unmarshal(payload, &sid); err != nil {
			return err
		}
		delete(e.logs, sid)
	case walOpStageArchive:
		var obj storage.ArchiveObject
		if err := json.Unmarshal(payload, &obj); err != nil {
			return err
		}
		e.archiveObjects[obj.BlobKey] = obj
	case walOpCommitArchive:
		var m walCommitArchive
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		e.applyCommitArchiveLocked(m.Manifest, m.SnapshotBytes)
	case walOpFenceArchive:
		var m walFenceArchive
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		e.applyFenceArchiveLocked(m.SessionID, m.Now)
	case walOpReclaimArchive:
		var now time.Time
		if err := json.Unmarshal(payload, &now); err != nil {
			return err
		}
		e.applyReclaimArchiveLocked(now, 0)
	case walOpCompleteArchiveDel:
		var key string
		if err := json.Unmarshal(payload, &key); err != nil {
			return err
		}
		delete(e.archiveObjects, key)
	case walOpDeleteArchive:
		var sid string
		if err := json.Unmarshal(payload, &sid); err != nil {
			return err
		}
		delete(e.archives, sid)
	case walOpInsertEffect:
		var eff storage.Effect
		if err := json.Unmarshal(payload, &eff); err != nil {
			return err
		}
		e.effects[eff.Key] = eff
	case walOpUpdateEffect:
		var m walUpdateEffect
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		e.applyEffectWriteLocked(m.Effect, m.Receipts)
	case walOpClaimEffects:
		var m walClaimEffects
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		for _, k := range m.Keys {
			if row, ok := e.effects[k]; ok {
				row.ReconcileClaim++
				row.ReconcileLeaseUntil = m.LeaseUntil
				row.UpdatedAt = m.Now
				e.effects[k] = row
			}
		}
	case walOpPutProposal:
		var rec storage.ProposalReceipt
		if err := json.Unmarshal(payload, &rec); err != nil {
			return err
		}
		e.proposals[[2]string{rec.SessionID, rec.ProposalID}] = rec
	case walOpDeleteEffects:
		var sid string
		if err := json.Unmarshal(payload, &sid); err != nil {
			return err
		}
		e.applyDeleteEffectsLocked(sid)
	case walOpSessionCommit:
		var m walSessionCommitJSON
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		if m.Proposal != nil {
			e.proposals[[2]string{m.Proposal.SessionID, m.Proposal.ProposalID}] = *m.Proposal
		}
		for _, eff := range m.Effects {
			e.effects[eff.Key] = eff
		}
		for _, sr := range m.Receipts {
			if e.effectReceipts[sr.Key] == nil {
				e.effectReceipts[sr.Key] = map[string]storage.EffectReceipt{}
			}
			e.effectReceipts[sr.Key][sr.ReceiptID] = sr.Receipt
		}
		if len(m.Events) > 0 {
			evs := make([]*v1.Event, len(m.Events))
			for i, b := range m.Events {
				ev, err := v1.UnmarshalEvent(b)
				if err != nil {
					return err
				}
				evs[i] = ev
			}
			e.applyAppendLocked(m.Scope, m.ExpectedSeq, m.Wake, m.Outbox, evs)
		}
	case walOpQueueEnqueue:
		var m walQueueEnqueue
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		q := e.queue
		if m.Janitor {
			q = e.janitorQueue
		}
		e.enqueueLocked(q, m.SessionID, m.Wake, 0)
	case walOpQueueRemove:
		var m walQueueKey
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		q := e.queue
		if m.Janitor {
			q = e.janitorQueue
		}
		if i, _ := q.find(m.SessionID); i >= 0 {
			q.items = append(q.items[:i], q.items[i+1:]...)
		}
	case walOpQueueClaim:
		var m walQueueClaim
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		q := e.queue
		if m.Janitor {
			q = e.janitorQueue
		}
		if m.Token > q.next {
			q.next = m.Token
		}
		if _, it := q.find(m.SessionID); it != nil {
			it.leased, it.holder, it.token, it.expires, it.dirty, it.wakeSeq, it.parkedUntil = true, m.Holder, m.Token, m.Expires, false, 0, time.Time{}
		}
	case walOpQueueRenew:
		var m walQueueRenew
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		q := e.queue
		if m.Janitor {
			q = e.janitorQueue
		}
		if _, it := q.find(m.SessionID); it != nil && it.leased && it.token == m.Token {
			it.expires = m.Expires
		}
	case walOpQueuePark:
		var m walQueuePark
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		q := e.queue
		if m.Janitor {
			q = e.janitorQueue
		}
		if i, it := q.find(m.SessionID); it != nil && it.leased && it.token == m.Token {
			e.applyQueueParkLocked(q, i, it, m.Class, m.Until, m.Now)
		}
	case walOpQueueRelease:
		var m walQueueRelease
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		q := e.queue
		if m.Janitor {
			q = e.janitorQueue
		}
		if i, it := q.find(m.SessionID); it != nil && it.leased && it.token == m.Token {
			e.applyQueueReleaseLocked(q, i, it, m.Class, m.Done, m.HandledThrough, m.Now)
		}
	case walOpOutboxMaintain:
		var m walOutboxMaintain
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		e.applyOutboxMaintainLocked(m.Now, m.Batch)
	case walOpOutboxRotate:
		var s outboxStreamState
		if err := json.Unmarshal(payload, &s); err != nil {
			return err
		}
		e.outboxState = s
		e.outboxCheckpoints = nil
	case walOpOutboxDeleteSession:
		var sid string
		if err := json.Unmarshal(payload, &sid); err != nil {
			return err
		}
		e.applyOutboxDeleteSessionLocked(sid)
	case walOpConfirmCreation:
		var sid string
		if err := json.Unmarshal(payload, &sid); err != nil {
			return err
		}
		e.confirmedCreations[sid] = true
	case walOpMarkSession:
		var m walMarkSession
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		e.applyMarkSessionLocked(m.Tombstone, m.Envelope)
	case walOpCompleteSession:
		var m walCompleteSession
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		if t := e.tombstones[m.SessionID]; t != nil {
			t.CompletedAt = m.At
		}
	case walOpCreateDelRequest:
		var r storage.DeletionRequest
		if err := json.Unmarshal(payload, &r); err != nil {
			return err
		}
		e.delRequests[r.ID] = &r
	case walOpPutEndUser:
		var b storage.EndUserTombstone
		if err := json.Unmarshal(payload, &b); err != nil {
			return err
		}
		e.euTombstones[[2]string{b.BusinessLine, b.EndUser}] = &b
	case walOpDeleteEndUser:
		var k [2]string
		if err := json.Unmarshal(payload, &k); err != nil {
			return err
		}
		delete(e.euTombstones, k)
	case walOpPutSession:
		var s storage.SessionRecord
		if err := json.Unmarshal(payload, &s); err != nil {
			return err
		}
		e.sessions[s.ID] = &s
	case walOpDeleteSession:
		var sid string
		if err := json.Unmarshal(payload, &sid); err != nil {
			return err
		}
		delete(e.sessions, sid)
	case walOpPutArtifact:
		var a storage.ArtifactMeta
		if err := json.Unmarshal(payload, &a); err != nil {
			return err
		}
		e.artifacts[a.ID] = &a
	case walOpBlockArtifacts:
		var m walBlockArtifacts
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		for id, a := range e.artifacts {
			if a.SessionID == m.SessionID && a.BlockedAt.IsZero() {
				cp := *a
				cp.BlockedAt = m.At
				cp.PurgeState = storage.ArtifactPurgeBlocked
				e.artifacts[id] = &cp
			}
		}
	case walOpDeleteArtifact:
		var id string
		if err := json.Unmarshal(payload, &id); err != nil {
			return err
		}
		delete(e.artifacts, id)
	case walOpPutSnapshot:
		var m walPutSnapshot
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		e.snapshots[m.SessionID] = memSnapshotRow{seq: m.Seq, data: m.Data}
	case walOpDeleteSnapshot:
		var sid string
		if err := json.Unmarshal(payload, &sid); err != nil {
			return err
		}
		delete(e.snapshots, sid)
	case walOpBackfillInput:
		var m walBackfill
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		evs := make([]*v1.Event, len(m.Events))
		for i, b := range m.Events {
			ev, err := v1.UnmarshalEvent(b)
			if err != nil {
				return err
			}
			evs[i] = ev
		}
		nextSt, newRows, err := storage.ApplyInputPage(e.inputState[m.SessionID], m.SessionID, m.After, evs)
		if err != nil {
			return err
		}
		e.inputState[m.SessionID] = nextSt
		if len(newRows) > 0 {
			e.inputRows[m.SessionID] = append(e.inputRows[m.SessionID], newRows...)
		}
	case walOpDeleteInputIndex:
		var sid string
		if err := json.Unmarshal(payload, &sid); err != nil {
			return err
		}
		delete(e.inputState, sid)
		delete(e.inputRows, sid)
	case walOpBackfillInter:
		var m walBackfill
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		evs := make([]*v1.Event, len(m.Events))
		for i, b := range m.Events {
			ev, err := v1.UnmarshalEvent(b)
			if err != nil {
				return err
			}
			evs[i] = ev
		}
		e.applyBackfillInterLocked(m.SessionID, m.After, evs)
	case walOpDeleteInterIndex:
		var sid string
		if err := json.Unmarshal(payload, &sid); err != nil {
			return err
		}
		delete(e.interWatermark, sid)
		delete(e.interRows, sid)
		delete(e.interRuns, sid)
	case walOpPutNode:
		var m walPutNode
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		if err := decodeNodeProto(&m.Node, m.CapabilitiesRaw, m.DispatchSelectRaw); err != nil {
			return err
		}
		k := nodeKey{endUser: m.Node.Scope.EndUser, nodeID: m.Node.NodeID}
		e.nodes[k] = &m.Node
		e.nodeGens[k] = m.Gen
	case walOpDeleteNodesEU:
		var k [2]string
		if err := json.Unmarshal(payload, &k); err != nil {
			return err
		}
		e.applyDeleteNodesEULocked(k[0], k[1])
	case walOpPutInbox:
		var m walPutInbox
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		k := nodeKey{endUser: m.EndUser, nodeID: m.NodeID}
		b := e.inbox[k]
		if b == nil {
			b = &inboxBox{}
			e.inbox[k] = b
		}
		row := inboxRow{callID: m.Row.CallID, sessionID: m.Row.SessionID, payload: m.Row.Payload, version: m.Row.Version}
		b.version = row.version
		replaced := false
		for i, existing := range b.items {
			if existing.callID == row.callID {
				b.items[i] = row
				replaced = true
				break
			}
		}
		if !replaced {
			b.items = append(b.items, row)
		}
	case walOpAckInbox:
		var m walAckInbox
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		k := nodeKey{endUser: m.EndUser, nodeID: m.NodeID}
		if b := e.inbox[k]; b != nil {
			b.items = slices.DeleteFunc(b.items, func(r inboxRow) bool { return r.callID == m.CallID })
			if m.DropEmpty && len(b.items) == 0 {
				delete(e.inbox, k)
			} else {
				b.version++
			}
		}
	case walOpRemoveInboxSession:
		var m walRemoveInboxSession
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		e.applyRemoveInboxSessionLocked(m.EndUser, m.SessionID)
	default:
		return fmt.Errorf("memstore: unknown WAL op %d", op)
	}
	return nil
}

func (e *Engine) exportSnapshotLocked() (snapshotStateJSON, error) {
	st := snapshotStateJSON{
		QueueNext:         e.queue.next,
		JanitorQueueNext:  e.janitorQueue.next,
		OutboxRows:        slices.Clone(e.outboxRows),
		OutboxNextOrdinal: e.outboxNextOrdinal,
		OutboxNextWM:      e.outboxNextWM,
		OutboxState:       e.outboxState,
		OutboxCheckpoints: slices.Clone(e.outboxCheckpoints),
		InputState:        cloneMap(e.inputState),
		InputRows:         cloneMap(e.inputRows),
		InterWatermark:    cloneMap(e.interWatermark),
		InterRows:         cloneMap(e.interRows),
		InterRuns:         cloneMap(e.interRuns),
	}
	for sid, s := range e.logs {
		raw := make([][]byte, len(s.events))
		for i, ev := range s.events {
			b, err := v1.MarshalEvent(ev)
			if err != nil {
				return snapshotStateJSON{}, err
			}
			raw[i] = b
		}
		st.Logs = append(st.Logs, snapshotLogJSON{SessionID: sid, BaseSeq: s.baseSeq, Events: raw})
	}
	for _, m := range e.archives {
		st.Archives = append(st.Archives, m)
	}
	for _, obj := range e.archiveObjects {
		st.ArchiveObjects = append(st.ArchiveObjects, obj)
	}
	for _, eff := range e.effects {
		st.Effects = append(st.Effects, eff)
	}
	for k, recs := range e.effectReceipts {
		st.EffectReceipts = append(st.EffectReceipts, snapshotEffectReceiptsJSON{Key: k, Receipts: cloneMap(recs)})
	}
	for _, p := range e.proposals {
		st.Proposals = append(st.Proposals, p)
	}
	for _, t := range e.tombstones {
		st.Tombstones = append(st.Tombstones, *t)
	}
	for sid := range e.confirmedCreations {
		st.ConfirmedCreations = append(st.ConfirmedCreations, sid)
	}
	for _, r := range e.delRequests {
		st.DelRequests = append(st.DelRequests, *r)
	}
	for _, eu := range e.euTombstones {
		st.EndUsers = append(st.EndUsers, *eu)
	}
	for _, s := range e.sessions {
		st.Sessions = append(st.Sessions, *s)
	}
	for _, a := range e.artifacts {
		st.Artifacts = append(st.Artifacts, *a)
	}
	for sid, row := range e.snapshots {
		st.Snapshots = append(st.Snapshots, walPutSnapshot{SessionID: sid, Seq: row.seq, Data: slices.Clone(row.data)})
	}
	for k, n := range e.nodes {
		capsRaw, selRaw, err := encodeNodeProto(*n)
		if err != nil {
			return snapshotStateJSON{}, err
		}
		cp := *n
		cp.Capabilities = nil
		cp.DispatchSelection = nil
		st.Nodes = append(st.Nodes, snapshotNodeJSON{Info: cp, CapabilitiesRaw: capsRaw, DispatchSelectRaw: selRaw, Gen: e.nodeGens[k]})
	}
	for k, b := range e.inbox {
		items := make([]inboxRowJSON, len(b.items))
		for i, r := range b.items {
			items[i] = inboxRowJSON{CallID: r.callID, SessionID: r.sessionID, Payload: slices.Clone(r.payload), Version: r.version}
		}
		st.Inbox = append(st.Inbox, snapshotInboxJSON{EndUser: k.endUser, NodeID: k.nodeID, Version: b.version, Items: items})
	}
	for _, it := range e.queue.items {
		st.Queue = append(st.Queue, *it)
	}
	for _, it := range e.janitorQueue.items {
		st.JanitorQueue = append(st.JanitorQueue, *it)
	}
	return st, nil
}

func (e *Engine) importSnapshotLocked(st snapshotStateJSON) error {
	for _, lg := range st.Logs {
		evs := make([]*v1.Event, len(lg.Events))
		for i, b := range lg.Events {
			ev, err := v1.UnmarshalEvent(b)
			if err != nil {
				return err
			}
			evs[i] = ev
		}
		e.logs[lg.SessionID] = &logStream{baseSeq: lg.BaseSeq, events: evs, changed: make(chan struct{})}
	}
	for _, m := range st.Archives {
		e.archives[m.SessionID] = m
	}
	for _, obj := range st.ArchiveObjects {
		e.archiveObjects[obj.BlobKey] = obj
	}
	for _, eff := range st.Effects {
		e.effects[eff.Key] = eff
	}
	for _, er := range st.EffectReceipts {
		e.effectReceipts[er.Key] = cloneMap(er.Receipts)
	}
	for _, p := range st.Proposals {
		e.proposals[[2]string{p.SessionID, p.ProposalID}] = p
	}
	for _, t := range st.Tombstones {
		cp := t
		e.tombstones[t.SessionID] = &cp
	}
	for _, sid := range st.ConfirmedCreations {
		e.confirmedCreations[sid] = true
	}
	for _, r := range st.DelRequests {
		cp := r
		e.delRequests[r.ID] = &cp
	}
	for _, eu := range st.EndUsers {
		cp := eu
		e.euTombstones[[2]string{eu.BusinessLine, eu.EndUser}] = &cp
	}
	for _, s := range st.Sessions {
		cp := s
		e.sessions[s.ID] = &cp
	}
	for _, a := range st.Artifacts {
		cp := a
		e.artifacts[a.ID] = &cp
	}
	for _, sn := range st.Snapshots {
		e.snapshots[sn.SessionID] = memSnapshotRow{seq: sn.Seq, data: sn.Data}
	}
	for _, n := range st.Nodes {
		cp := n.Info
		if err := decodeNodeProto(&cp, n.CapabilitiesRaw, n.DispatchSelectRaw); err != nil {
			return err
		}
		k := nodeKey{endUser: cp.Scope.EndUser, nodeID: cp.NodeID}
		e.nodes[k] = &cp
		e.nodeGens[k] = n.Gen
	}
	for _, bx := range st.Inbox {
		items := make([]inboxRow, len(bx.Items))
		for i, r := range bx.Items {
			items[i] = inboxRow{callID: r.CallID, sessionID: r.SessionID, payload: r.Payload, version: r.Version}
		}
		e.inbox[nodeKey{endUser: bx.EndUser, nodeID: bx.NodeID}] = &inboxBox{items: items, version: bx.Version}
	}
	e.queue.next = st.QueueNext
	for _, it := range st.Queue {
		cp := it
		e.queue.items = append(e.queue.items, &cp)
	}
	e.janitorQueue.next = st.JanitorQueueNext
	for _, it := range st.JanitorQueue {
		cp := it
		e.janitorQueue.items = append(e.janitorQueue.items, &cp)
	}
	if st.InputState != nil {
		e.inputState = st.InputState
	}
	if st.InputRows != nil {
		e.inputRows = st.InputRows
	}
	if st.InterWatermark != nil {
		e.interWatermark = st.InterWatermark
	}
	if st.InterRows != nil {
		e.interRows = st.InterRows
	}
	if st.InterRuns != nil {
		e.interRuns = st.InterRuns
	}
	e.outboxRows = st.OutboxRows
	e.outboxNextOrdinal = st.OutboxNextOrdinal
	e.outboxNextWM = st.OutboxNextWM
	if st.OutboxState.Epoch != "" {
		e.outboxState = st.OutboxState
	}
	e.outboxCheckpoints = st.OutboxCheckpoints
	for _, r := range e.outboxRows {
		e.outboxIDs[r.EnvelopeID] = true
	}
	return nil
}
