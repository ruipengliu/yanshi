// Package memstore provides Yanshi's single canonical in-memory storage engine
// implementing spi/storage.Backend.
//
// It performs zero disk or OS I/O and depends strictly on the Go standard
// library, api/, and spi/ so it serves spi/storagetest, local development,
// deterministic simulation, and external journal wrappers (such as
// spi/memstore/filestore) without duplicating storage logic.
package memstore

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/eventbus"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// Journal receives serialized WAL frames from Engine mutations and coordinates
// periodic snapshot compaction outside the engine state lock. Nil disables
// persistence (pure in-memory mode).
type Journal interface {
	Append(op uint8, payload []byte) error
	ShouldCompact() bool
	CurrentLSN() uint64
	Compact(lsn uint64, snapshot []byte) error
	Err() error
	Close() error
}

// SnapshotStats summarizes in-memory state counts for read-only diagnostics.
type SnapshotStats struct {
	Sessions        int64
	ArchiveStaging  int64
	ArchiveActive   int64
	ArchiveObsolete int64
	OutboxRows      int64
}

// Options configures a memstore Engine.
type Options struct {
	Now func() time.Time
	// EventBus optionally supplies an external notification bus; defaults to eventbus.NewMemBus().
	EventBus eventbus.Bus
	// CanRepairSnapshot optionally approves same-seq snapshot repairs when an existing
	// snapshot differs from a newly encoded snapshot at the same seq.
	CanRepairSnapshot func(oldSnap, newSnap *v1.SessionSnapshot) bool
	// Journal optionally attaches a persistence journal (e.g. spi/memstore/filestore).
	Journal Journal
	// Logger optionally receives zero-PII operational logs (such as compaction failures).
	Logger *slog.Logger
	// OnCompactError is optionally invoked outside Engine.mu when snapshot
	// marshaling or journal compaction fails.
	OnCompactError func(error)
}

func (o Options) now() time.Time {
	if o.Now != nil {
		return o.Now()
	}
	return time.Now()
}

type logStream struct {
	// baseSeq is the highest seq pruned strictly before events[0];
	// events[0].Seq == baseSeq + 1 when len(events) > 0.
	baseSeq uint64
	events  []*v1.Event
	txIDs   []uint64
	changed chan struct{}
}

type outboxRow struct {
	storage.OutboxEnvelope
	ordinal   uint64
	watermark uint64
	txID      uint64
	sizeBytes int64
}

func outboxEnvelopeBytes(env storage.OutboxEnvelope) int64 {
	return int64(len(env.EnvelopeID) + len(env.BusinessLine) + len(env.EndUser) + len(env.SessionID) +
		len(env.Kind) + len(env.ExecID) + len(env.TargetID) + len(env.TargetVersion) +
		len(env.Reason) + len(env.DeletionRequestID) + len(env.ProposalID) + len(env.EffectID) + 96)
}

type outboxCheckpoint struct {
	safeWatermark uint64
	at            time.Time
}

type outboxStreamState struct {
	Epoch  string    `json:"epoch"`
	Key    []byte    `json:"key"`
	Floor  outboxPos `json:"floor"`
	Target outboxPos `json:"target"`
}

type outboxPos struct {
	Watermark uint64 `json:"w"`
	Ordinal   uint64 `json:"o"`
}

func (p outboxPos) before(q outboxPos) bool {
	return p.Watermark < q.Watermark || (p.Watermark == q.Watermark && p.Ordinal < q.Ordinal)
}

const outboxRetention = 72 * time.Hour

func newOutboxStreamState() outboxStreamState {
	var b [48]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return outboxStreamState{Epoch: hex.EncodeToString(b[:16]), Key: slices.Clone(b[16:])}
}

func outboxFilterHash(r storage.OutboxRequest) string {
	kinds := make([]string, len(r.Kinds))
	for i, k := range r.Kinds {
		kinds[i] = string(k)
	}
	h := sha256.Sum256([]byte("1:" + strings.Join(kinds, ",")))
	return hex.EncodeToString(h[:])
}

type outboxCursor struct {
	Version      int    `json:"v"`
	BusinessLine string `json:"business_line"`
	Epoch        string `json:"stream_epoch"`
	Filter       string `json:"filter_version"`
	outboxPos
}

func (s outboxStreamState) start(r storage.OutboxRequest) (outboxPos, error) {
	floor := s.Floor
	if floor.before(s.Target) {
		floor = s.Target
	}
	if r.After == "" {
		return floor, nil
	}
	if !storage.ValidOutboxCursorSize(r.After) {
		return outboxPos{}, storage.ErrCursor
	}
	body, signature, ok := strings.Cut(r.After, ".")
	b, err := base64.RawURLEncoding.DecodeString(body)
	if !ok || err != nil {
		return outboxPos{}, storage.ErrCursor
	}
	var c outboxCursor
	if json.Unmarshal(b, &c) != nil || c.Version != 1 {
		return outboxPos{}, storage.ErrCursor
	}
	if c.Epoch != s.Epoch {
		return outboxPos{}, storage.ErrEpoch
	}
	mac := hmac.New(sha256.New, s.Key)
	mac.Write(b)
	sig, err := base64.RawURLEncoding.DecodeString(signature)
	if err != nil || !hmac.Equal(sig, mac.Sum(nil)) {
		return outboxPos{}, storage.ErrCursor
	}
	if c.BusinessLine != r.BusinessLine {
		return outboxPos{}, storage.ErrScope
	}
	if c.Filter != outboxFilterHash(r) {
		return outboxPos{}, storage.ErrFilter
	}
	if c.before(floor) {
		return outboxPos{}, storage.ErrExpired
	}
	return c.outboxPos, nil
}

func (s outboxStreamState) encode(r storage.OutboxRequest, p outboxPos) string {
	b, _ := json.Marshal(outboxCursor{
		Version:      1,
		BusinessLine: r.BusinessLine,
		Epoch:        s.Epoch,
		Filter:       outboxFilterHash(r),
		outboxPos:    p,
	})
	mac := hmac.New(sha256.New, s.Key)
	mac.Write(b)
	return base64.RawURLEncoding.EncodeToString(b) + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

type nodeKey struct {
	endUser string
	nodeID  string
}

type inboxRow struct {
	callID    string
	sessionID string
	payload   []byte
	version   uint64
}

type inboxBox struct {
	items   []inboxRow
	version uint64
}

type inboxWaiters struct {
	changed chan struct{}
	count   int
}

type queueItem struct {
	prev, next  *queueItem
	sessionID   string
	class       storage.WorkClass
	user        storage.UserTag
	holder      string
	token       uint64
	expires     time.Time
	leased      bool
	dirty       bool
	wakeSeq     uint64
	parkedUntil time.Time
	readyAt     time.Time
}

func (it *queueItem) claimable(now time.Time) bool {
	if it.leased {
		return !now.Before(it.expires)
	}
	return it.parkedUntil.IsZero() || !now.Before(it.parkedUntil)
}

type memQueue struct {
	head, tail *queueItem
	bySession  map[string]*queueItem
	next       uint64
	ready      chan struct{}
}

func newMemQueue() *memQueue {
	return &memQueue{
		bySession: map[string]*queueItem{},
		ready:     make(chan struct{}, 1),
	}
}

func (q *memQueue) find(id string) *queueItem {
	return q.bySession[id]
}

func (q *memQueue) push(it *queueItem) {
	it.prev = q.tail
	it.next = nil
	if q.tail != nil {
		q.tail.next = it
	} else {
		q.head = it
	}
	q.tail = it
	q.bySession[it.sessionID] = it
}

func (q *memQueue) unlink(it *queueItem) {
	if it.prev != nil {
		it.prev.next = it.next
	} else {
		q.head = it.next
	}
	if it.next != nil {
		it.next.prev = it.prev
	} else {
		q.tail = it.prev
	}
	it.prev = nil
	it.next = nil
}

func (q *memQueue) remove(it *queueItem) {
	delete(q.bySession, it.sessionID)
	q.unlink(it)
}

func (q *memQueue) rotateToTail(it *queueItem) {
	if it == q.tail {
		return
	}
	q.unlink(it)
	it.prev = q.tail
	it.next = nil
	if q.tail != nil {
		q.tail.next = it
	} else {
		q.head = it
	}
	q.tail = it
}

func (q *memQueue) clear() {
	for it := q.head; it != nil; {
		next := it.next
		it.prev, it.next = nil, nil
		it = next
	}
	q.head, q.tail = nil, nil
	clear(q.bySession)
}

func (q *memQueue) signal() {
	select {
	case q.ready <- struct{}{}:
	default:
	}
}

type memSnapshotRow struct {
	seq  uint64
	data []byte
}

// Engine is the canonical in-memory (and optionally WAL-backed) storage engine.
// Lock ordering: fixed session shard lock (sessionShards[shard]) -> engine state lock (mu) -> journal lock.
// Shard locks never acquire another shard's lock, eliminating deadlocks while
// guaranteeing atomic tombstone serialization and cross-session concurrency without unbounded lock-map growth.
type Engine struct {
	opts Options
	bus  eventbus.Bus
	wal  Journal

	// sessionShards serializes per-session mutations using fixed 256-bucket FNV-1a sharding.
	sessionShards [256]sync.Mutex

	// mu protects all in-memory maps and slices.
	mu                      sync.Mutex
	logs                    map[string]*logStream
	archives                map[string][]storage.ArchiveSegment
	archiveObjects          map[string]storage.ArchiveObject
	archiveObjectsBySession map[string]map[string]struct{}
	nextTxID                uint64
	pinnedTxIDs             map[uint64]struct{}
	compactInFlight         bool
	compactErr              error
	compactFailures         int
	compactBackoffLSN       uint64
	effects                 map[storage.Key]storage.Effect
	effectReceipts          map[storage.Key]map[string]storage.EffectReceipt
	proposals               map[[2]string]storage.ProposalReceipt
	tombstones              map[string]*storage.SessionTombstone
	tombstoneWaiters        map[string]chan struct{}
	confirmedCreations      map[string]bool
	delRequests             map[string]*storage.DeletionRequest
	euTombstones            map[[2]string]*storage.EndUserTombstone
	sessions                map[string]*storage.SessionRecord
	artifacts               map[string]*storage.ArtifactMeta
	snapshots               map[string]memSnapshotRow
	nodes                   map[nodeKey]*storage.NodeInfo
	nodeGens                map[nodeKey]uint64
	inbox                   map[nodeKey]*inboxBox
	inboxWaiters            map[nodeKey]*inboxWaiters
	queue                   *memQueue
	janitorQueue            *memQueue
	inputState              map[string]storage.InputIndexState
	inputRows               map[string][]storage.InputAcceptance
	interWatermark          map[string]uint64
	interRows               map[string]map[string]storage.InteractionRecord
	interRuns               map[string]map[string]string
	outboxRows              []outboxRow
	outboxBytes             int64
	outboxIDs               map[string]bool
	outboxNextOrdinal       uint64
	outboxNextWM            uint64
	outboxState             outboxStreamState
	outboxCheckpoints       []outboxCheckpoint
	outboxSubs              map[string]map[chan struct{}]bool
	closed                  bool
}

var _ storage.Backend = (*Engine)(nil)

// New constructs a fresh pure in-memory Engine.
func New(opts Options) *Engine {
	bus := opts.EventBus
	if bus == nil {
		bus = eventbus.NewMemBus()
	}
	return &Engine{
		opts:                    opts,
		bus:                     bus,
		wal:                     opts.Journal,
		logs:                    map[string]*logStream{},
		archives:                map[string][]storage.ArchiveSegment{},
		archiveObjects:          map[string]storage.ArchiveObject{},
		archiveObjectsBySession: map[string]map[string]struct{}{},
		pinnedTxIDs:             map[uint64]struct{}{},
		effects:                 map[storage.Key]storage.Effect{},
		effectReceipts:          map[storage.Key]map[string]storage.EffectReceipt{},
		proposals:               map[[2]string]storage.ProposalReceipt{},
		tombstones:              map[string]*storage.SessionTombstone{},
		tombstoneWaiters:        map[string]chan struct{}{},
		confirmedCreations:      map[string]bool{},
		delRequests:             map[string]*storage.DeletionRequest{},
		euTombstones:            map[[2]string]*storage.EndUserTombstone{},
		sessions:                map[string]*storage.SessionRecord{},
		artifacts:               map[string]*storage.ArtifactMeta{},
		snapshots:               map[string]memSnapshotRow{},
		nodes:                   map[nodeKey]*storage.NodeInfo{},
		nodeGens:                map[nodeKey]uint64{},
		inbox:                   map[nodeKey]*inboxBox{},
		inboxWaiters:            map[nodeKey]*inboxWaiters{},
		queue:                   newMemQueue(),
		janitorQueue:            newMemQueue(),
		inputState:              map[string]storage.InputIndexState{},
		inputRows:               map[string][]storage.InputAcceptance{},
		interWatermark:          map[string]uint64{},
		interRows:               map[string]map[string]storage.InteractionRecord{},
		interRuns:               map[string]map[string]string{},
		outboxIDs:               map[string]bool{},
		outboxState:             newOutboxStreamState(),
		outboxSubs:              map[string]map[chan struct{}]bool{},
	}
}

func (e *Engine) notify(topic eventbus.Topic, key string) {
	if e.bus != nil {
		_ = e.bus.Publish(context.Background(), topic, key)
	}
}

func (e *Engine) now() time.Time { return e.opts.now() }

const (
	fnvOffset64 = 14695981039346656037
	fnvPrime64  = 1099511628211
)

func sessionShard(sid string) uint8 {
	var h uint64 = fnvOffset64
	for i := 0; i < len(sid); i++ {
		h ^= uint64(sid[i])
		h *= fnvPrime64
	}
	return uint8(h & 0xff)
}

type heldShardLockKey struct {
	e     *Engine
	shard uint8
}

// lockSessionCtx acquires the fixed shard lock for sid once per call chain so
// nested callbacks (including hash-colliding session IDs) cannot self-deadlock.
func (e *Engine) lockSessionCtx(ctx context.Context, sid string) (context.Context, func()) {
	shard := sessionShard(sid)
	key := heldShardLockKey{e: e, shard: shard}
	if ctx != nil && ctx.Value(key) != nil {
		return ctx, func() {}
	}
	m := &e.sessionShards[shard]
	m.Lock()
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, key, true), m.Unlock
}

func (e *Engine) allocTxIDLocked() uint64 {
	e.nextTxID++
	return e.nextTxID
}

// HoldOutboxWatermark pins the current transaction watermark so concurrent
// commits cannot advance SafeThroughSeq past the pinned transaction boundary
// until release is invoked (isomorphic to PostgreSQL pg_snapshot_xmin).
func (e *Engine) HoldOutboxWatermark() (release func()) {
	e.mu.Lock()
	pin := e.allocTxIDLocked()
	e.pinnedTxIDs[pin] = struct{}{}
	e.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			e.mu.Lock()
			delete(e.pinnedTxIDs, pin)
			e.mu.Unlock()
		})
	}
}

func (e *Engine) safeTxWatermarkLocked() uint64 {
	if len(e.pinnedTxIDs) == 0 {
		return e.nextTxID + 1
	}
	var minPin uint64
	for id := range e.pinnedTxIDs {
		if minPin == 0 || id < minPin {
			minPin = id
		}
	}
	return minPin
}

func (e *Engine) safeArchiveThroughSeqLocked(sessionID string) uint64 {
	var headSeq uint64
	s := e.logs[sessionID]
	if s != nil && len(s.events) > 0 {
		headSeq = s.baseSeq + uint64(len(s.events))
	}
	if segs := e.archives[sessionID]; len(segs) > 0 {
		headSeq = max(headSeq, segs[len(segs)-1].ToSeq)
	}
	if len(e.pinnedTxIDs) == 0 {
		return headSeq
	}
	safeXmin := e.safeTxWatermarkLocked()
	var minUnsafeSeq uint64
	if s != nil {
		for i, ev := range s.events {
			if i < len(s.txIDs) && s.txIDs[i] >= safeXmin {
				seq := ev.GetSeq()
				if seq > 0 && (minUnsafeSeq == 0 || seq < minUnsafeSeq) {
					minUnsafeSeq = seq
				}
			}
		}
	}
	for _, row := range e.outboxRows {
		if row.SessionID == sessionID && row.Seq > 0 && row.txID >= safeXmin {
			if minUnsafeSeq == 0 || row.Seq < minUnsafeSeq {
				minUnsafeSeq = row.Seq
			}
		}
	}
	if minUnsafeSeq > 0 {
		return minUnsafeSeq - 1
	}
	return headSeq
}

func (e *Engine) putArchiveObjectLocked(obj storage.ArchiveObject) {
	if old, ok := e.archiveObjects[obj.BlobKey]; ok && old.SessionID != obj.SessionID {
		if m := e.archiveObjectsBySession[old.SessionID]; m != nil {
			delete(m, obj.BlobKey)
			if len(m) == 0 {
				delete(e.archiveObjectsBySession, old.SessionID)
			}
		}
	}
	e.archiveObjects[obj.BlobKey] = obj
	if e.archiveObjectsBySession[obj.SessionID] == nil {
		e.archiveObjectsBySession[obj.SessionID] = map[string]struct{}{}
	}
	e.archiveObjectsBySession[obj.SessionID][obj.BlobKey] = struct{}{}
}

func (e *Engine) deleteArchiveObjectLocked(blobKey string) {
	old, ok := e.archiveObjects[blobKey]
	if !ok {
		return
	}
	delete(e.archiveObjects, blobKey)
	if m := e.archiveObjectsBySession[old.SessionID]; m != nil {
		delete(m, blobKey)
		if len(m) == 0 {
			delete(e.archiveObjectsBySession, old.SessionID)
		}
	}
}

// Close stops the engine and closes any attached persistence journal.
func (e *Engine) Close(_ context.Context) error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed = true
	w := e.wal
	e.mu.Unlock()
	if w != nil {
		return w.Close()
	}
	return nil
}

// LastCompactError returns the most recent compaction error, or nil when healthy.
func (e *Engine) LastCompactError() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.compactErr
}

// AttachJournal binds an optional persistence journal to this Engine (typically
// called by a durable wrapper after replaying snapshot and WAL frames).
func (e *Engine) AttachJournal(j Journal) {
	e.mu.Lock()
	e.wal = j
	e.mu.Unlock()
}

type engineHealth struct{ e *Engine }

func (h engineHealth) CheckHealth(context.Context, map[spi.Role]bool) storage.HealthReport {
	h.e.mu.Lock()
	closed := h.e.closed
	w := h.e.wal
	h.e.mu.Unlock()
	if closed {
		return storage.HealthReport{Ready: false, Err: storage.ErrUnavailable}
	}
	if w != nil {
		if err := w.Err(); err != nil {
			return storage.HealthReport{Ready: false, Err: err}
		}
	}
	return storage.HealthReport{Ready: true}
}

func (e *Engine) Health() storage.HealthChecker { return engineHealth{e: e} }
func (e *Engine) IsUnavailable(err error) bool  { return errors.Is(err, storage.ErrUnavailable) }

// CoreStores returns the canonical flat store contract backed by this Engine.
func (e *Engine) CoreStores() storage.CoreStores {
	return storage.CoreStores{
		Log:           eventLog{e},
		Queue:         workQueue{e: e, janitor: false},
		Deletions:     deletionStore{e},
		Outbox:        outboxStore{e},
		Effects:       effectBackend{e},
		SessionTx:     sessionTx{e: e},
		Index:         sessionIndex{e},
		ArtifactMeta:  artifactMetaStore{e},
		Nodes:         nodeDirectory{e},
		Inbox:         nodeInbox{e},
		InputIndex:    inputIndexStore{e},
		Interactions:  interactionIndexStore{e},
		Snapshots:     snapshotStore{e},
		JanitorQueue:  workQueue{e: e, janitor: true},
		Archives:      archiveStore{e},
		EventBus:      e.bus,
		IsUnavailable: e.IsUnavailable,
	}
}

func (e *Engine) persistLocked(op walOp, payload any) error {
	if err := errIfClosed(e.closed); err != nil {
		return err
	}
	if e.wal == nil {
		return nil
	}
	raw, err := encodeWALPayload(payload)
	if err != nil {
		return err
	}
	return e.wal.Append(uint8(op), raw)
}

type pendingCompaction struct {
	e      *Engine
	wal    Journal
	lsn    uint64
	state  *snapshotStateJSON
	preErr error
}

func (c pendingCompaction) run() {
	if c.wal == nil {
		return
	}
	err := c.preErr
	if err == nil {
		raw, merr := json.Marshal(c.state)
		if merr != nil {
			err = merr
		} else {
			err = c.wal.Compact(c.lsn, raw)
		}
	}
	c.e.mu.Lock()
	c.e.compactInFlight = false
	if err != nil {
		c.e.compactErr = err
		c.e.compactFailures++
		step := uint64(64) << min(c.e.compactFailures-1, 6)
		c.e.compactBackoffLSN = c.wal.CurrentLSN() + step
	} else {
		c.e.compactErr = nil
		c.e.compactFailures = 0
		c.e.compactBackoffLSN = 0
	}
	onErr := c.e.opts.OnCompactError
	logger := c.e.opts.Logger
	c.e.mu.Unlock()
	if err != nil {
		if logger != nil {
			logger.Error("memstore journal compact failed", "err_code", "storage_compact_failed")
		}
		if onErr != nil {
			onErr(err)
		}
	}
}

// prepareCompactLocked captures a detached in-memory snapshot struct under e.mu
// when WAL compaction is due. Callers must invoke run() after releasing e.mu so
// JSON marshaling and disk compaction never hold e.mu.
func (e *Engine) prepareCompactLocked() pendingCompaction {
	if e.wal == nil || e.compactInFlight || !e.wal.ShouldCompact() {
		return pendingCompaction{}
	}
	lsn := e.wal.CurrentLSN()
	if e.compactBackoffLSN > 0 && lsn < e.compactBackoffLSN {
		return pendingCompaction{}
	}
	st, err := e.exportSnapshotLocked()
	e.compactInFlight = true
	if err != nil {
		return pendingCompaction{e: e, wal: e.wal, lsn: lsn, preErr: err}
	}
	return pendingCompaction{e: e, wal: e.wal, lsn: lsn, state: &st}
}

func (e *Engine) blockedLocked(scope storage.Scope) bool {
	if _, ok := e.tombstones[scope.SessionID]; ok {
		return true
	}
	bl, eu := scope.BusinessLine, scope.EndUser
	if eu == "" {
		bl, eu = e.resolveOwnerLocked(scope.SessionID)
	}
	if eu != "" {
		if _, ok := e.euTombstones[[2]string{bl, eu}]; ok {
			return true
		}
	}
	return false
}

func (e *Engine) resolveOwnerLocked(sid string) (bl, eu string) {
	if rec := e.sessions[sid]; rec != nil && rec.EndUser != "" {
		return rec.BusinessLine, rec.EndUser
	}
	if s := e.logs[sid]; s != nil && s.baseSeq == 0 && len(s.events) > 0 {
		if c := s.events[0].GetSessionCreated(); c != nil {
			return c.GetBusinessLine(), c.GetEndUser()
		}
	}
	if snap, ok := e.snapshots[sid]; ok {
		if dec, err := v1.UnmarshalSnapshot(snap.data); err == nil && dec.GetCreated() != nil {
			return dec.GetCreated().GetBusinessLine(), dec.GetCreated().GetEndUser()
		}
	}
	return "", ""
}

func (e *Engine) streamLocked(sid string) *logStream {
	s := e.logs[sid]
	if s == nil {
		s = &logStream{changed: make(chan struct{})}
		e.logs[sid] = s
	}
	return s
}

func (e *Engine) notifyOutboxLinesLocked(lines map[string]bool) {
	for bl := range lines {
		for ch := range e.outboxSubs[bl] {
			select {
			case ch <- struct{}{}:
			default:
			}
		}
	}
}

func (e *Engine) validateEnvelopesLocked(scope storage.Scope, expectedSeq uint64, count int, envelopes []storage.OutboxEnvelope) error {
	if err := scope.Validate(); err != nil {
		return err
	}
	if count <= 0 {
		return fmt.Errorf("%w: empty append", storage.ErrInvalid)
	}
	seen := make(map[string]bool, len(envelopes))
	for _, env := range envelopes {
		if err := storage.ValidateOutboxEnvelope(env); err != nil {
			return fmt.Errorf("%w: %w", storage.ErrInvalid, err)
		}
		if env.SessionID != scope.SessionID || env.Kind == storage.OutboxSessionDeleted ||
			env.Seq <= expectedSeq || env.Seq-expectedSeq > uint64(count) {
			return fmt.Errorf("%w: envelope outside event batch", storage.ErrInvalid)
		}
		if seen[env.EnvelopeID] || e.outboxIDs[env.EnvelopeID] {
			return fmt.Errorf("%w: duplicate outbox envelope", storage.ErrConflict)
		}
		seen[env.EnvelopeID] = true
	}
	return nil
}

func (e *Engine) appendOutboxLocked(envelopes []storage.OutboxEnvelope, txID uint64) map[string]bool {
	if len(envelopes) == 0 {
		return nil
	}
	e.outboxNextWM++
	lines := make(map[string]bool, len(envelopes))
	for _, env := range envelopes {
		e.outboxIDs[env.EnvelopeID] = true
		e.outboxNextOrdinal++
		sz := outboxEnvelopeBytes(env)
		e.outboxRows = append(e.outboxRows, outboxRow{
			OutboxEnvelope: env,
			ordinal:        e.outboxNextOrdinal,
			watermark:      e.outboxNextWM,
			txID:           txID,
			sizeBytes:      sz,
		})
		e.outboxBytes += sz
		lines[env.BusinessLine] = true
	}
	return lines
}

func (e *Engine) interactionApplierLocked(sid string) storage.InteractionApplier {
	return storage.InteractionApplier{
		BindRun: func(execID, runID string) {
			if e.interRuns[sid] == nil {
				e.interRuns[sid] = map[string]string{}
			}
			e.interRuns[sid][execID] = runID
		},
		Open: func(row storage.InteractionRecord) {
			row.SourceExecID = e.interRuns[sid][row.ExecID]
			if row.SourceExecID == "" {
				row.SourceExecID = row.ExecID
			}
			row.ResponderScope = slices.Clone(row.ResponderScope)
			if e.interRows[sid] == nil {
				e.interRows[sid] = map[string]storage.InteractionRecord{}
			}
			if _, exists := e.interRows[sid][row.ID]; !exists {
				e.interRows[sid][row.ID] = row
			}
		},
		Settle: func(id, responseID, digest string, seq uint64, consume bool) {
			rows := e.interRows[sid]
			if rows == nil {
				return
			}
			row, ok := rows[id]
			if !ok {
				return
			}
			if consume {
				if row.RespondedSeq == 0 {
					row.RespondedSeq = seq
					row.ResponseID = responseID
					row.ResponseDigest = digest
					rows[id] = row
				}
				return
			}
			if row.InvalidatedSeq == 0 {
				row.InvalidatedSeq = seq
				rows[id] = row
			}
		},
		Invalidate: func(runID, kind string, seq uint64) {
			rows := e.interRows[sid]
			for id, row := range rows {
				if row.InvalidatedSeq != 0 {
					continue
				}
				if runID != "" && row.SourceExecID != runID {
					continue
				}
				if kind != "" && row.Kind != kind {
					continue
				}
				row.InvalidatedSeq = seq
				rows[id] = row
			}
		},
	}
}

func (e *Engine) indexAppendLocked(sid string, expectedSeq uint64, events []*v1.Event) {
	// Input index update (idempotent prefix skip).
	inSt := e.inputState[sid]
	if inSt.IndexedThroughSeq == expectedSeq {
		if nextSt, rows, err := storage.ApplyInputPage(inSt, sid, expectedSeq, events); err == nil {
			e.inputState[sid] = nextSt
			if len(rows) > 0 {
				e.inputRows[sid] = append(e.inputRows[sid], rows...)
			}
		}
	}
	// Interaction index update.
	wm := e.interWatermark[sid]
	if wm == expectedSeq {
		if nextWM, err := storage.ApplyInteractionPage(e.interactionApplierLocked(sid), wm, sid, expectedSeq, events); err == nil {
			e.interWatermark[sid] = nextWM
		}
	}
}

// cloneMap shallow-copies a map when non-empty.
func cloneMap[K comparable, V any](src map[K]V) map[K]V {
	if len(src) == 0 {
		return nil
	}
	return maps.Clone(src)
}

func errIfClosed(closed bool) error {
	if closed {
		return storage.ErrUnavailable
	}
	return nil
}
