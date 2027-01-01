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
	"fmt"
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

// Journal receives serialized WAL frames from Engine mutations and triggers
// periodic snapshot compaction. Nil disables persistence (pure in-memory mode).
type Journal interface {
	Append(op uint8, payload []byte) error
	MaybeCompact(exportSnapshot func() ([]byte, error)) error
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
	changed chan struct{}
}

type outboxRow struct {
	storage.OutboxEnvelope
	ordinal   uint64
	watermark uint64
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
	items []*queueItem
	next  uint64
	ready chan struct{}
}

func newMemQueue() *memQueue {
	return &memQueue{ready: make(chan struct{}, 1)}
}

func (q *memQueue) find(id string) (int, *queueItem) {
	for i, it := range q.items {
		if it.sessionID == id {
			return i, it
		}
	}
	return -1, nil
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
// Lock ordering: per-session lock (sessionMu[sid]) -> engine state lock (mu).
// Per-session locks never acquire another session's lock, eliminating deadlocks
// while guaranteeing atomic tombstone serialization and cross-session concurrency.
type Engine struct {
	opts Options
	bus  eventbus.Bus
	wal  Journal

	// sessionMu serializes per-session Transact callbacks without blocking other sessions.
	sessionMuLock sync.Mutex
	sessionMus    map[string]*sync.Mutex

	// mu protects all in-memory maps and slices.
	mu                 sync.Mutex
	logs               map[string]*logStream
	archives           map[string]storage.ArchiveManifest
	archiveObjects     map[string]storage.ArchiveObject
	effects            map[storage.Key]storage.Effect
	effectReceipts     map[storage.Key]map[string]storage.EffectReceipt
	proposals          map[[2]string]storage.ProposalReceipt
	tombstones         map[string]*storage.SessionTombstone
	tombstoneWaiters   map[string]chan struct{}
	confirmedCreations map[string]bool
	delRequests        map[string]*storage.DeletionRequest
	euTombstones       map[[2]string]*storage.EndUserTombstone
	sessions           map[string]*storage.SessionRecord
	artifacts          map[string]*storage.ArtifactMeta
	snapshots          map[string]memSnapshotRow
	nodes              map[nodeKey]*storage.NodeInfo
	nodeGens           map[nodeKey]uint64
	inbox              map[nodeKey]*inboxBox
	inboxWaiters       map[nodeKey]*inboxWaiters
	queue              *memQueue
	janitorQueue       *memQueue
	inputState         map[string]storage.InputIndexState
	inputRows          map[string][]storage.InputAcceptance
	interWatermark     map[string]uint64
	interRows          map[string]map[string]storage.InteractionRecord
	interRuns          map[string]map[string]string
	outboxRows         []outboxRow
	outboxIDs          map[string]bool
	outboxNextOrdinal  uint64
	outboxNextWM       uint64
	outboxState        outboxStreamState
	outboxCheckpoints  []outboxCheckpoint
	outboxSubs         map[string]map[chan struct{}]bool
	closed             bool
}

var _ storage.Backend = (*Engine)(nil)

// New constructs a fresh pure in-memory Engine.
func New(opts Options) *Engine {
	bus := opts.EventBus
	if bus == nil {
		bus = eventbus.NewMemBus()
	}
	return &Engine{
		opts:               opts,
		bus:                bus,
		wal:                opts.Journal,
		sessionMus:         map[string]*sync.Mutex{},
		logs:               map[string]*logStream{},
		archives:           map[string]storage.ArchiveManifest{},
		archiveObjects:     map[string]storage.ArchiveObject{},
		effects:            map[storage.Key]storage.Effect{},
		effectReceipts:     map[storage.Key]map[string]storage.EffectReceipt{},
		proposals:          map[[2]string]storage.ProposalReceipt{},
		tombstones:         map[string]*storage.SessionTombstone{},
		tombstoneWaiters:   map[string]chan struct{}{},
		confirmedCreations: map[string]bool{},
		delRequests:        map[string]*storage.DeletionRequest{},
		euTombstones:       map[[2]string]*storage.EndUserTombstone{},
		sessions:           map[string]*storage.SessionRecord{},
		artifacts:          map[string]*storage.ArtifactMeta{},
		snapshots:          map[string]memSnapshotRow{},
		nodes:              map[nodeKey]*storage.NodeInfo{},
		nodeGens:           map[nodeKey]uint64{},
		inbox:              map[nodeKey]*inboxBox{},
		inboxWaiters:       map[nodeKey]*inboxWaiters{},
		queue:              newMemQueue(),
		janitorQueue:       newMemQueue(),
		inputState:         map[string]storage.InputIndexState{},
		inputRows:          map[string][]storage.InputAcceptance{},
		interWatermark:     map[string]uint64{},
		interRows:          map[string]map[string]storage.InteractionRecord{},
		interRuns:          map[string]map[string]string{},
		outboxIDs:          map[string]bool{},
		outboxState:        newOutboxStreamState(),
		outboxSubs:         map[string]map[chan struct{}]bool{},
	}
}

func (e *Engine) notify(topic eventbus.Topic, key string) {
	if e.bus != nil {
		_ = e.bus.Publish(context.Background(), topic, key)
	}
}

func (e *Engine) now() time.Time { return e.opts.now() }

type heldSessionLockKey struct {
	e   *Engine
	sid string
}

func (e *Engine) lockSession(sid string) func() {
	e.sessionMuLock.Lock()
	m := e.sessionMus[sid]
	if m == nil {
		m = &sync.Mutex{}
		e.sessionMus[sid] = m
	}
	e.sessionMuLock.Unlock()
	m.Lock()
	return m.Unlock
}

// lockSessionCtx acquires the per-session lock once per call chain so nested
// fault-injection wrappers calling back into the same engine with txCtx do not deadlock.
func (e *Engine) lockSessionCtx(ctx context.Context, sid string) (context.Context, func()) {
	key := heldSessionLockKey{e: e, sid: sid}
	if ctx != nil && ctx.Value(key) != nil {
		return ctx, func() {}
	}
	unlock := e.lockSession(sid)
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, key, true), unlock
}

func (e *Engine) Close() error {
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

// AttachJournal binds an optional persistence journal to this Engine (typically
// called by a durable wrapper after replaying snapshot and WAL frames).
func (e *Engine) AttachJournal(j Journal) {
	e.mu.Lock()
	e.wal = j
	e.mu.Unlock()
}

func (e *Engine) Health() storage.HealthChecker { return storage.StaticHealth{} }
func (e *Engine) EventBus() eventbus.Bus        { return e.bus }
func (e *Engine) IsUnavailable(error) bool      { return false }

// CoreStores returns the canonical flat store contract backed by this Engine.
func (e *Engine) CoreStores() storage.CoreStores {
	return storage.CoreStores{
		Log:          eventLog{e},
		Waking:       wakingLog{e},
		Queue:        workQueue{e: e, janitor: false},
		Deletions:    deletionStore{e},
		Outbox:       outboxStore{e},
		Effects:      effectBackend{e},
		SessionTx:    sessionTx{e: e},
		Index:        sessionIndex{e},
		ArtifactMeta: artifactMetaStore{e},
		Nodes:        nodeDirectory{e},
		Inbox:        nodeInbox{e},
		InputIndex:   inputIndexStore{e},
		Interactions: interactionIndexStore{e},
		Snapshots:    snapshotStore{e},
		JanitorQueue: workQueue{e: e, janitor: true},
		Archives:     archiveStore{e},
	}
}

func (e *Engine) persistLocked(op walOp, payload any) error {
	if e.wal == nil {
		return nil
	}
	raw, err := encodeWALPayload(payload)
	if err != nil {
		return err
	}
	return e.wal.Append(uint8(op), raw)
}

func (e *Engine) maybeCompactLocked() {
	if e.wal != nil {
		_ = e.wal.MaybeCompact(e.exportSnapshotBytesLocked)
	}
}

func (e *Engine) blockedLocked(scope storage.Scope) bool {
	if _, ok := e.tombstones[scope.SessionID]; ok {
		return true
	}
	if scope.EndUser != "" {
		if _, ok := e.euTombstones[[2]string{scope.BusinessLine, scope.EndUser}]; ok {
			return true
		}
		return false
	}
	if rec := e.sessions[scope.SessionID]; rec != nil {
		if _, ok := e.euTombstones[[2]string{rec.BusinessLine, rec.EndUser}]; ok {
			return true
		}
	}
	if s := e.logs[scope.SessionID]; s != nil && s.baseSeq == 0 && len(s.events) > 0 {
		if c := s.events[0].GetSessionCreated(); c != nil {
			if _, ok := e.euTombstones[[2]string{c.GetBusinessLine(), c.GetEndUser()}]; ok {
				return true
			}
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

func (e *Engine) appendOutboxLocked(envelopes []storage.OutboxEnvelope) map[string]bool {
	if len(envelopes) == 0 {
		return nil
	}
	e.outboxNextWM++
	lines := make(map[string]bool, len(envelopes))
	for _, env := range envelopes {
		e.outboxIDs[env.EnvelopeID] = true
		e.outboxNextOrdinal++
		e.outboxRows = append(e.outboxRows, outboxRow{
			OutboxEnvelope: env,
			ordinal:        e.outboxNextOrdinal,
			watermark:      e.outboxNextWM,
		})
		lines[env.BusinessLine] = true
	}
	return lines
}

type engineInteractionChanges struct {
	e   *Engine
	sid string
}

func (c engineInteractionChanges) BindRun(execID, runID string) {
	if c.e.interRuns[c.sid] == nil {
		c.e.interRuns[c.sid] = map[string]string{}
	}
	c.e.interRuns[c.sid][execID] = runID
}

func (c engineInteractionChanges) Open(row storage.InteractionRecord) {
	row.SourceExecID = c.e.interRuns[c.sid][row.ExecID]
	if row.SourceExecID == "" {
		row.SourceExecID = row.ExecID
	}
	row.ResponderScope = slices.Clone(row.ResponderScope)
	if c.e.interRows[c.sid] == nil {
		c.e.interRows[c.sid] = map[string]storage.InteractionRecord{}
	}
	if _, exists := c.e.interRows[c.sid][row.ID]; !exists {
		c.e.interRows[c.sid][row.ID] = row
	}
}

func (c engineInteractionChanges) Settle(id, responseID, digest string, seq uint64, consume bool) {
	rows := c.e.interRows[c.sid]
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
}

func (c engineInteractionChanges) Invalidate(runID, kind string, seq uint64) {
	rows := c.e.interRows[c.sid]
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
}

func (e *Engine) indexAppendLocked(sid string, expectedSeq uint64, events []*v1.Event) {
	// Input index update (idempotent prefix skip).
	inSt := e.inputState[sid]
	if inSt.IndexedThroughSeq == expectedSeq {
		var rows []storage.InputAcceptance
		for i, ev := range events {
			var hit *storage.InputAcceptance
			inSt, hit = storage.ExtractInputAcceptance(inSt, sid, expectedSeq+uint64(i)+1, ev)
			if hit != nil {
				rows = append(rows, *hit)
			}
		}
		e.inputState[sid] = inSt
		if len(rows) > 0 {
			e.inputRows[sid] = append(e.inputRows[sid], rows...)
		}
	}
	// Interaction index update.
	wm := e.interWatermark[sid]
	if wm == expectedSeq {
		changes := engineInteractionChanges{e: e, sid: sid}
		for i, ev := range events {
			storage.ApplyInteractionEvent(changes, expectedSeq+uint64(i)+1, ev)
		}
		e.interWatermark[sid] = expectedSeq + uint64(len(events))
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

// errCodeUnused keeps spi import referenced when extended.
var _ = spi.RoleGateway
