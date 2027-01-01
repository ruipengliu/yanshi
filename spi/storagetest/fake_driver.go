package storagetest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/eventbus"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// FakeProvider is an in-memory fixture for testing an external provider with
// only spi and api dependencies. It does not provide production isolation.
type FakeProvider struct {
	mu             sync.Mutex
	MigrationsRun  int
	EpochRotations int
	LastBackend    *FakeBackend
	ForceUnhealthy atomic.Bool
}

// NewFakeProvider creates a standalone non-PG reference StorageProvider.
func NewFakeProvider() *FakeProvider { return &FakeProvider{} }

func (p *FakeProvider) Open(_ context.Context, _ spi.RawConfig, opts storage.OpenOptions) (storage.Backend, error) {
	b := newFakeBackend(p, opts)
	p.mu.Lock()
	p.LastBackend = b
	p.mu.Unlock()
	return b, nil
}

func (p *FakeProvider) Migrate(_ context.Context, _ spi.RawConfig, _ storage.OpenOptions, out io.Writer) error {
	p.mu.Lock()
	p.MigrationsRun++
	n := p.MigrationsRun
	p.mu.Unlock()
	if out != nil {
		_, _ = fmt.Fprintf(out, "fake-nonpg migrated (run %d)\n", n)
	}
	return nil
}

func (p *FakeProvider) RotateOutboxEpoch(ctx context.Context, _ spi.RawConfig, _ storage.OpenOptions, out io.Writer) error {
	p.mu.Lock()
	p.EpochRotations++
	b := p.LastBackend
	p.mu.Unlock()
	if b != nil {
		if err := b.RotateEpoch(ctx); err != nil {
			return err
		}
	}
	if out != nil {
		_, _ = fmt.Fprintln(out, "fake-nonpg outbox epoch rotated")
	}
	return nil
}

// FakeBackend is the runtime backend opened by FakeProvider.
type FakeBackend struct {
	provider *FakeProvider
	nowFn    func() time.Time
	bus      eventbus.Bus

	mu                 sync.Mutex
	sessionMu          map[string]*sync.Mutex
	logs               map[string][]*v1.Event
	logWaiters         map[string][]chan struct{}
	queue              map[string]*fakeQueueItem
	nextSeq            uint64
	nextToken          uint64
	deletedSess        map[string]bool
	deletedEU          map[string]bool
	outbox             []fakeOutboxRow
	outboxEpoch        int64
	outboxRowID        int64
	effects            map[storage.Key]storage.Effect
	effectReceipts     map[storage.Key]map[string]storage.EffectReceipt
	proposals          map[string]storage.ProposalReceipt
	nodes              map[[2]string]*storage.NodeInfo
	nodeGens           map[[2]string]uint64
	inbox              map[[2]string][]*v1.InboxItem
	inboxVers          map[[2]string]uint64
	inboxWaiters       map[[2]string][]chan struct{}
	sessions           map[string]storage.SessionRecord
	artifacts          map[string]storage.ArtifactMeta
	snapshots          map[string]*v1.SessionSnapshot
	tombstones         map[string]storage.SessionTombstone
	confirmedCreations map[string]bool
	delRequests        map[string]storage.DeletionRequest
	euTombstones       map[string]storage.EndUserTombstone
	janitorQueue       *fakeQueue
	inputState         map[string]storage.InputIndexState
	inputRows          map[string][]storage.InputAcceptance
	interWatermark     map[string]uint64
	interRows          map[string]map[string]storage.InteractionRecord
	interRuns          map[string]map[string]string
}

type fakeQueueItem struct {
	sessionID  string
	class      storage.WorkClass
	userTag    storage.UserTag
	enqueuedAt time.Time
	order      uint64
	parkedAt   time.Time
	leased     bool
	holder     string
	token      uint64
	expires    time.Time
	dirty      bool
}

type fakeOutboxRow struct {
	rowID    int64
	envelope storage.OutboxEnvelope
}

func newFakeBackend(p *FakeProvider, opts storage.OpenOptions) *FakeBackend {
	bus := opts.EventBus
	if bus == nil {
		bus = eventbus.NewMemBus()
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &FakeBackend{
		provider:           p,
		nowFn:              nowFn,
		bus:                bus,
		sessionMu:          make(map[string]*sync.Mutex),
		logs:               make(map[string][]*v1.Event),
		logWaiters:         make(map[string][]chan struct{}),
		queue:              make(map[string]*fakeQueueItem),
		deletedSess:        make(map[string]bool),
		deletedEU:          make(map[string]bool),
		outboxEpoch:        1,
		effects:            make(map[storage.Key]storage.Effect),
		effectReceipts:     make(map[storage.Key]map[string]storage.EffectReceipt),
		proposals:          make(map[string]storage.ProposalReceipt),
		nodes:              make(map[[2]string]*storage.NodeInfo),
		nodeGens:           make(map[[2]string]uint64),
		inbox:              make(map[[2]string][]*v1.InboxItem),
		inboxVers:          make(map[[2]string]uint64),
		inboxWaiters:       make(map[[2]string][]chan struct{}),
		sessions:           make(map[string]storage.SessionRecord),
		artifacts:          make(map[string]storage.ArtifactMeta),
		snapshots:          make(map[string]*v1.SessionSnapshot),
		tombstones:         make(map[string]storage.SessionTombstone),
		confirmedCreations: make(map[string]bool),
		delRequests:        make(map[string]storage.DeletionRequest),
		euTombstones:       make(map[string]storage.EndUserTombstone),
		janitorQueue:       newFakeQueue(nowFn),
		inputState:         make(map[string]storage.InputIndexState),
		inputRows:          make(map[string][]storage.InputAcceptance),
		interWatermark:     make(map[string]uint64),
		interRows:          make(map[string]map[string]storage.InteractionRecord),
		interRuns:          make(map[string]map[string]string),
	}
}

func (b *FakeBackend) Close() error                  { return nil }
func (b *FakeBackend) Health() storage.HealthChecker { return b }
func (b *FakeBackend) EventBus() eventbus.Bus        { return b.bus }
func (b *FakeBackend) IsUnavailable(err error) bool  { return errors.Is(err, storage.ErrUnavailable) }

func (b *FakeBackend) CheckHealth(_ context.Context, _ map[spi.Role]bool) storage.HealthReport {
	if b.provider != nil && b.provider.ForceUnhealthy.Load() {
		return storage.HealthReport{Ready: false, Err: storage.ErrUnavailable}
	}
	return storage.HealthReport{Ready: true}
}

func (b *FakeBackend) CoreStores() storage.CoreStores {
	return storage.CoreStores{
		Log:          b,
		Waking:       b,
		Queue:        b,
		Deletions:    b,
		Outbox:       fakeOutbox{b},
		Effects:      fakeEffectBackend{b},
		Proposals:    fakeProposalStore{b},
		SessionTx:    b,
		Index:        fakeSessionIndex{b},
		ArtifactMeta: fakeArtifactMeta{b},
		Nodes:        fakeNodeDir{b},
		Inbox:        fakeNodeInbox{b},
		InputIndex:   fakeInputIndex{b},
		Interactions: fakeInteractionIndex{b},
		Snapshots:    fakeSnapshots{b},
		JanitorQueue: b.janitorQueue,
	}
}

// EventCount returns total persisted events for a session (test helper).
func (b *FakeBackend) EventCount(sessionID string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.logs[sessionID])
}

func (b *FakeBackend) euKey(bl, eu string) string { return bl + "\x00" + eu }

func (b *FakeBackend) checkWriteLocked(scope storage.Scope) error {
	if err := scope.Validate(); err != nil {
		return err
	}
	if b.deletedSess[scope.SessionID] {
		return storage.ErrGone
	}
	if scope.EndUser != "" && b.deletedEU[b.euKey(scope.BusinessLine, scope.EndUser)] {
		return storage.ErrGone
	}
	return nil
}

func (b *FakeBackend) appendLocked(scope storage.Scope, expectedSeq uint64, envelopes []storage.OutboxEnvelope, events []*v1.Event) (uint64, error) {
	if err := b.checkWriteLocked(scope); err != nil {
		return 0, err
	}
	if len(events) == 0 {
		return 0, storage.ErrInvalid
	}
	cur := b.logs[scope.SessionID]
	if uint64(len(cur)) != expectedSeq {
		return 0, storage.ErrConflict
	}
	seq := expectedSeq
	for _, ev := range events {
		seq++
		ev.SessionId = scope.SessionID
		ev.Seq = seq
		cur = append(cur, ev)
	}
	b.logs[scope.SessionID] = cur
	if expectedSeq <= b.inputState[scope.SessionID].IndexedThroughSeq {
		_ = b.indexInputLocked(scope.SessionID, expectedSeq, events)
	}
	if expectedSeq <= b.interWatermark[scope.SessionID] {
		_ = b.indexInteractionsLocked(scope.SessionID, expectedSeq, events)
	}
	for _, env := range envelopes {
		b.outboxRowID++
		b.outbox = append(b.outbox, fakeOutboxRow{rowID: b.outboxRowID, envelope: env})
	}
	for _, ch := range b.logWaiters[scope.SessionID] {
		close(ch)
	}
	delete(b.logWaiters, scope.SessionID)
	return seq, nil
}

func (b *FakeBackend) Append(ctx context.Context, scope storage.Scope, expectedSeq uint64, envelopes []storage.OutboxEnvelope, events ...*v1.Event) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	b.mu.Lock()
	head, err := b.appendLocked(scope, expectedSeq, envelopes, events)
	b.mu.Unlock()
	if err == nil && b.bus != nil {
		_ = b.bus.Publish(ctx, eventbus.TopicEvents, eventbus.EventTopicKey(scope.SessionID))
	}
	return head, err
}

func (b *FakeBackend) Read(ctx context.Context, sessionID string, after uint64, limit int) ([]*v1.Event, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	all := b.logs[sessionID]
	if after >= uint64(len(all)) {
		return nil, nil
	}
	slice := all[after:]
	if limit > 0 && len(slice) > limit {
		slice = slice[:limit]
	}
	out := make([]*v1.Event, len(slice))
	copy(out, slice)
	return out, nil
}

func (b *FakeBackend) Wait(ctx context.Context, sessionID string, after uint64) (uint64, error) {
	for {
		b.mu.Lock()
		head := uint64(len(b.logs[sessionID]))
		if head > after {
			b.mu.Unlock()
			return head, nil
		}
		ch := make(chan struct{})
		b.logWaiters[sessionID] = append(b.logWaiters[sessionID], ch)
		b.mu.Unlock()
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-ch:
		}
	}
}

func (b *FakeBackend) Delete(ctx context.Context, sessionID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.logs, sessionID)
	return nil
}

func (b *FakeBackend) AppendAndEnqueue(ctx context.Context, scope storage.Scope, expectedSeq uint64, wake storage.Wake, envelopes []storage.OutboxEnvelope, events ...*v1.Event) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.checkWriteLocked(scope); err != nil {
		return 0, err
	}
	if uint64(len(b.logs[scope.SessionID])) != expectedSeq {
		return 0, storage.ErrConflict
	}
	now := b.nowFn()
	if wake.MaxReady > 0 {
		ready := 0
		for _, item := range b.queue {
			if item.class == wake.Class && b.isClaimableLocked(item, now) && item.sessionID != scope.SessionID {
				ready++
			}
		}
		if ready >= wake.MaxReady {
			return 0, storage.ErrFull
		}
	}
	if wake.MaxActivePerUser > 0 {
		active := 0
		for _, item := range b.queue {
			if item.class == wake.Class && item.userTag == wake.UserTag && item.sessionID != scope.SessionID {
				active++
			}
		}
		if active >= wake.MaxActivePerUser {
			return 0, storage.ErrFull
		}
	}
	head, err := b.appendLocked(scope, expectedSeq, envelopes, events)
	if err != nil {
		return 0, err
	}
	b.enqueueLocked(scope.SessionID, wake.Class, wake.UserTag, now)
	return head, nil
}

func (b *FakeBackend) isClaimableLocked(item *fakeQueueItem, now time.Time) bool {
	if item.leased && now.Before(item.expires) {
		return false
	}
	if !item.parkedAt.IsZero() && now.Before(item.parkedAt) {
		return false
	}
	return true
}

func (b *FakeBackend) enqueueLocked(sessionID string, class storage.WorkClass, tag storage.UserTag, now time.Time) {
	if item, ok := b.queue[sessionID]; ok {
		item.class = class
		if tag != (storage.UserTag{}) {
			item.userTag = tag
		}
		item.parkedAt = time.Time{}
		if item.leased {
			item.dirty = true
		}
		return
	}
	b.nextSeq++
	b.queue[sessionID] = &fakeQueueItem{
		sessionID:  sessionID,
		class:      class,
		userTag:    tag,
		enqueuedAt: now,
		order:      b.nextSeq,
	}
}

func (b *FakeBackend) Enqueue(ctx context.Context, sessionID string, class storage.WorkClass) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.enqueueLocked(sessionID, class, storage.UserTag{}, b.nowFn())
	return nil
}

func (b *FakeBackend) Claim(ctx context.Context, holder string, ttl time.Duration, pool storage.WorkPool) (*storage.WorkLease, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.nowFn()
	var best *fakeQueueItem
	for _, item := range b.queue {
		if !b.isClaimableLocked(item, now) {
			continue
		}
		if pool.SessionID != "" && item.sessionID != pool.SessionID {
			continue
		}
		if item.class.Priority < pool.MinPriority {
			continue
		}
		if len(pool.BusinessLines) > 0 && !slices.Contains(pool.BusinessLines, item.class.BusinessLine) {
			continue
		}
		if best == nil || item.class.Priority > best.class.Priority ||
			(item.class.Priority == best.class.Priority && item.order < best.order) {
			best = item
		}
	}
	if best == nil {
		return nil, storage.ErrEmpty
	}
	b.nextToken++
	best.leased = true
	best.holder = holder
	best.token = b.nextToken
	best.expires = now.Add(ttl)
	best.dirty = false
	best.parkedAt = time.Time{}
	return &storage.WorkLease{
		SessionID: best.sessionID,
		Class:     best.class,
		Holder:    holder,
		Token:     best.token,
		Expires:   best.expires,
		Waited:    now.Sub(best.enqueuedAt),
	}, nil
}

func (b *FakeBackend) Renew(ctx context.Context, lease *storage.WorkLease, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	item := b.queue[lease.SessionID]
	now := b.nowFn()
	if item == nil || !item.leased || item.token != lease.Token || !now.Before(item.expires) {
		return storage.ErrLeaseLost
	}
	item.expires = now.Add(ttl)
	lease.Expires = item.expires
	return nil
}

func (b *FakeBackend) Park(ctx context.Context, lease *storage.WorkLease, until time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	item := b.queue[lease.SessionID]
	if item == nil || !item.leased || item.token != lease.Token {
		return storage.ErrLeaseLost
	}
	item.leased = false
	item.class = lease.Class
	if item.dirty {
		item.dirty = false
		item.parkedAt = time.Time{}
	} else {
		item.parkedAt = until
	}
	return nil
}

func (b *FakeBackend) Release(ctx context.Context, lease *storage.WorkLease, done bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	item := b.queue[lease.SessionID]
	if item == nil || !item.leased || item.token != lease.Token {
		return storage.ErrLeaseLost
	}
	if done && !item.dirty {
		delete(b.queue, lease.SessionID)
		return nil
	}
	item.leased = false
	item.dirty = false
	item.class = lease.Class
	item.parkedAt = time.Time{}
	return nil
}

func (b *FakeBackend) Remove(ctx context.Context, sessionID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.queue, sessionID)
	return nil
}

func (b *FakeBackend) Depths(ctx context.Context) ([]storage.WorkDepth, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.nowFn()
	byClass := map[storage.WorkClass]*storage.WorkDepth{}
	for _, item := range b.queue {
		if !b.isClaimableLocked(item, now) {
			continue
		}
		d := byClass[item.class]
		if d == nil {
			d = &storage.WorkDepth{Class: item.class}
			byClass[item.class] = d
		}
		d.Ready++
		if w := now.Sub(item.enqueuedAt); w > d.OldestWait {
			d.OldestWait = w
		}
	}
	out := make([]storage.WorkDepth, 0, len(byClass))
	for _, d := range byClass {
		out = append(out, *d)
	}
	return out, nil
}

type fakeOutbox struct{ *FakeBackend }

func (o fakeOutbox) List(ctx context.Context, businessLine string) ([]storage.OutboxEnvelope, error) {
	b := o.FakeBackend
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []storage.OutboxEnvelope
	for _, r := range b.outbox {
		if businessLine == "" || r.envelope.BusinessLine == businessLine {
			out = append(out, r.envelope)
		}
	}
	return out, nil
}

func (o fakeOutbox) Head(ctx context.Context, req storage.OutboxRequest) (string, error) {
	r, err := req.Normalize()
	if err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	b := o.FakeBackend
	b.mu.Lock()
	defer b.mu.Unlock()
	if r.After != "" {
		parts := strings.Split(r.After, ":")
		if len(parts) != 2 {
			return "", storage.ErrCursor
		}
		ep, err1 := strconv.ParseInt(parts[0], 10, 64)
		if err1 != nil {
			return "", storage.ErrCursor
		}
		if ep != b.outboxEpoch {
			return "", storage.ErrEpoch
		}
	}
	return fmt.Sprintf("%d:%d", b.outboxEpoch, b.outboxRowID), nil
}

func (o fakeOutbox) Subscribe(string) (<-chan struct{}, func()) {
	ch := make(chan struct{})
	return ch, func() {}
}

func (o fakeOutbox) Read(ctx context.Context, req storage.OutboxRequest) (storage.OutboxPage, error) {
	r, err := req.Normalize()
	if err != nil {
		return storage.OutboxPage{}, err
	}
	b := o.FakeBackend
	if err := ctx.Err(); err != nil {
		return storage.OutboxPage{}, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	var afterID int64
	if r.After != "" {
		parts := strings.Split(r.After, ":")
		if len(parts) != 2 {
			return storage.OutboxPage{}, storage.ErrCursor
		}
		ep, err1 := strconv.ParseInt(parts[0], 10, 64)
		id, err2 := strconv.ParseInt(parts[1], 10, 64)
		if err1 != nil || err2 != nil {
			return storage.OutboxPage{}, storage.ErrCursor
		}
		if ep != b.outboxEpoch {
			return storage.OutboxPage{}, storage.ErrEpoch
		}
		afterID = id
	}
	events := []storage.OutboxEnvelope{}
	lastID := afterID
	for _, row := range b.outbox {
		if row.rowID <= afterID {
			continue
		}
		if row.envelope.BusinessLine != r.BusinessLine {
			continue
		}
		if len(r.Kinds) > 0 && !slices.Contains(r.Kinds, row.envelope.Kind) {
			continue
		}
		events = append(events, row.envelope)
		lastID = row.rowID
		if len(events) >= r.Limit {
			break
		}
	}
	return storage.OutboxPage{
		Events: events,
		Next:   fmt.Sprintf("%d:%d", b.outboxEpoch, lastID),
	}, nil
}

func (o fakeOutbox) RotateEpoch(ctx context.Context) error {
	return o.FakeBackend.RotateEpoch(ctx)
}

func (o fakeOutbox) DeleteSession(ctx context.Context, sessionID string) error {
	return o.FakeBackend.DeleteSession(ctx, sessionID)
}

func (b *FakeBackend) RotateEpoch(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.outboxEpoch++
	return nil
}

func (b *FakeBackend) DeleteSession(ctx context.Context, sessionID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	kept := b.outbox[:0]
	for _, r := range b.outbox {
		if r.envelope.SessionID == sessionID && r.envelope.Kind != "session_deleted" {
			continue
		}
		kept = append(kept, r)
	}
	b.outbox = kept
	for k := range b.effects {
		if k.SessionID == sessionID {
			delete(b.effects, k)
			delete(b.effectReceipts, k)
		}
	}
	for k := range b.proposals {
		if strings.HasPrefix(k, sessionID+"\x00") {
			delete(b.proposals, k)
		}
	}
	return nil
}

func (b *FakeBackend) effKey(sid, id string) string { return sid + "\x00" + id }

func (b *FakeBackend) sessionLock(sid string) *sync.Mutex {
	b.mu.Lock()
	defer b.mu.Unlock()
	m := b.sessionMu[sid]
	if m == nil {
		m = &sync.Mutex{}
		b.sessionMu[sid] = m
	}
	return m
}

type fakeSessionView struct {
	b     *FakeBackend
	scope storage.Scope
}

func (v fakeSessionView) Scope() storage.Scope { return v.scope }

func (v fakeSessionView) LoadProjection(ctx context.Context, _ bool, skipIfDeleted bool) (storage.LogProjection, error) {
	if skipIfDeleted {
		if gone, err := storage.Blocked(ctx, v.b, v.scope); err != nil {
			return storage.LogProjection{}, err
		} else if gone {
			return storage.LogProjection{Visibility: storage.Visibility{Deleted: true}}, nil
		}
	}
	events, err := v.b.Read(ctx, v.scope.SessionID, 0, 0)
	if err != nil {
		return storage.LogProjection{}, err
	}
	return storage.LogProjection{Events: events}, nil
}

func (v fakeSessionView) SyncProjection(ctx context.Context, afterSeq uint64) (storage.LogProjectionDelta, error) {
	if gone, err := storage.Blocked(ctx, v.b, v.scope); err != nil {
		return storage.LogProjectionDelta{}, err
	} else if gone {
		return storage.LogProjectionDelta{Deleted: true}, nil
	}
	_ = afterSeq
	return storage.LogProjectionDelta{AnchorOK: false}, nil
}

func (v fakeSessionView) ReadEvents(ctx context.Context, after uint64, limit int) ([]*v1.Event, error) {
	return v.b.Read(ctx, v.scope.SessionID, after, limit)
}

func (v fakeSessionView) GetEffect(ctx context.Context, effectID string) (storage.Effect, error) {
	return fakeEffectBackend{v.b}.Get(ctx, storage.Key{SessionID: v.scope.SessionID, EffectID: effectID})
}

func (v fakeSessionView) GetEffectReceipt(ctx context.Context, effectID, receiptID string) (storage.EffectReceipt, bool, error) {
	return fakeEffectBackend{v.b}.GetReceipt(ctx, storage.Key{SessionID: v.scope.SessionID, EffectID: effectID}, receiptID)
}

func (v fakeSessionView) GetProposalReceipt(ctx context.Context, proposalID string) (storage.ProposalReceipt, error) {
	return fakeProposalStore{v.b}.GetProposalReceipt(ctx, v.scope.SessionID, proposalID)
}

func (v fakeSessionView) LookupInteraction(ctx context.Context, interactionID string, throughSeq uint64) (storage.InteractionRecord, error) {
	return fakeInteractionIndex{v.b}.Lookup(ctx, v.scope.SessionID, interactionID, throughSeq)
}

func (v fakeSessionView) Blocked(ctx context.Context) (bool, error) {
	return storage.Blocked(ctx, v.b, v.scope)
}

func (v fakeSessionView) CoversDeletions(storage.TombstoneReader) bool { return false }

type fakeSessionTxSnapshot struct {
	effects        map[storage.Key]storage.Effect
	effectReceipts map[storage.Key]map[string]storage.EffectReceipt
	proposals      map[string]storage.ProposalReceipt
	hasInterWM     bool
	interWM        uint64
	hasInterRows   bool
	interRows      map[string]storage.InteractionRecord
	hasInterRuns   bool
	interRuns      map[string]string
}

func (b *FakeBackend) snapshotSessionLocked(sid string) fakeSessionTxSnapshot {
	snap := fakeSessionTxSnapshot{
		effects:        make(map[storage.Key]storage.Effect),
		effectReceipts: make(map[storage.Key]map[string]storage.EffectReceipt),
		proposals:      make(map[string]storage.ProposalReceipt),
	}
	for k, v := range b.effects {
		if k.SessionID == sid {
			snap.effects[k] = v
		}
	}
	for k, v := range b.effectReceipts {
		if k.SessionID == sid {
			snap.effectReceipts[k] = maps.Clone(v)
		}
	}
	prefix := sid + "\x00"
	for k, v := range b.proposals {
		if strings.HasPrefix(k, prefix) {
			snap.proposals[k] = v
		}
	}
	if wm, ok := b.interWatermark[sid]; ok {
		snap.hasInterWM = true
		snap.interWM = wm
	}
	if rows, ok := b.interRows[sid]; ok {
		snap.hasInterRows = true
		cloned := make(map[string]storage.InteractionRecord, len(rows))
		for k, r := range rows {
			r.ResponderScope = slices.Clone(r.ResponderScope)
			cloned[k] = r
		}
		snap.interRows = cloned
	}
	if runs, ok := b.interRuns[sid]; ok {
		snap.hasInterRuns = true
		snap.interRuns = maps.Clone(runs)
	}
	return snap
}

func (b *FakeBackend) restoreSessionLocked(sid string, snap fakeSessionTxSnapshot) {
	for k := range b.effects {
		if k.SessionID == sid {
			delete(b.effects, k)
		}
	}
	for k, v := range snap.effects {
		b.effects[k] = v
	}
	for k := range b.effectReceipts {
		if k.SessionID == sid {
			delete(b.effectReceipts, k)
		}
	}
	for k, v := range snap.effectReceipts {
		b.effectReceipts[k] = v
	}
	prefix := sid + "\x00"
	for k := range b.proposals {
		if strings.HasPrefix(k, prefix) {
			delete(b.proposals, k)
		}
	}
	for k, v := range snap.proposals {
		b.proposals[k] = v
	}
	if snap.hasInterWM {
		b.interWatermark[sid] = snap.interWM
	} else {
		delete(b.interWatermark, sid)
	}
	if snap.hasInterRows {
		b.interRows[sid] = snap.interRows
	} else {
		delete(b.interRows, sid)
	}
	if snap.hasInterRuns {
		b.interRuns[sid] = snap.interRuns
	} else {
		delete(b.interRuns, sid)
	}
}

// Transact executes a read-only planning callback against a SessionView and
// atomically applies the returned SessionCommit for one session, rolling back
// all per-session mutations on error or panic without disturbing other sessions.
func (b *FakeBackend) Transact(ctx context.Context, scope storage.Scope, fn func(ctx context.Context, view storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
	if err := scope.Validate(); err != nil {
		return storage.SessionCommitResult{}, err
	}
	txCtx, err := storage.EnterSessionTxContext(ctx, scope.SessionID)
	if err != nil {
		return storage.SessionCommitResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return storage.SessionCommitResult{}, err
	}
	sid := scope.SessionID
	sm := b.sessionLock(sid)
	sm.Lock()
	defer sm.Unlock()

	b.mu.Lock()
	if err := b.checkWriteLocked(scope); err != nil {
		b.mu.Unlock()
		return storage.SessionCommitResult{}, err
	}
	snap := b.snapshotSessionLocked(sid)
	b.mu.Unlock()

	closed := &atomic.Bool{}
	committed := false
	defer func() {
		closed.Store(true)
		if !committed {
			b.mu.Lock()
			b.restoreSessionLocked(sid, snap)
			b.mu.Unlock()
		}
	}()

	commit, err := fn(txCtx, storage.GuardSessionView(closed, fakeSessionView{b: b, scope: scope}))
	closed.Store(true)
	if err != nil {
		return storage.SessionCommitResult{}, err
	}
	effectiveScope, err := storage.ResolveCommitScope(scope, commit.Scope)
	if err != nil {
		return storage.SessionCommitResult{}, err
	}
	if commit.Empty() {
		b.mu.Lock()
		err = b.checkWriteLocked(effectiveScope)
		b.mu.Unlock()
		if err != nil {
			return storage.SessionCommitResult{}, err
		}
		committed = true
		return storage.SessionCommitResult{TombstoneGuarded: true}, nil
	}
	if err := storage.ValidateSessionCommit(effectiveScope, commit); err != nil {
		return storage.SessionCommitResult{}, err
	}
	b.mu.Lock()
	err = b.checkWriteLocked(effectiveScope)
	b.mu.Unlock()
	if err != nil {
		return storage.SessionCommitResult{}, err
	}
	if commit.Proposal != nil {
		stored, err := (fakeProposalStore{b}).PutProposalReceipt(txCtx, commit.Proposal.Receipt)
		if err != nil {
			return storage.SessionCommitResult{}, err
		}
		if stored.ProposalDigest != commit.Proposal.Receipt.ProposalDigest {
			return storage.SessionCommitResult{}, storage.ErrProposalDigestConflict
		}
		if stored.AcceptedSeq != commit.Proposal.Receipt.AcceptedSeq {
			return storage.SessionCommitResult{}, storage.ErrConflict
		}
		for _, row := range commit.Proposal.Effects {
			if err := (fakeEffectBackend{b}).Insert(txCtx, row); err != nil {
				return storage.SessionCommitResult{}, err
			}
		}
	}
	for _, mut := range commit.Effects {
		key := storage.Key{SessionID: sid, EffectID: mut.EffectID}
		if mut.FastCAS != nil {
			fc := mut.FastCAS
			if _, err := (fakeEffectBackend{b}).Update(txCtx, key, func(cur *storage.Effect, put storage.PutEffectReceipt) error {
				if *cur != fc.Expected {
					return storage.ErrConflict
				}
				inserted, err := put(fc.ReceiptID, fc.Receipt, fc.Now)
				if err != nil {
					return err
				}
				if !inserted {
					return storage.ErrConflict
				}
				*cur = fc.Updated
				return nil
			}); err != nil {
				return storage.SessionCommitResult{}, err
			}
			continue
		}
		if _, err := (fakeEffectBackend{b}).Update(txCtx, key, mut.Apply); err != nil {
			return storage.SessionCommitResult{}, err
		}
	}
	var head uint64
	if len(commit.Events) > 0 {
		if commit.Wake != nil {
			head, err = b.AppendAndEnqueue(txCtx, effectiveScope, commit.ExpectedSeq, *commit.Wake, commit.Outbox, commit.Events...)
		} else {
			head, err = b.Append(txCtx, effectiveScope, commit.ExpectedSeq, commit.Outbox, commit.Events...)
		}
		if err != nil {
			return storage.SessionCommitResult{}, err
		}
	}
	committed = true
	return storage.SessionCommitResult{HeadSeq: head, TombstoneGuarded: true}, nil
}
