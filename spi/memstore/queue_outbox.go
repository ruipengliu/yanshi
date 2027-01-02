package memstore

import (
	"context"
	"encoding/json"
	"math"
	"slices"
	"time"

	"github.com/ruipengliu/yanshi/spi/eventbus"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type workQueue struct {
	e       *Engine
	janitor bool
}

type outboxStore struct{ e *Engine }

var (
	_ storage.WorkQueue   = workQueue{}
	_ storage.OutboxStore = outboxStore{}
)

func (w workQueue) q() *memQueue {
	if w.janitor {
		return w.e.janitorQueue
	}
	return w.e.queue
}

func (w workQueue) Ready() <-chan struct{} { return w.q().ready }

// Contains reports whether sessionID currently exists in this queue.
func (w workQueue) Contains(_ context.Context, sessionID string) (bool, error) {
	w.e.mu.Lock()
	defer w.e.mu.Unlock()
	return w.q().find(sessionID) != nil, nil
}

func returnedClass(queued, lease storage.WorkClass, dirty bool) storage.WorkClass {
	if dirty && queued.Priority == storage.PriorityResumed && lease.Priority == storage.PriorityBackground && queued.BusinessLine == lease.BusinessLine {
		return queued
	}
	return lease
}

func (q *memQueue) heldLocked(lease *storage.WorkLease, now time.Time) *queueItem {
	it := q.find(lease.SessionID)
	if it == nil || !it.leased || it.token != lease.Token || !now.Before(it.expires) {
		return nil
	}
	return it
}

// Peek returns the next claimable work item without acquiring a lease.
func (w workQueue) Peek(_ context.Context, pool storage.WorkPool) (*storage.WorkLease, error) {
	w.e.mu.Lock()
	defer w.e.mu.Unlock()
	now := w.e.now()
	it := w.e.bestClaimableLocked(w.q(), now, pool)
	if it == nil {
		return nil, storage.ErrEmpty
	}
	since := it.readyAt
	if it.leased {
		since = it.expires
	}
	return &storage.WorkLease{SessionID: it.sessionID, Class: it.class, Waited: max(0, now.Sub(since))}, nil
}

// Horizon returns the earliest future wake time among parked items.
func (w workQueue) Horizon(_ context.Context) (time.Time, error) {
	w.e.mu.Lock()
	defer w.e.mu.Unlock()
	now := w.e.now()
	var earliest time.Time
	for it := w.q().head; it != nil; it = it.next {
		if !it.leased && now.Before(it.parkedUntil) && (earliest.IsZero() || it.parkedUntil.Before(earliest)) {
			earliest = it.parkedUntil
		}
	}
	return earliest, nil
}

// Promote is a no-op for the unified in-memory queue because claim checks parkedUntil directly.
func (w workQueue) Promote(_ context.Context, _ int) (int, error) { return 0, nil }

func (e *Engine) checkAdmissionLocked(q *memQueue, sessionID string, wake storage.Wake) error {
	if !wake.Enabled() {
		return nil
	}
	now := e.now()
	ready, active := 0, 0
	for it := q.head; it != nil; it = it.next {
		if it.class != wake.Class {
			continue
		}
		if wake.MaxReady > 0 && it.claimable(now) {
			ready++
			if ready >= wake.MaxReady {
				return storage.ErrFull
			}
		}
		if wake.MaxActivePerUser > 0 && it.user == wake.UserTag && it.sessionID != sessionID {
			active++
			if active >= wake.MaxActivePerUser {
				return storage.ErrFull
			}
		}
	}
	return nil
}

func (e *Engine) enqueueLocked(q *memQueue, sessionID string, wake storage.Wake, wakeSeq uint64) {
	now := e.now()
	if it := q.find(sessionID); it != nil {
		if wake.MaxActivePerUser > 0 {
			it.user = wake.UserTag
		}
		if it.leased {
			switch {
			case !it.dirty:
				it.wakeSeq = wakeSeq
			case it.wakeSeq == 0 || wakeSeq == 0:
				it.wakeSeq = 0
			default:
				it.wakeSeq = max(it.wakeSeq, wakeSeq)
			}
			it.dirty = true
		} else if now.Before(it.parkedUntil) {
			it.readyAt = now
		}
		it.parkedUntil, it.class = time.Time{}, wake.Class
	} else {
		q.push(&queueItem{sessionID: sessionID, class: wake.Class, readyAt: now, user: wake.UserTag})
	}
	q.signal()
}

func (e *Engine) bestClaimableLocked(q *memQueue, now time.Time, pool storage.WorkPool) *queueItem {
	var best *queueItem
	for it := q.head; it != nil; it = it.next {
		if !pool.Admits(it.class) || (pool.SessionID != "" && it.sessionID != pool.SessionID) || !it.claimable(now) {
			continue
		}
		if best == nil || it.class.Priority > best.class.Priority {
			best = it
		}
	}
	return best
}

func (w workQueue) Enqueue(ctx context.Context, sessionID string, class storage.WorkClass) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w.e.mu.Lock()
	wake := storage.Wake{Class: class}
	if err := w.e.persistLocked(walOpQueueEnqueue, walQueueEnqueue{Janitor: w.janitor, SessionID: sessionID, Wake: wake}); err != nil {
		w.e.mu.Unlock()
		return err
	}
	w.e.enqueueLocked(w.q(), sessionID, wake, 0)
	compact := w.e.prepareCompactLocked()
	w.e.mu.Unlock()
	compact.run()
	topic := "sessions"
	if w.janitor {
		topic = "janitor"
	}
	w.e.notify(eventbus.TopicWork, topic)
	return nil
}

func (w workQueue) Remove(ctx context.Context, sessionID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w.e.mu.Lock()
	q := w.q()
	it := q.find(sessionID)
	if it == nil {
		w.e.mu.Unlock()
		return nil
	}
	if err := w.e.persistLocked(walOpQueueRemove, walQueueKey{Janitor: w.janitor, SessionID: sessionID}); err != nil {
		w.e.mu.Unlock()
		return err
	}
	q.remove(it)
	compact := w.e.prepareCompactLocked()
	w.e.mu.Unlock()
	compact.run()
	return nil
}

func (w workQueue) Claim(ctx context.Context, holder string, ttl time.Duration, pool storage.WorkPool) (*storage.WorkLease, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	w.e.mu.Lock()
	now := w.e.now()
	q := w.q()
	best := w.e.bestClaimableLocked(q, now, pool)
	if best == nil {
		w.e.mu.Unlock()
		return nil, storage.ErrEmpty
	}
	token := q.next + 1
	expires := now.Add(ttl)
	if err := w.e.persistLocked(walOpQueueClaim, walQueueClaim{
		Janitor: w.janitor, SessionID: best.sessionID, Holder: holder, Token: token, Expires: expires, Now: now,
	}); err != nil {
		w.e.mu.Unlock()
		return nil, err
	}
	q.next = token
	since := best.readyAt
	if best.leased {
		since = best.expires
	}
	waited := max(0, now.Sub(since))
	best.leased, best.holder, best.token, best.expires, best.dirty = true, holder, token, expires, false
	lease := &storage.WorkLease{
		SessionID: best.sessionID, Class: best.class, Holder: holder, Token: token, Expires: expires, Waited: waited,
	}
	compact := w.e.prepareCompactLocked()
	w.e.mu.Unlock()
	compact.run()
	return lease, nil
}

func (w workQueue) Renew(ctx context.Context, lease *storage.WorkLease, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w.e.mu.Lock()
	now := w.e.now()
	it := w.q().heldLocked(lease, now)
	if it == nil {
		w.e.mu.Unlock()
		return storage.ErrLeaseLost
	}
	expires := now.Add(ttl)
	if err := w.e.persistLocked(walOpQueueRenew, walQueueRenew{Janitor: w.janitor, SessionID: lease.SessionID, Token: lease.Token, Expires: expires}); err != nil {
		w.e.mu.Unlock()
		return err
	}
	it.expires = expires
	lease.Expires = it.expires
	compact := w.e.prepareCompactLocked()
	w.e.mu.Unlock()
	compact.run()
	return nil
}

func (w workQueue) Park(ctx context.Context, lease *storage.WorkLease, until time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w.e.mu.Lock()
	q := w.q()
	now := w.e.now()
	it := q.heldLocked(lease, now)
	if it == nil {
		w.e.mu.Unlock()
		return storage.ErrLeaseLost
	}
	if err := w.e.persistLocked(walOpQueuePark, walQueuePark{
		Janitor: w.janitor, SessionID: lease.SessionID, Token: lease.Token, Class: lease.Class, Until: until, Now: now,
	}); err != nil {
		w.e.mu.Unlock()
		return err
	}
	w.e.applyQueueParkLocked(q, it, lease.Class, until, now)
	compact := w.e.prepareCompactLocked()
	w.e.mu.Unlock()
	compact.run()
	return nil
}

func (e *Engine) applyQueueParkLocked(q *memQueue, it *queueItem, class storage.WorkClass, until, now time.Time) {
	it.leased, it.holder, it.expires, it.class = false, "", time.Time{}, returnedClass(it.class, class, it.dirty)
	if it.dirty {
		it.dirty, it.parkedUntil, it.readyAt = false, time.Time{}, now
		q.signal()
	} else {
		it.user = storage.UserTag{} // Release per-user admission slot while parked.
		it.parkedUntil, it.readyAt = until, until
	}
	// Rotate to tail for fairness.
	q.rotateToTail(it)
}

func (w workQueue) Release(ctx context.Context, lease *storage.WorkLease, done bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w.e.mu.Lock()
	q := w.q()
	now := w.e.now()
	it := q.heldLocked(lease, now)
	if it == nil {
		w.e.mu.Unlock()
		return storage.ErrLeaseLost
	}
	if err := w.e.persistLocked(walOpQueueRelease, walQueueRelease{
		Janitor: w.janitor, SessionID: lease.SessionID, Token: lease.Token, Class: lease.Class,
		Done: done, HandledThrough: lease.HandledThrough, Now: now,
	}); err != nil {
		w.e.mu.Unlock()
		return err
	}
	w.e.applyQueueReleaseLocked(q, it, lease.Class, done, lease.HandledThrough, now)
	compact := w.e.prepareCompactLocked()
	w.e.mu.Unlock()
	compact.run()
	return nil
}

func (e *Engine) applyQueueReleaseLocked(q *memQueue, it *queueItem, class storage.WorkClass, done bool, handledThrough uint64, now time.Time) {
	if done && (!it.dirty || (it.wakeSeq != 0 && it.wakeSeq <= handledThrough && handledThrough <= math.MaxInt64)) {
		q.remove(it)
		return
	}
	it.class = returnedClass(it.class, class, it.dirty)
	it.leased, it.holder, it.expires, it.dirty, it.parkedUntil, it.readyAt = false, "", time.Time{}, false, time.Time{}, now
	q.rotateToTail(it)
	q.signal()
}

func (w workQueue) Depths(_ context.Context) ([]storage.WorkDepth, error) {
	w.e.mu.Lock()
	defer w.e.mu.Unlock()
	now := w.e.now()
	byClass := map[storage.WorkClass]*storage.WorkDepth{}
	for it := w.q().head; it != nil; it = it.next {
		d := byClass[it.class]
		if d == nil {
			d = &storage.WorkDepth{Class: it.class}
			byClass[it.class] = d
		}
		if it.claimable(now) {
			d.Ready++
			if !it.leased {
				if wait := now.Sub(it.readyAt); wait > d.OldestWait {
					d.OldestWait = wait
				}
			}
		}
	}
	out := make([]storage.WorkDepth, 0, len(byClass))
	for _, d := range byClass {
		out = append(out, *d)
	}
	return out, nil
}

// --- OutboxStore ---

func (o outboxStore) Read(ctx context.Context, req storage.OutboxRequest) (storage.OutboxPage, error) {
	r, err := req.Normalize()
	if err != nil {
		return storage.OutboxPage{}, err
	}
	if err := ctx.Err(); err != nil {
		return storage.OutboxPage{}, err
	}
	o.e.mu.Lock()
	defer o.e.mu.Unlock()
	start, err := o.e.outboxState.start(r)
	if err != nil {
		return storage.OutboxPage{}, err
	}
	safeWM := outboxPos{Watermark: o.e.outboxNextWM + 1}
	if safeWM.before(start) {
		return storage.OutboxPage{}, storage.ErrCursor
	}
	page := storage.OutboxPage{Events: []storage.OutboxEnvelope{}}
	next := safeWM
	for _, row := range o.e.outboxRows {
		pos := outboxPos{Watermark: row.watermark, Ordinal: row.ordinal}
		if !start.before(pos) || row.BusinessLine != r.BusinessLine || !slices.Contains(r.Kinds, row.Kind) {
			continue
		}
		page.Events = append(page.Events, row.OutboxEnvelope)
		if len(page.Events) == r.Limit {
			next = pos
			break
		}
	}
	page.Next = o.e.outboxState.encode(r, next)
	return page, nil
}

func (o outboxStore) Head(ctx context.Context, req storage.OutboxRequest) (string, error) {
	r, err := req.Normalize()
	if err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	o.e.mu.Lock()
	defer o.e.mu.Unlock()
	if _, err := o.e.outboxState.start(r); err != nil {
		return "", err
	}
	return o.e.outboxState.encode(r, outboxPos{Watermark: o.e.outboxNextWM + 1}), nil
}

func (o outboxStore) Subscribe(bl string) (<-chan struct{}, func()) {
	o.e.mu.Lock()
	defer o.e.mu.Unlock()
	ch := make(chan struct{}, 1)
	if o.e.outboxSubs[bl] == nil {
		o.e.outboxSubs[bl] = map[chan struct{}]bool{}
	}
	o.e.outboxSubs[bl][ch] = true
	return ch, func() {
		o.e.mu.Lock()
		defer o.e.mu.Unlock()
		delete(o.e.outboxSubs[bl], ch)
		if len(o.e.outboxSubs[bl]) == 0 {
			delete(o.e.outboxSubs, bl)
		}
	}
}

func (o outboxStore) Maintain(ctx context.Context, nowFn func() time.Time, batch int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if batch <= 0 {
		return storage.ErrInvalid
	}
	var now time.Time
	if nowFn != nil {
		now = nowFn()
	} else {
		now = o.e.now()
	}
	o.e.mu.Lock()
	if !o.e.outboxMaintainWouldMutateLocked(now) {
		o.e.mu.Unlock()
		return nil
	}
	if err := o.e.persistLocked(walOpOutboxMaintain, walOutboxMaintain{Now: now, Batch: batch}); err != nil {
		o.e.mu.Unlock()
		return err
	}
	o.e.applyOutboxMaintainLocked(now, batch)
	compact := o.e.prepareCompactLocked()
	o.e.mu.Unlock()
	compact.run()
	return nil
}

func (e *Engine) outboxMaintainWouldMutateLocked(now time.Time) bool {
	safeWM := e.outboxNextWM + 1
	if e.outboxNextWM > 0 && safeWM > e.outboxState.Floor.Watermark {
		if len(e.outboxCheckpoints) == 0 || e.outboxCheckpoints[len(e.outboxCheckpoints)-1].safeWatermark != safeWM {
			return true
		}
	}
	if e.outboxState.Target.Watermark != 0 {
		return true
	}
	for _, cp := range e.outboxCheckpoints {
		if !cp.at.After(now.Add(-outboxRetention)) && cp.safeWatermark > e.outboxState.Floor.Watermark {
			return true
		}
	}
	return false
}

func (e *Engine) applyOutboxMaintainLocked(now time.Time, batch int) {
	safeWM := e.outboxNextWM + 1
	if e.outboxNextWM > 0 && safeWM > e.outboxState.Floor.Watermark {
		if len(e.outboxCheckpoints) == 0 || e.outboxCheckpoints[len(e.outboxCheckpoints)-1].safeWatermark != safeWM {
			e.outboxCheckpoints = append(e.outboxCheckpoints, outboxCheckpoint{safeWatermark: safeWM, at: now})
		}
	}
	if e.outboxState.Target.Watermark == 0 {
		for _, cp := range e.outboxCheckpoints {
			if !cp.at.After(now.Add(-outboxRetention)) && cp.safeWatermark > e.outboxState.Floor.Watermark {
				e.outboxState.Target = outboxPos{Watermark: cp.safeWatermark}
			}
		}
	}
	if e.outboxState.Target.Watermark == 0 {
		return
	}
	kept := make([]outboxRow, 0, len(e.outboxRows))
	removed, remaining := 0, false
	for _, row := range e.outboxRows {
		if row.watermark < e.outboxState.Target.Watermark {
			if removed < batch {
				delete(e.outboxIDs, row.EnvelopeID)
				removed++
				continue
			}
			remaining = true
		}
		kept = append(kept, row)
	}
	e.outboxRows = kept
	if !remaining {
		e.outboxState.Floor = e.outboxState.Target
		e.outboxState.Target = outboxPos{}
		e.outboxCheckpoints = slices.DeleteFunc(e.outboxCheckpoints, func(cp outboxCheckpoint) bool {
			return cp.safeWatermark <= e.outboxState.Floor.Watermark
		})
	}
}

func (o outboxStore) Stats(ctx context.Context) (storage.OutboxStats, error) {
	if err := ctx.Err(); err != nil {
		return storage.OutboxStats{}, err
	}
	o.e.mu.Lock()
	defer o.e.mu.Unlock()
	var size int64
	for _, row := range o.e.outboxRows {
		b, _ := json.Marshal(row.OutboxEnvelope)
		size += int64(len(b))
	}
	return storage.OutboxStats{Rows: int64(len(o.e.outboxRows)), Bytes: size}, nil
}

func (o outboxStore) List(ctx context.Context, businessLine string) ([]storage.OutboxEnvelope, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	o.e.mu.Lock()
	defer o.e.mu.Unlock()
	var result []storage.OutboxEnvelope
	for _, r := range o.e.outboxRows {
		if r.BusinessLine == businessLine {
			result = append(result, r.OutboxEnvelope)
		}
	}
	return result, nil
}

func (o outboxStore) RotateEpoch(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	o.e.mu.Lock()
	newState := newOutboxStreamState()
	if err := o.e.persistLocked(walOpOutboxRotate, newState); err != nil {
		o.e.mu.Unlock()
		return err
	}
	o.e.outboxState = newState
	o.e.outboxCheckpoints = nil
	compact := o.e.prepareCompactLocked()
	o.e.mu.Unlock()
	compact.run()
	return nil
}

func (o outboxStore) DeleteSession(ctx context.Context, sessionID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	o.e.mu.Lock()
	hasOrdinary := false
	for _, r := range o.e.outboxRows {
		if r.SessionID == sessionID && r.Kind != storage.OutboxSessionDeleted {
			hasOrdinary = true
			break
		}
	}
	if !hasOrdinary {
		o.e.mu.Unlock()
		return nil
	}
	if err := o.e.persistLocked(walOpOutboxDeleteSession, sessionID); err != nil {
		o.e.mu.Unlock()
		return err
	}
	o.e.applyOutboxDeleteSessionLocked(sessionID)
	compact := o.e.prepareCompactLocked()
	o.e.mu.Unlock()
	compact.run()
	return nil
}

func (e *Engine) applyOutboxDeleteSessionLocked(sessionID string) {
	kept := make([]outboxRow, 0, len(e.outboxRows))
	for _, r := range e.outboxRows {
		if r.SessionID != sessionID || r.Kind == storage.OutboxSessionDeleted {
			kept = append(kept, r)
		} else {
			delete(e.outboxIDs, r.EnvelopeID)
		}
	}
	e.outboxRows = kept
}

// Keep unused math reference out of warnings.
var _ = math.MaxInt64
