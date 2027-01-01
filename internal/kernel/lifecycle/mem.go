package lifecycle

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/memoutbox"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// MemIndex 是 Index 的进程内实现。
type MemIndex struct {
	mu sync.Mutex
	m  map[string]*Session
}

func NewMemIndex() *MemIndex { return &MemIndex{m: map[string]*Session{}} }

var _ Index = (*MemIndex)(nil)

func (x *MemIndex) Put(_ context.Context, s *Session) (bool, error) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if _, ok := x.m[s.ID]; ok {
		return false, nil
	}
	cp := *s
	x.m[s.ID] = &cp
	return true, nil
}

func (x *MemIndex) Touch(_ context.Context, endUser, id string, at time.Time) error {
	x.mu.Lock()
	defer x.mu.Unlock()
	if s := x.m[id]; s != nil && s.EndUser == endUser && at.After(s.LastInputAt) {
		s.LastInputAt = at
	}
	return nil
}

func (x *MemIndex) SetNextDue(_ context.Context, endUser, id string, at time.Time) error {
	x.mu.Lock()
	defer x.mu.Unlock()
	if s := x.m[id]; s != nil && s.EndUser == endUser {
		s.NextDue = at
	}
	return nil
}

func (x *MemIndex) ScheduledAfter(_ context.Context, businessLine, afterID string, limit int) ([]string, error) {
	return x.pick(func(s *Session) bool {
		return s.BusinessLine == businessLine && s.ID > afterID && s.ClosedAt.IsZero() && !s.NextDue.IsZero()
	}, limit), nil
}

func (x *MemIndex) MarkClosed(_ context.Context, endUser, id string, at time.Time) error {
	x.mu.Lock()
	defer x.mu.Unlock()
	if s := x.m[id]; s != nil && s.EndUser == endUser && s.ClosedAt.IsZero() {
		s.ClosedAt = at
	}
	return nil
}

func (x *MemIndex) Get(_ context.Context, endUser, id string) (*Session, error) {
	x.mu.Lock()
	defer x.mu.Unlock()
	s := x.m[id]
	if s == nil || s.EndUser != endUser {
		return nil, ErrNotFound
	}
	cp := *s
	return &cp, nil
}

// sorted 返回满足 keep 的 Session，按最后输入时间倒序（同时间按 ID 倒序）。
func (x *MemIndex) sorted(keep func(*Session) bool) []*Session {
	var out []*Session
	for _, s := range x.m {
		if keep(s) {
			cp := *s
			out = append(out, &cp)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].LastInputAt.Equal(out[j].LastInputAt) {
			return out[i].LastInputAt.After(out[j].LastInputAt)
		}
		return out[i].ID > out[j].ID
	})
	return out
}

func (x *MemIndex) List(_ context.Context, businessLine, endUser, cursor string, limit int) ([]*Session, string, error) {
	var ct time.Time
	var cid string
	if cursor != "" {
		var err error
		if ct, cid, err = DecodeCursor(cursor); err != nil {
			return nil, "", err
		}
	}
	x.mu.Lock()
	all := x.sorted(func(s *Session) bool {
		return s.BusinessLine == businessLine && (endUser == "" || s.EndUser == endUser) && !s.HiddenFromList && (cursor == "" || before(s, ct, cid))
	})
	x.mu.Unlock()
	if len(all) <= limit {
		return all, "", nil
	}
	return all[:limit], EncodeCursor(all[limit-1]), nil
}

func (x *MemIndex) ListStable(_ context.Context, businessLine, endUser, cursor string, limit int) ([]*Session, string, error) {
	return x.listStableFiltered(businessLine, endUser, cursor, limit, false)
}

func (x *MemIndex) ListStableVisible(_ context.Context, businessLine, endUser, cursor string, limit int) ([]*Session, string, error) {
	return x.listStableFiltered(businessLine, endUser, cursor, limit, true)
}

func (x *MemIndex) listStableFiltered(businessLine, endUser, cursor string, limit int, excludeHidden bool) ([]*Session, string, error) {
	if businessLine == "" || endUser == "" || limit < 1 || limit > 200 {
		return nil, "", fmt.Errorf("%w: invalid stable list scope or limit", storage.ErrInvalid)
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	page := []*Session{}
	for _, s := range x.m {
		if s.BusinessLine == businessLine && s.EndUser == endUser && s.ID > cursor && (!excludeHidden || !s.HiddenFromList) {
			cp := *s
			page = append(page, &cp)
		}
	}
	sort.Slice(page, func(i, j int) bool { return page[i].ID < page[j].ID })
	if len(page) <= limit {
		return page, "", nil
	}
	return page[:limit], page[limit-1].ID, nil
}

func (x *MemIndex) IDsOf(_ context.Context, businessLine, endUser string) ([]string, error) {
	x.mu.Lock()
	defer x.mu.Unlock()
	var ids []string
	for _, s := range x.sorted(func(s *Session) bool { return s.BusinessLine == businessLine && s.EndUser == endUser }) {
		ids = append(ids, s.ID)
	}
	return ids, nil
}

func (x *MemIndex) pick(keep func(*Session) bool, limit int) []string {
	x.mu.Lock()
	defer x.mu.Unlock()
	var ids []string
	for _, s := range x.m {
		if keep(s) {
			ids = append(ids, s.ID)
		}
	}
	sort.Strings(ids)
	if len(ids) > limit {
		ids = ids[:limit]
	}
	return ids
}

func (x *MemIndex) IdleBefore(ctx context.Context, businessLine string, agents AgentFilter, t time.Time, limit int) ([]string, error) {
	return x.pick(func(s *Session) bool {
		return s.ID > ScanAfter(ctx) && s.BusinessLine == businessLine && agents.Match(s.TargetID) && s.ClosedAt.IsZero() && s.NextDue.IsZero() && s.LastInputAt.Before(t)
	}, limit), nil
}

func (x *MemIndex) ClosedBefore(ctx context.Context, businessLine string, agents AgentFilter, t time.Time, limit int) ([]string, error) {
	return x.pick(func(s *Session) bool {
		return s.ID > ScanAfter(ctx) && s.BusinessLine == businessLine && agents.Match(s.TargetID) && !s.ClosedAt.IsZero() && s.ClosedAt.Before(t)
	}, limit), nil
}

func (x *MemIndex) Delete(_ context.Context, endUser, id string) error {
	x.mu.Lock()
	defer x.mu.Unlock()
	if s := x.m[id]; s != nil && s.EndUser == endUser {
		delete(x.m, id)
	}
	return nil
}

func (x *MemIndex) LookupSession(_ context.Context, id string) (*Session, error) {
	x.mu.Lock()
	defer x.mu.Unlock()
	s := x.m[id]
	if s == nil {
		return nil, ErrNotFound
	}
	cp := *s
	return &cp, nil
}

// MemDeletions 是 Deletions 的进程内实现。
type MemDeletions struct {
	outbox    *memoutbox.Store
	OnChange  func(sessionID, endUser string)
	mu        sync.Mutex
	tombs     map[string]*Tombstone
	confirmed map[string]bool
	requests  map[string]*Request
	endUsers  map[[2]string]*EndUserTombstone
	// marked 在每次新增删除记录时关闭并换新，唤醒 WaitDeleted。
	marked chan struct{}
}

func NewMemDeletions() *MemDeletions {
	return NewMemDeletionsWithOutbox(memoutbox.New())
}

func NewMemDeletionsWithOutbox(o *memoutbox.Store) *MemDeletions {
	return &MemDeletions{outbox: o, tombs: map[string]*Tombstone{}, confirmed: map[string]bool{}, requests: map[string]*Request{}, marked: make(chan struct{})}
}

var (
	_ Deletions = (*MemDeletions)(nil)
	_ Watcher   = (*MemDeletions)(nil)
)

func (d *MemDeletions) WaitDeleted(ctx context.Context, sessionID string) error {
	for {
		d.mu.Lock()
		_, gone := d.tombs[sessionID]
		ch := d.marked
		d.mu.Unlock()
		if gone {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

// CommitLive 让日志与删除记录使用同一把锁和同一份信封存储。
// apply 在两把锁内执行，不能再次访问删除记录或信封。
func (d *MemDeletions) CommitLive(ctx context.Context, scope Scope, head uint64, envelopes []outbox.Envelope, apply func() error) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.tombs[scope.SessionID] != nil || scope.EndUser != "" && d.endUsers[[2]string{scope.BusinessLine, scope.EndUser}] != nil {
		return ErrGone
	}
	err := d.outbox.Commit(ctx, envelopes, apply)
	if err == nil && head > 1 {
		d.confirmed[scope.SessionID] = true
	}
	return err
}

func (d *MemDeletions) ConfirmCreationReplay(ctx context.Context, id string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if d.tombs[id] != nil {
		return ErrGone
	}
	d.confirmed[id] = true
	return nil
}

func (d *MemDeletions) WithdrawCreation(ctx context.Context, t *Tombstone) (bool, error) {
	return d.mark(ctx, t, true)
}

func (d *MemDeletions) Mark(ctx context.Context, t *Tombstone) (bool, error) {
	return d.mark(ctx, t, false)
}

func (d *MemDeletions) mark(ctx context.Context, t *Tombstone, creationOnly bool) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	d.mu.Lock()
	if d.tombs[t.SessionID] != nil || creationOnly && d.confirmed[t.SessionID] {
		d.mu.Unlock()
		return false, nil
	}
	envelope := outbox.Deleted(t.BusinessLine, t.SessionID, t.Reason, t.RequestID)
	err := d.outbox.Commit(ctx, []outbox.Envelope{envelope}, func() error {
		close(d.marked)
		d.marked = make(chan struct{})
		cp := *t
		delete(d.confirmed, t.SessionID)
		d.tombs[t.SessionID] = &cp
		return nil
	})
	cb := d.OnChange
	d.mu.Unlock()
	if err == nil && cb != nil {
		cb(t.SessionID, "")
	}
	return err == nil, err
}

func (d *MemDeletions) Get(_ context.Context, id string) (*Tombstone, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	t := d.tombs[id]
	if t == nil {
		return nil, ErrNotFound
	}
	cp := *t
	return &cp, nil
}

func (d *MemDeletions) Blocked(_ context.Context, scope Scope) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.tombs[scope.SessionID] != nil {
		return true, nil
	}
	if scope.EndUser != "" && d.endUsers[[2]string{scope.BusinessLine, scope.EndUser}] != nil {
		return true, nil
	}
	return false, nil
}

func (d *MemDeletions) Complete(_ context.Context, id string, at time.Time) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if t := d.tombs[id]; t != nil && t.CompletedAt.IsZero() {
		t.CompletedAt = at
	}
	return nil
}

func (d *MemDeletions) Pending(ctx context.Context, limit int) ([]string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	var ids []string
	for id, t := range d.tombs {
		if t.SessionID > ScanAfter(ctx) && t.CompletedAt.IsZero() {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	if len(ids) > limit {
		ids = ids[:limit]
	}
	return ids, nil
}

func (d *MemDeletions) CreateRequest(_ context.Context, r *Request) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.requests[r.ID]; !ok {
		cp := *r
		d.requests[r.ID] = &cp
	}
	return nil
}

func (d *MemDeletions) Request(_ context.Context, id string) (*Request, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	r := d.requests[id]
	if r == nil {
		return nil, ErrNotFound
	}
	cp := *r
	cp.Sessions, cp.Completed = 0, 0
	for _, t := range d.tombs {
		if t.RequestID == id {
			cp.Sessions++
			if !t.CompletedAt.IsZero() {
				cp.Completed++
			}
		}
	}
	return &cp, nil
}

func (x *MemIndex) DueBefore(ctx context.Context, businessLine string, t time.Time, limit int) ([]string, error) {
	return x.pick(func(s *Session) bool {
		return s.ID > ScanAfter(ctx) && (businessLine == "" || s.BusinessLine == businessLine) && !s.DeleteAt.IsZero() && s.DeleteAt.Before(t)
	}, limit), nil
}

func (d *MemDeletions) RequestInfo(_ context.Context, id string) (*Request, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	r := d.requests[id]
	if r == nil {
		return nil, ErrNotFound
	}
	cp := *r
	cp.Sessions, cp.Completed = 0, 0
	return &cp, nil
}

func (d *MemDeletions) CountRequest(_ context.Context, id string) (int, int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	var total, completed int
	for _, t := range d.tombs {
		if t.RequestID == id {
			total++
			if !t.CompletedAt.IsZero() {
				completed++
			}
		}
	}
	return total, completed, nil
}
