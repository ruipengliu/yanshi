package session

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"reflect"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/spi/blob"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// Store 是读写 Session 日志的唯一入口：写入前用投影校验，写入后同步本地投影。
type Store struct {
	Log                    eventlog.Log
	SessionTx              storage.SessionTx
	IDs                    ids.Generator
	Clock                  clock.Clock
	Snapshots              Snapshots // 非空时从最新快照+后续日志恢复，默认首轮错峰后每 200 条写快照
	SnapshotEvery          int
	ExternalSnapshots      bool // 标记 Snapshots 与 Log 不同源
	DisableSnapshotWrite   bool // 事务内只读视图禁用快照写回
	Deletions              lifecycle.TombstoneReader
	Archives               storage.ArchiveStore
	Blobs                  blob.Store
	MaxArchiveSegmentBytes int64         // 单冷段硬上限；<=0 使用 DefaultMaxArchiveSegmentBytes
	ArchiveStageTTL        time.Duration // staging 租约时长；<=0 使用 DefaultArchiveStageTTL

	boundSnapshots Snapshots
	boundDeletions lifecycle.TombstoneReader
}

// BindIntegrated 显式声明装配时与 Log 同源的快照缓存和删除屏障，避免运行时鸭子类型探测；
// 若测试或调用方在装配后替换为其他实例，自动回退到显式读取/校验路径。
func (s *Store) BindIntegrated(snaps Snapshots, deletions lifecycle.TombstoneReader) {
	s.boundSnapshots = snaps
	s.boundDeletions = deletions
}

// TransactionView 让事务内的读写共用日志和快照源，写回快照与删除复查由事务边界负责。
func (s *Store) TransactionView() *Store {
	if s.DisableSnapshotWrite {
		return s
	}
	view := *s
	view.DisableSnapshotWrite = true
	return &view
}

// sameInstance 安全比较两个接口值是否指向同一个同源实例，对不可比较动态类型返回 false（Fail-Closed）。
func sameInstance(a, b any) bool {
	if a == nil || b == nil {
		return false
	}
	ta, tb := reflect.TypeOf(a), reflect.TypeOf(b)
	if ta != tb || !ta.Comparable() {
		return false
	}
	return a == b
}

// integratedSnapshots 报告当前 Store 的快照与日志是否来自同一存储源且未显式隔离。
func (s *Store) integratedSnapshots() bool {
	if s.ExternalSnapshots {
		return false
	}
	if s.Snapshots == nil {
		return true
	}
	return sameInstance(s.Snapshots, s.boundSnapshots)
}

// DeletionsIntegrated 报告 deletions 是否与当前 Log 共享同一权威存储边界。
func (s *Store) DeletionsIntegrated(d lifecycle.TombstoneReader) bool {
	if d == nil {
		return true
	}
	return sameInstance(d, s.boundDeletions)
}

// Load 读取 Session 并投影；已标墓碑但尚未清理日志的会话仍完整重放，供 Janitor 等内部流程使用。
func (s *Store) Load(ctx context.Context, sessionID string) (*State, error) {
	st, baseSeq, visibility, err := s.loadReadOnly(ctx, sessionID, false, nil)
	if err != nil {
		return nil, err
	}
	if !visibility.Deleted && ctx.Err() == nil {
		_ = s.SnapshotIfDue(ctx, st, baseSeq)
	}
	return st, nil
}

func resolveOwnerScope(st *State, fallback lifecycle.Scope) lifecycle.Scope {
	if owner := LifecycleScope(st); owner.EndUser != "" {
		return owner
	}
	return fallback
}

func (s *Store) checkVisible(ctx context.Context, st *State, fallback lifecycle.Scope, visibility eventlog.Visibility, deletions lifecycle.TombstoneReader) error {
	if visibility.Deleted {
		return ErrGone
	}
	if deletions == nil {
		return nil
	}
	owner := resolveOwnerScope(st, fallback)
	var gone bool
	var err error
	switch {
	case visibility.Live.SessionID != st.SessionID || !s.DeletionsIntegrated(deletions):
		gone, err = lifecycle.Blocked(ctx, deletions, owner)
	case owner.EndUser != "" && visibility.Live != owner:
		gone, err = lifecycle.EndUserDeleted(ctx, deletions, owner.BusinessLine, owner.EndUser)
	}
	if err == nil && gone {
		return ErrGone
	}
	return err
}

func (s *Store) loadCheckedReadOnly(ctx context.Context, fallback lifecycle.Scope, deletions lifecycle.TombstoneReader) (*State, uint64, error) {
	st, baseSeq, visibility, err := s.loadReadOnly(ctx, fallback.SessionID, true, deletions)
	if err == nil {
		err = s.checkVisible(ctx, st, fallback, visibility, deletions)
	}
	if err != nil {
		return nil, 0, err
	}
	return st, baseSeq, nil
}

// LoadLive 在发布投影或写回快照前核对权威删除记录。
func (s *Store) LoadLive(ctx context.Context, sessionID string, deletions lifecycle.TombstoneReader) (*State, error) {
	st, baseSeq, err := s.loadCheckedReadOnly(ctx, lifecycle.Scope{SessionID: sessionID}, deletions)
	if err != nil {
		return nil, err
	}
	if ctx.Err() == nil {
		_ = s.snapshotIfDueWith(ctx, st, baseSeq, deletions)
	}
	return st, nil
}

// LoadReadOnly 与 Load 共用锚点校验和重放并核对双墓碑，但不写快照。
func (s *Store) LoadReadOnly(ctx context.Context, sessionID string) (*State, uint64, error) {
	return s.loadCheckedReadOnly(ctx, lifecycle.Scope{SessionID: sessionID}, s.Deletions)
}

func applySyncDelta(known *State, events []*v1.Event, snapSeq uint64) (*State, uint64, error) {
	if len(events) == 0 {
		known.ShareMaps()
		return known, snapSeq, nil
	}
	st := known.Clone()
	if err := replay(st, events); err != nil {
		return nil, 0, err
	}
	metrics.SessionLoadEvents.WithLabelValues().Observe(float64(len(events)))
	return st, snapSeq, nil
}

// LoadOrSyncReadOnly 在 known 有效且日志支持 SyncProjection 时用单次查询增量重放，否则退回完整加载并核对双墓碑。
func (s *Store) LoadOrSyncReadOnly(ctx context.Context, scope lifecycle.Scope, known *State) (*State, uint64, error) {
	if loader, ok := s.Log.(eventlog.ProjectionLoader); ok && s.integratedSnapshots() && s.DeletionsIntegrated(s.Deletions) && known != nil && known.SessionID == scope.SessionID && known.Created != nil && known.Seq > 0 {
		delta, err := loader.SyncProjection(ctx, resolveOwnerScope(known, scope), known.Seq)
		if err != nil {
			return nil, 0, err
		}
		if delta.Deleted {
			return nil, 0, ErrGone
		}
		if delta.AnchorOK {
			return applySyncDelta(known, delta.Events, delta.SnapshotSeq)
		}
	}
	return s.loadCheckedReadOnly(ctx, scope, s.Deletions)
}

func (s *Store) loadReadOnly(ctx context.Context, sessionID string, skipIfDeleted bool, deletions lifecycle.TombstoneReader) (*State, uint64, eventlog.Visibility, error) {
	st, baseSeq, events, hydratedCount, visibility, err := s.readProjection(ctx, sessionID, skipIfDeleted, deletions)
	if err != nil {
		return nil, 0, eventlog.Visibility{}, err
	}
	if visibility.Deleted && skipIfDeleted {
		return &State{SessionID: sessionID}, 0, visibility, nil
	}
	if err := replay(st, events); err != nil {
		return nil, 0, eventlog.Visibility{}, err
	}
	metrics.SessionLoadEvents.WithLabelValues().Observe(float64(hydratedCount + len(events)))
	return st, baseSeq, visibility, nil
}

// SnapshotIfDue 按基准序号计算增量，仅在事务外调用。
func (s *Store) SnapshotIfDue(ctx context.Context, st *State, baseSeq uint64) error {
	return s.snapshotIfDueWith(ctx, st, baseSeq, s.Deletions)
}

func (s *Store) snapshotIfDueWith(ctx context.Context, st *State, baseSeq uint64, deletions lifecycle.TombstoneReader) error {
	if s.DisableSnapshotWrite || s.Snapshots == nil || st == nil || st.Created == nil || st.Seq <= baseSeq {
		return nil
	}
	every := s.SnapshotEvery
	if every <= 0 {
		every = 200
		if baseSeq == 0 {
			every = 40 + int(crc32.ChecksumIEEE([]byte(st.SessionID))%uint32(every-39))
		}
	}
	if st.Seq-baseSeq >= uint64(every) {
		return s.putSnapshot(ctx, st, deletions)
	}
	return nil
}

func usableSnapshot(snap *v1.SessionSnapshot, sid string) bool {
	return snap.GetSessionId() == sid && snap.GetSeq() > 0 && snap.GetCreated() != nil
}

func readProjectionAll(ctx context.Context, snaps Snapshots, sid string, readAll func(uint64) ([]*v1.Event, error)) (eventlog.Projection, error) {
	if snaps != nil {
		snap, err := snaps.Get(ctx, sid)
		if err != nil && !errors.Is(err, ErrSnapshotCorrupt) {
			return eventlog.Projection{}, err
		}
		if err == nil && usableSnapshot(snap, sid) {
			if rows, rerr := readAll(snap.GetSeq() - 1); rerr != nil && !errors.Is(rerr, eventlog.ErrInvalidPage) {
				return eventlog.Projection{}, rerr
			} else if rerr == nil && len(rows) > 0 {
				return eventlog.Projection{Snapshot: snap, Events: rows[1:]}, nil
			}
		}
	}
	rows, err := readAll(0)
	return eventlog.Projection{Events: rows}, err
}

// ReadLogProjection 供单库与路由器没有联合查询时使用。锚点或增量不可信时退回完整日志。
func ReadLogProjection(ctx context.Context, log eventlog.Log, snaps Snapshots, sid string) (eventlog.Projection, error) {
	return readProjectionAll(ctx, snaps, sid, func(after uint64) ([]*v1.Event, error) {
		return eventlog.ReadAll(ctx, log, sid, after)
	})
}

func (s *Store) readProjection(ctx context.Context, sid string, skipIfDeleted bool, deletions lifecycle.TombstoneReader) (*State, uint64, []*v1.Event, int, eventlog.Visibility, error) {
	loader, hasLoader := s.Log.(eventlog.ProjectionLoader)
	integrated, include := hasLoader && s.integratedSnapshots(), s.Snapshots != nil
	for {
		var p eventlog.Projection
		var err error
		if integrated {
			p, err = loader.LoadProjection(ctx, sid, include, skipIfDeleted)
		} else {
			var snaps Snapshots
			if include {
				snaps = s.Snapshots
			}
			p, err = ReadLogProjection(ctx, s.Log, snaps, sid)
		}
		if errors.Is(err, eventlog.ErrInvalidPage) && s.Archives != nil {
			segs, lerr := s.Archives.GetSegments(ctx, sid)
			if lerr != nil {
				return nil, 0, nil, 0, eventlog.Visibility{}, lerr
			}
			archivedThrough, valErr := validateArchiveSegments(segs)
			if valErr != nil {
				return nil, 0, nil, 0, eventlog.Visibility{}, valErr
			}
			if len(segs) > 0 && archivedThrough > 1 {
				st, count, herr := s.hydrateStateFromArchive(ctx, sid, segs, archivedThrough)
				if herr != nil {
					return nil, 0, nil, 0, eventlog.Visibility{}, herr
				}
				if skipIfDeleted {
					d := deletions
					if d == nil {
						d = s.Deletions
					}
					if d != nil {
						if gone, berr := lifecycle.Blocked(ctx, d, LifecycleScope(st)); berr != nil {
							return nil, 0, nil, 0, eventlog.Visibility{}, berr
						} else if gone {
							return &State{SessionID: sid}, 0, nil, 0, eventlog.Visibility{Deleted: true}, nil
						}
					}
				}
				return st, 0, nil, count, eventlog.Visibility{}, nil
			}
		}
		if err != nil {
			return nil, 0, nil, 0, eventlog.Visibility{}, err
		}
		if p.Snapshot == nil || (p.Deleted && skipIfDeleted) {
			return &State{SessionID: sid}, 0, p.Events, 0, p.Visibility, nil
		}
		if !include {
			return nil, 0, nil, 0, eventlog.Visibility{}, ErrSnapshotCorrupt
		}
		if usableSnapshot(p.Snapshot, sid) {
			if st, err := FromSnapshot(p.Snapshot); err == nil {
				return st, st.Seq, p.Events, 0, p.Visibility, nil
			}
		}
		include = false
	}
}

func (s *Store) putSnapshot(ctx context.Context, st *State, deletions lifecycle.TombstoneReader) error {
	snap := st.Snapshot()
	if snap == nil {
		return fmt.Errorf("cannot snapshot session")
	}
	d := deletions
	if d == nil {
		d = s.Deletions
	}
	scope := LifecycleScope(st)
	if d != nil && scope.SessionID != "" {
		if gone, err := lifecycle.Blocked(ctx, d, scope); err != nil || gone {
			return err
		}
	}
	if err := s.Snapshots.Put(ctx, snap); err != nil {
		return err
	}
	noCancel := context.WithoutCancel(ctx)
	gone, err := lifecycle.Recheck(noCancel, d, st.SessionID, func(ctx context.Context) error {
		return s.Snapshots.Delete(ctx, st.SessionID)
	})
	if err != nil || gone {
		return err
	}
	if scope.BusinessLine != "" && scope.EndUser != "" {
		_, err = lifecycle.RecheckEndUser(noCancel, d, scope.BusinessLine, scope.EndUser, func(ctx context.Context, _ *lifecycle.EndUserTombstone) error {
			return s.Snapshots.Delete(ctx, st.SessionID)
		})
	}
	return err
}

// Sync 把 st 之后新追加的事件按页流式应用到 st，不累积整段事件切片。
func (s *Store) Sync(ctx context.Context, st *State) error {
	_, err := s.syncPages(ctx, st, false)
	return err
}

// SyncEvents 分页同步投影并返回本次成功重放的事件。重放失败时不返回部分批次。
func (s *Store) SyncEvents(ctx context.Context, st *State) ([]*v1.Event, error) {
	return s.syncPages(ctx, st, true)
}

func (s *Store) syncPages(ctx context.Context, st *State, keep bool) ([]*v1.Event, error) {
	var next *State
	var events []*v1.Event
	for after := st.Seq; ; {
		page, err := s.ReadHistoryPage(ctx, st.SessionID, after, historyPage)
		if err != nil || len(page) == 0 {
			if err != nil {
				return nil, err
			}
			break
		}
		if next == nil {
			next = st.Clone()
		}
		if err := replay(next, page); err != nil {
			return nil, err
		}
		if keep {
			events = append(events, page...)
		}
		after = page[len(page)-1].GetSeq()
		if len(page) < historyPage {
			break
		}
	}
	if next != nil {
		*st = *next
	}
	return events, nil
}

func replay(st *State, events []*v1.Event) error {
	for _, e := range events {
		if st.Created == nil && e.GetSessionId() != st.SessionID {
			return fmt.Errorf("session log identity mismatch")
		}
		if err := st.Apply(e); err != nil {
			return err
		}
		st.RecordTailEvent(e)
	}
	return nil
}

// ErrInvalid 表示事件违反状态机（重试也不会成功）。
var ErrInvalid = tracing.NewError("session_invalid_event", "invalid event")

type invalidError struct{ err error }

func (e invalidError) Error() string   { return e.err.Error() }
func (e invalidError) Unwrap() []error { return []error{ErrInvalid, e.err} }

// ErrGone 表示 Session 已删除。
var ErrGone = eventlog.ErrGone

// SyncAfterConflict 在追加冲突后同步投影；若日志未前进则说明已被删除，返回 ErrGone。
func (s *Store) SyncAfterConflict(ctx context.Context, st *State) error {
	before := st.Seq
	if err := s.Sync(ctx, st); err != nil {
		return err
	}
	if st.Seq == before {
		return ErrGone
	}
	return nil
}

// Commit 在 st.Seq 之后原子追加 events 并应用到 st。
func (s *Store) Commit(ctx context.Context, st *State, events ...*v1.Event) error {
	return s.CommitDecision(ctx, st, Decision{Events: events})
}

// ErrNoSessionTx 表示 Store 没有配置单会话事务提交通道 SessionTx。
var ErrNoSessionTx = tracing.NewError("session_no_session_tx", "session: store has no session tx")

// CommitAndWake 与 Commit 相同，并在追加的同一事务中将 Session 入队唤醒。
func (s *Store) CommitAndWake(ctx context.Context, st *State, events ...*v1.Event) error {
	return s.CommitDecision(ctx, st, Decision{Events: events, Wake: true})
}

func (s *Store) commitScope(st *State) (lifecycle.Scope, error) {
	scope := LifecycleScope(st)
	if scope.BusinessLine == "" || scope.EndUser == "" || scope.SessionID == "" {
		return lifecycle.Scope{}, invalidError{errors.New("append requires an owner")}
	}
	return scope, nil
}

func (s *Store) checkCommit(ctx context.Context, scope lifecycle.Scope) error {
	gone, err := lifecycle.Blocked(ctx, s.Deletions, scope)
	if gone {
		return ErrGone
	}
	return err
}

// PreparedCommit 是将 Decision 校验、编号并派生 Outbox 信封与唤醒意图后的纯提交计划。
type PreparedCommit struct {
	Scope     lifecycle.Scope
	Events    []*v1.Event
	Outbox    []storage.OutboxEnvelope
	Wake      *workqueue.Wake
	NextState *State
}

// PrepareCommit 对非空 Decision 分配事件 ID、校验状态转移并构造声明式提交计划（零存储 I/O）。
func (s *Store) PrepareCommit(st *State, d Decision) (PreparedCommit, error) {
	if len(d.Events) == 0 {
		return PreparedCommit{}, nil
	}
	if e := d.PreserveEventID; e != nil {
		if !slices.Contains(d.Events, e) || !strings.HasPrefix(e.GetId(), "evt_v1_") {
			return PreparedCommit{}, invalidError{errors.New("preallocated event ID must belong to the batch and use evt_v1_ prefix")}
		}
	}
	events := d.Events
	now := timestamppb.New(s.Clock.Now())
	for i, e := range events {
		if e != d.PreserveEventID {
			e.Id = s.IDs()
		}
		e.SessionId, e.Seq, e.Time = st.SessionID, st.Seq+uint64(i)+1, now
	}
	next, envelopes, err := prepareCommit(st, events...)
	if err != nil {
		return PreparedCommit{}, invalidError{err}
	}
	for _, e := range events {
		next.RecordTailEvent(e)
	}
	scope, err := s.commitScope(next)
	if err != nil {
		return PreparedCommit{}, err
	}
	var wake *workqueue.Wake
	if d.Wake {
		w := workqueue.Wake{Class: WorkClass(next), Admission: d.Admission}
		wake = &w
	}
	return PreparedCommit{Scope: scope, Events: events, Outbox: envelopes, Wake: wake, NextState: next}, nil
}

// LoadOrSyncInTx 在声明式事务的只读 SessionView 内按锚点增量同步或完整加载投影。
// 命中已裁剪冷区且缺有效快照时绝不在锁内读对象存储，而是返回 ColdReadRequestError 交由事务外水合后重试。
func (s *Store) LoadOrSyncInTx(ctx context.Context, scope lifecycle.Scope, view storage.SessionView, known *State) (*State, uint64, error) {
	integrated := s.integratedSnapshots()
	if known != nil && known.SessionID == scope.SessionID && known.Created != nil && known.Seq > 0 {
		delta, err := view.SyncProjection(ctx, known.Seq)
		if err != nil {
			return nil, 0, err
		}
		if delta.Deleted {
			return nil, 0, ErrGone
		}
		if delta.AnchorOK {
			if blocked, err := view.Blocked(ctx, resolveOwnerScope(known, scope)); err != nil {
				return nil, 0, err
			} else if blocked {
				return nil, 0, ErrGone
			}
			snapSeq := delta.SnapshotSeq
			if !integrated {
				snapSeq = 0
			}
			return applySyncDelta(known, delta.Events, snapSeq)
		}
	}
	checkColdHydrate := func(err error) error {
		if !errors.Is(err, eventlog.ErrInvalidPage) || s.Archives == nil {
			return err
		}
		segs, lerr := view.ArchiveSegments(ctx)
		if lerr != nil {
			return lerr
		}
		archivedThrough, valErr := validateArchiveSegments(segs)
		if valErr != nil {
			return valErr
		}
		if len(segs) > 0 && archivedThrough > 1 {
			return &ColdReadRequestError{SessionID: scope.SessionID, HydrateState: true}
		}
		return err
	}
	var p eventlog.Projection
	var err error
	if integrated {
		p, err = view.LoadProjection(ctx, s.Snapshots != nil, true)
	} else {
		p, err = readProjectionWithExternalSnapshots(ctx, view, s.Snapshots, scope.SessionID)
	}
	if err != nil {
		return nil, 0, checkColdHydrate(err)
	}
	if p.Deleted {
		return nil, 0, ErrGone
	}
	var st *State
	if p.Snapshot != nil && usableSnapshot(p.Snapshot, scope.SessionID) {
		if decoded, decErr := FromSnapshot(p.Snapshot); decErr == nil {
			st = decoded
		}
	}
	if st == nil {
		if p.Snapshot != nil {
			if p, err = view.LoadProjection(ctx, false, true); err != nil {
				return nil, 0, checkColdHydrate(err)
			}
			if p.Deleted {
				return nil, 0, ErrGone
			}
		}
		st = &State{SessionID: scope.SessionID}
	}
	baseSeq := st.Seq
	if err := replay(st, p.Events); err != nil {
		return nil, 0, err
	}
	metrics.SessionLoadEvents.WithLabelValues().Observe(float64(len(p.Events)))
	if checkScope := resolveOwnerScope(st, scope); p.Live != checkScope {
		if blocked, err := view.Blocked(ctx, checkScope); err != nil {
			return nil, 0, err
		} else if blocked {
			return nil, 0, ErrGone
		}
	}
	return st, baseSeq, nil
}

func viewReadPage(ctx context.Context, view storage.SessionView, sid string) func(uint64, int) ([]*v1.Event, error) {
	return func(after uint64, limit int) ([]*v1.Event, error) {
		rows, err := view.ReadEvents(ctx, after, limit)
		if err != nil {
			return nil, err
		}
		if (limit > 0 && len(rows) > limit) || !eventlog.Contiguous(rows, sid, after) {
			return nil, eventlog.ErrInvalidPage
		}
		return rows, nil
	}
}

func readProjectionWithExternalSnapshots(ctx context.Context, view storage.SessionView, snaps Snapshots, sid string) (eventlog.Projection, error) {
	read := viewReadPage(ctx, view, sid)
	return readProjectionAll(ctx, snaps, sid, func(after uint64) ([]*v1.Event, error) { return read(after, 0) })
}

// ReadHistoryPageInTx 在只读 SessionView 内读取历史事件页。
// 命中已裁剪冷区时先检查 ctx 中的锁外预取缓存并用热视图核验锚点与热尾，未命中或遇并发归档水位推进时返回 ColdReadRequestError 退锁重预取。
func (s *Store) ReadHistoryPageInTx(ctx context.Context, sid string, view storage.SessionView, after uint64, limit int) ([]*v1.Event, error) {
	readHot := viewReadPage(ctx, view, sid)
	rows, err := readHot(after, limit)
	if err == nil || !errors.Is(err, eventlog.ErrInvalidPage) || s.Archives == nil {
		return rows, err
	}
	if pf, ok := findPrefetchedColdPage(ctx, sid, after, limit); ok {
		spliced, spliceErr := spliceColdWithHotTail(readHot, pf.events, pf.coldAnchorThru, pf.anchorEvent, limit)
		if errors.Is(spliceErr, eventlog.ErrInvalidPage) {
			segs, segErr := view.ArchiveSegments(ctx)
			if segErr != nil {
				return nil, segErr
			}
			latestThru, valErr := validateArchiveSegments(segs)
			if valErr != nil {
				return nil, valErr
			}
			if latestThru > pf.coldAnchorThru {
				return nil, &ColdReadRequestError{SessionID: sid, After: after, Limit: limit}
			}
		}
		return spliced, spliceErr
	}
	segs, segErr := view.ArchiveSegments(ctx)
	if segErr != nil {
		return nil, segErr
	}
	archivedThrough, valErr := validateArchiveSegments(segs)
	if valErr != nil {
		return nil, valErr
	}
	if len(segs) == 0 || archivedThrough <= after {
		return nil, err
	}
	return nil, &ColdReadRequestError{SessionID: sid, After: after, Limit: limit}
}

// CommitDecision 只尝试一次。所有持久写入统一通过单一 SessionTx 事务通道提交。
func (s *Store) CommitDecision(ctx context.Context, st *State, d Decision) error {
	if len(d.Events) == 0 {
		return nil
	}
	if s.SessionTx == nil {
		return ErrNoSessionTx
	}
	prepared, err := s.PrepareCommit(st, d)
	if err != nil {
		return err
	}
	if !s.DeletionsIntegrated(s.Deletions) {
		if err := s.checkCommit(ctx, prepared.Scope); err != nil {
			return err
		}
	}
	_, err = s.SessionTx.Transact(ctx, prepared.Scope, func(context.Context, storage.SessionView) (storage.SessionCommit, error) {
		return storage.SessionCommit{
			Scope:       prepared.Scope,
			ExpectedSeq: st.Seq,
			Events:      prepared.Events,
			Outbox:      prepared.Outbox,
			Wake:        prepared.Wake,
		}, nil
	})
	if err != nil {
		if errors.Is(err, storage.ErrConflict) && !errors.Is(err, eventlog.ErrConflict) {
			return errors.Join(eventlog.ErrConflict, err)
		}
		return err
	}
	*st = *prepared.NextState
	return nil
}

// Decision 是一次决策的结果：要追加的事件，以及是否在同一事务中唤醒 Session。
type Decision struct {
	Events          []*v1.Event
	Wake            bool
	Admission       workqueue.Admission // 仅在开启新交互执行时设置
	PreserveEventID *v1.Event           // 批次中已用 ids.Generator.ForSession 预分配 ID 的事件
}

// MaxCommitRetries 是乐观并发冲突后重新决策的次数上限。
const MaxCommitRetries = 16

// ErrTooManyConflicts 表示连续 MaxCommitRetries 次冲突。
var ErrTooManyConflicts = tracing.NewError("session_too_many_conflicts", "too many commit conflicts")

// Update 以 st 为起点执行"决策-提交"循环，遇冲突则 SyncAfterConflict 后重新决策。
func (s *Store) Update(ctx context.Context, st *State, decide func(*State) (Decision, error)) error {
	_, err := s.UpdateEvents(ctx, st, decide)
	return err
}

// UpdateEvents 与 Update 相同，并返回本次成功提交的事件列表。
func (s *Store) UpdateEvents(ctx context.Context, st *State, decide func(*State) (Decision, error)) ([]*v1.Event, error) {
	for range MaxCommitRetries {
		d, err := decide(st)
		if err != nil {
			return nil, err
		}
		if err = s.CommitDecision(ctx, st, d); err == nil {
			return d.Events, nil
		}
		if !errors.Is(err, eventlog.ErrConflict) {
			return nil, err
		}
		metrics.CommitConflicts.WithLabelValues().Inc()
		if err := s.SyncAfterConflict(ctx, st); err != nil {
			return nil, err
		}
	}
	return nil, fmt.Errorf("%w: session %s", ErrTooManyConflicts, st.SessionID)
}

const historyPage = 512

// ScanLog 按页读取 Session 的全部日志，逐个交给 fn；fn 返回 false 时停止。
func ScanLog(ctx context.Context, log eventlog.Log, sessionID string, fn func(*v1.Event) bool) error {
	for after := uint64(0); ; {
		page, err := eventlog.ReadPage(ctx, log, sessionID, after, historyPage)
		if err != nil {
			return err
		}
		for _, e := range page {
			if !fn(e) {
				return nil
			}
			after = e.GetSeq()
		}
		if len(page) < historyPage {
			return nil
		}
	}
}
