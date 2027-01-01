package session

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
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
	Log   eventlog.Log
	IDs   ids.Generator
	Clock clock.Clock

	// Snapshots 非空时，Load 从最新快照加上其后的日志恢复投影；加载时若快照之后的事件
	// 达到 SnapshotEvery 条，就写入新快照。默认首轮错峰，之后每 200 条一次。
	Snapshots     Snapshots
	SnapshotEvery int
	// DisableSnapshotWrite 用于事务内的 Store 副本，确保回调直接调用 Load 也不会写回。
	DisableSnapshotWrite bool
	// Deletions 非空时，写入快照、普通信封或交互索引后复查删除记录。
	Deletions lifecycle.TombstoneReader
	// Outbox 与 Log 共用提交契约；这里只负责写后删除复查。
	Outbox outbox.Store
	// Interactions 与事件一起写入；这里只负责写后删除复查。
	Interactions interaction.Store
	// Waking 是与 Log 同一存储的原子"追加并入队"，供 CommitAndWake 使用；为 nil 时 CommitAndWake 报错。
	Waking eventlog.WakingLog
	// Archives 与 Blobs 非空时启用封存冷归档与透明历史回放（Fail-Closed SHA-256 校验）。
	Archives storage.ArchiveStore
	Blobs    blob.Store
	// MaxArchiveSegmentBytes 限制单个冷归档段的读写硬上限；<= 0 时使用 DefaultMaxArchiveSegmentBytes。
	MaxArchiveSegmentBytes int64
	// ArchiveStageTTL 控制冷段上传 staging 租约时长；超期且未提交的冷对象由后台对账安全围栏并回收。<= 0 时使用 DefaultArchiveStageTTL。
	ArchiveStageTTL time.Duration
}

// TransactionView 让事务内的读写共用日志和快照源，写回快照与删除复查由事务边界负责。
func (s *Store) TransactionView() *Store {
	if s.DisableSnapshotWrite && s.Interactions == nil && s.Outbox == nil {
		return s
	}
	view := *s
	view.DisableSnapshotWrite = true
	view.Interactions, view.Outbox = nil, nil
	return &view
}

// IntegratedSnapshots 报告日志能否在同一次读取中使用配置的快照源。
func IntegratedSnapshots(log eventlog.Log, snaps Snapshots) bool {
	if snaps == nil {
		return true
	}
	intg, ok := snaps.(storage.SnapshotLogIntegrator)
	return ok && intg.IntegratedWithLog(log)
}

// CoversDeletions 报告日志是否与指定的删除记录使用同一存储边界。
func (s *Store) CoversDeletions(d lifecycle.TombstoneReader) bool {
	guard, ok := s.Log.(eventlog.DeletionGuard)
	return ok && guard.CoversDeletions(d)
}

// Load 读取 Session 并投影。Session 不存在时返回 Seq 为 0 的空状态；已标墓碑但尚未清理日志的会话仍会完整重放，供 Janitor 等内部流程使用。
func (s *Store) Load(ctx context.Context, sessionID string) (*State, error) {
	st, baseSeq, visibility, err := s.loadReadOnly(ctx, sessionID, false)
	if err != nil {
		return nil, err
	}
	if !visibility.Deleted && ctx.Err() == nil {
		// 快照仅是投影加速缓存，写回遇锁竞争或瞬时失败不得阻断读请求。
		_ = s.SnapshotIfDue(ctx, st, baseSeq)
	}
	return st, nil
}

// LifecycleScope 从会话自身取归属，不接收订阅者或外部决策器给出的用户身份。
func (st *State) LifecycleScope() lifecycle.Scope {
	return lifecycle.Scope{SessionID: st.SessionID, BusinessLine: st.Created.GetBusinessLine(), EndUser: st.Created.GetEndUser()}
}

// LoadLive 在发布投影或写回快照前核对权威删除记录。只有同一存储的联合查询才能代替复查。
func (s *Store) LoadLive(ctx context.Context, sessionID string, deletions lifecycle.TombstoneReader) (*State, error) {
	st, baseSeq, visibility, err := s.loadReadOnly(ctx, sessionID, true)
	if err != nil {
		return nil, err
	}
	if visibility.Deleted {
		return nil, ErrGone
	}
	if deletions != nil {
		scope := st.LifecycleScope()
		var gone bool
		switch {
		case visibility.Live.SessionID != sessionID || !s.CoversDeletions(deletions):
			gone, err = lifecycle.Blocked(ctx, deletions, scope)
		case visibility.Live != scope:
			gone, err = lifecycle.EndUserDeleted(ctx, deletions, scope.BusinessLine, scope.EndUser)
		}
		if err != nil {
			return nil, err
		}
		if gone {
			return nil, ErrGone
		}
	}
	if ctx.Err() == nil {
		// 快照仅是投影加速缓存，写回遇锁竞争或瞬时失败不得阻断读请求。
		_ = s.SnapshotIfDue(ctx, st, baseSeq)
	}
	return st, nil
}

// LoadReadOnly 与 Load 共用锚点校验和重放，但不写快照或复查删除记录。
// 返回的基准序号是实际采用的快照序号，全量重放时为 0。
func (s *Store) LoadReadOnly(ctx context.Context, sessionID string) (*State, uint64, error) {
	st, baseSeq, visibility, err := s.loadReadOnly(ctx, sessionID, true)
	if visibility.Deleted {
		return nil, 0, ErrGone
	}
	return st, baseSeq, err
}

// LoadOrSyncReadOnly 在 known 有效且日志支持 SyncProjection 时，用单次 SQL 往返核验锚点、
// 墓碑与槽位围栏并仅重放增量事件；否则退回 LoadReadOnly。
func (s *Store) LoadOrSyncReadOnly(ctx context.Context, scope lifecycle.Scope, known *State) (*State, uint64, error) {
	// 无锚点时只能重新读取。不能把上一次增量查询的归属校验带到新的读取视图。
	full := func() (*State, uint64, error) {
		st, base, visibility, err := s.loadReadOnly(ctx, scope.SessionID, true)
		if err != nil {
			return nil, 0, err
		}
		if visibility.Deleted {
			return nil, 0, ErrGone
		}
		if scope.EndUser != "" && (visibility.Live != scope || !s.CoversDeletions(s.Deletions)) {
			if gone, err := lifecycle.EndUserDeleted(ctx, s.Deletions, scope.BusinessLine, scope.EndUser); err != nil {
				return nil, 0, err
			} else if gone {
				return nil, 0, ErrGone
			}
		}
		return st, base, nil
	}
	loader, ok := s.Log.(eventlog.ProjectionLoader)
	if !ok || !IntegratedSnapshots(s.Log, s.Snapshots) || known == nil || known.SessionID != scope.SessionID || known.Created == nil || known.Seq == 0 {
		return full()
	}
	delta, err := loader.SyncProjection(ctx, scope, known.Seq)
	if err != nil {
		return nil, 0, err
	}
	if delta.Deleted {
		return nil, 0, ErrGone
	}
	if !delta.AnchorOK {
		return full()
	}
	st := known.Clone()
	if err := replay(st, delta.Events); err != nil {
		return nil, 0, err
	}
	if len(delta.Events) > 0 {
		metrics.SessionLoadEvents.WithLabelValues().Observe(float64(len(delta.Events)))
	}
	return st, delta.SnapshotSeq, nil
}

func (s *Store) loadReadOnly(ctx context.Context, sessionID string, skipIfDeleted bool) (*State, uint64, eventlog.Visibility, error) {
	st, events, visibility, err := s.readProjection(ctx, sessionID, skipIfDeleted)
	if err != nil {
		return nil, 0, eventlog.Visibility{}, err
	}
	if visibility.Deleted && skipIfDeleted {
		return &State{SessionID: sessionID}, 0, visibility, nil
	}
	baseSeq := st.Seq
	if err := replay(st, events); err != nil {
		return nil, 0, eventlog.Visibility{}, err
	}
	metrics.SessionLoadEvents.WithLabelValues().Observe(float64(len(events)))
	return st, baseSeq, visibility, nil
}

// SnapshotIfDue 按 LoadReadOnly 返回的基准序号计算增量，包含随后提交的事件。
// 只能在事务外对已提交的投影调用。
func (s *Store) SnapshotIfDue(ctx context.Context, st *State, baseSeq uint64) error {
	if s.DisableSnapshotWrite || s.Snapshots == nil || st == nil || st.Created == nil || st.Seq <= baseSeq {
		return nil
	}
	every := s.SnapshotEvery
	if every <= 0 {
		every = 200
		if baseSeq == 0 {
			// 批量启动的会话按 ID 固定错开首次快照，避开短会话，且不延长重放上限。
			const first = 40
			every = first + int(crc32.ChecksumIEEE([]byte(st.SessionID))%uint32(every-first+1))
		}
	}
	if st.Seq-baseSeq >= uint64(every) {
		return s.putSnapshot(ctx, st)
	}
	return nil
}

func usableSnapshot(snap *v1.SessionSnapshot, sid string) bool {
	return snap.GetSessionId() == sid && snap.GetSeq() > 0 && snap.GetCreated() != nil
}

// ReadLogProjection 供单库与路由器没有联合查询时使用。锚点或增量不可信时退回完整日志。
// 删除后残留的快照不能让会话复活，读取故障也不能视为缓存未命中。
func ReadLogProjection(ctx context.Context, log eventlog.Log, snaps Snapshots, sid string) (eventlog.Projection, error) {
	if snaps != nil {
		snap, err := snaps.Get(ctx, sid)
		if err != nil && !errors.Is(err, ErrSnapshotCorrupt) {
			return eventlog.Projection{}, err
		}
		if err == nil && usableSnapshot(snap, sid) {
			rows, err := eventlog.ReadAll(ctx, log, sid, snap.GetSeq()-1)
			if err != nil && !errors.Is(err, eventlog.ErrInvalidPage) {
				return eventlog.Projection{}, err
			}
			if len(rows) > 0 {
				return eventlog.Projection{Snapshot: snap, Events: rows[1:]}, nil
			}
		}
	}
	rows, err := eventlog.ReadAll(ctx, log, sid, 0)
	return eventlog.Projection{Events: rows}, err
}

// 联合查询也必须核对快照身份与版本。投影不兼容时只重试一次无快照查询，
// 取重试返回的可见性，不能沿用前一次读取的归属证明。
func (s *Store) readProjection(ctx context.Context, sid string, skipIfDeleted bool) (*State, []*v1.Event, eventlog.Visibility, error) {
	loader, integrated := s.Log.(eventlog.ProjectionLoader)
	include := s.Snapshots != nil && (!integrated || IntegratedSnapshots(s.Log, s.Snapshots))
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
		// 无可用快照且热前缀已裁剪时，从逻辑日志重建。不能沿用失败查询的可见性证明。
		if errors.Is(err, eventlog.ErrInvalidPage) && s.Archives != nil {
			manifest, found, lookupErr := s.Archives.GetManifest(ctx, sid)
			if lookupErr != nil {
				return nil, nil, eventlog.Visibility{}, lookupErr
			}
			if found && manifest.SessionID == sid && manifest.ArchivedThroughSeq > 1 {
				p = eventlog.Projection{}
				p.Events, err = s.readArchivedPage(ctx, manifest, 0, 0)
			}
		}
		if err != nil {
			return nil, nil, eventlog.Visibility{}, err
		}
		if p.Snapshot == nil || (p.Deleted && skipIfDeleted) {
			return &State{SessionID: sid}, p.Events, p.Visibility, nil
		}
		if !include {
			return nil, nil, eventlog.Visibility{}, ErrSnapshotCorrupt
		}
		if usableSnapshot(p.Snapshot, sid) {
			if st, err := FromSnapshot(p.Snapshot); err == nil {
				return st, p.Events, p.Visibility, nil
			}
		}
		include = false
	}
}

func (s *Store) putSnapshot(ctx context.Context, st *State) error {
	snap := st.Snapshot()
	if snap == nil {
		return fmt.Errorf("cannot snapshot unpaired ScheduleFired")
	}
	if err := s.Snapshots.Put(ctx, snap); err != nil {
		return err
	}
	_, err := lifecycle.Recheck(context.WithoutCancel(ctx), s.Deletions, st.SessionID, func(ctx context.Context) error {
		return s.Snapshots.Delete(ctx, st.SessionID)
	})
	return err
}

// Sync 把 st 之后新追加的事件应用到 st。
func (s *Store) Sync(ctx context.Context, st *State) error {
	_, err := s.SyncEvents(ctx, st)
	return err
}

// SyncEvents 同步投影并返回本次成功重放的事件。事件与投影可能共享数据，调用方只读。
// 重放失败时不返回部分批次，避免根据未校验完的事件发出提醒。
func (s *Store) SyncEvents(ctx context.Context, st *State) ([]*v1.Event, error) {
	events, err := s.ReadHistoryPage(ctx, st.SessionID, st.Seq, 0)
	if err != nil {
		return nil, err
	}
	if len(events) == 0 {
		return nil, replay(st, events)
	}
	// 整批成功后才推进游标，否则下次同步会跳过本批前半段的提醒。
	next := st.Clone()
	if err := replay(next, events); err != nil {
		return nil, err
	}
	*st = *next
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
		st.recordTailEvent(e)
	}
	if st.pendingSchedule != nil {
		return fmt.Errorf("unpaired ScheduleFired")
	}
	return nil
}

// ErrInvalid 表示事件违反状态机（如调用已有结果、Run 已终态）：与存储故障不同，同样的写入重试也不会成功。
// Commit 返回的校验错误满足 errors.Is(err, ErrInvalid)，错误文本不变。
var ErrInvalid = tracing.NewError("session_invalid_event", "invalid event")

type invalidError struct{ err error }

func (e invalidError) Error() string   { return e.err.Error() }
func (e invalidError) Unwrap() []error { return []error{ErrInvalid, e.err} }

// ErrGone 表示 Session 已删除：追加冲突后同步发现日志变短，或写后复查发现删除记录。
var ErrGone = eventlog.ErrGone

// SyncAfterConflict 在追加冲突后同步投影。冲突必然意味着日志前进了；若同步没有读到新事件，
// 日志只可能已被删除，返回 ErrGone，调用方应放弃而不是重试。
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
// 事件违反状态机时返回校验错误（ErrInvalid）；日志已前进时返回 eventlog.ErrConflict，st 不变，
// 调用方应 Sync 后重新决策。
func (s *Store) Commit(ctx context.Context, st *State, events ...*v1.Event) error {
	return s.CommitDecision(ctx, st, Decision{Events: events})
}

// ErrNoWaking 表示 Store 没有配置 Waking：CommitAndWake 不退回"先追加、再入队"两步。
var ErrNoWaking = tracing.NewError("session_no_waking_log", "session: store has no waking log")

// CommitAndWake 与 Commit 相同，并在追加的同一事务中把 Session 以写入后的工作类别入队。
// 用于需要 Worker 随后推进的外部写入：输入、审批、回答、Node 结果。Worker 自己的提交不用它：Worker 提交
// RunSuspended 后紧接着 Park，此时入队会使 Park 失效。
func (s *Store) CommitAndWake(ctx context.Context, st *State, events ...*v1.Event) error {
	return s.CommitDecision(ctx, st, Decision{Events: events, Wake: true})
}

func (s *Store) commitScope(st *State) (lifecycle.Scope, error) {
	scope := st.LifecycleScope()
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
	Outbox    []outbox.Envelope
	Wake      *workqueue.Wake
	NextState *State
}

// PrepareCommit 对非空 Decision 分配事件 ID、校验状态转移并构造声明式提交计划（零存储 I/O）。
func (s *Store) PrepareCommit(st *State, d Decision) (PreparedCommit, error) {
	if len(d.Events) == 0 {
		return PreparedCommit{}, nil
	}
	if d.Wake && s.Waking == nil {
		return PreparedCommit{}, ErrNoWaking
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
	next, envelopes, err := st.prepareCommit(events...)
	if err != nil {
		return PreparedCommit{}, invalidError{err}
	}
	for _, e := range events {
		next.recordTailEvent(e)
	}
	scope, err := s.commitScope(next)
	if err != nil {
		return PreparedCommit{}, err
	}
	var wake *workqueue.Wake
	if d.Wake {
		w := workqueue.Wake{Class: next.WorkClass(), Admission: d.Admission}
		wake = &w
	}
	return PreparedCommit{
		Scope:     scope,
		Events:    events,
		Outbox:    envelopes,
		Wake:      wake,
		NextState: next,
	}, nil
}

// LoadOrSyncInTx 在声明式事务的只读 SessionView 内按锚点增量同步或完整加载投影。
// 当 Store.Snapshots 被替换为外部非集成实例时，显式回退至 s.Snapshots.Get + view.ReadEvents，避免误读底层快照。
func (s *Store) LoadOrSyncInTx(ctx context.Context, scope lifecycle.Scope, view storage.SessionView, known *State) (*State, uint64, error) {
	integrated := s.Snapshots == nil || IntegratedSnapshots(s.Log, s.Snapshots)
	if integrated && known != nil && known.SessionID == scope.SessionID && known.Created != nil && known.Seq > 0 {
		delta, err := view.SyncProjection(ctx, known.Seq)
		if err != nil {
			return nil, 0, err
		}
		if delta.Deleted {
			return nil, 0, ErrGone
		}
		if delta.AnchorOK {
			st := known.Clone()
			if err := replay(st, delta.Events); err != nil {
				return nil, 0, err
			}
			if len(delta.Events) > 0 {
				metrics.SessionLoadEvents.WithLabelValues().Observe(float64(len(delta.Events)))
			}
			return st, delta.SnapshotSeq, nil
		}
	}
	var p eventlog.Projection
	var err error
	if integrated {
		p, err = view.LoadProjection(ctx, s.Snapshots != nil, true)
	} else {
		p, err = readProjectionWithExternalSnapshots(ctx, view, s.Snapshots, scope.SessionID)
	}
	if errors.Is(err, eventlog.ErrInvalidPage) && s.Archives != nil {
		manifest, found, lookupErr := s.Archives.GetManifest(ctx, scope.SessionID)
		if lookupErr != nil {
			return nil, 0, lookupErr
		}
		if found && manifest.SessionID == scope.SessionID && manifest.ArchivedThroughSeq > 1 {
			p = eventlog.Projection{}
			p.Events, err = s.readArchivedPage(ctx, manifest, 0, 0)
		}
	}
	if err != nil {
		return nil, 0, err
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
			p, err = view.LoadProjection(ctx, false, true)
			if err != nil {
				return nil, 0, err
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
	if scope.EndUser != "" && (p.Live != scope || !s.CoversDeletions(s.Deletions)) {
		if gone, err := lifecycle.EndUserDeleted(ctx, s.Deletions, scope.BusinessLine, scope.EndUser); err != nil {
			return nil, 0, err
		} else if gone {
			return nil, 0, ErrGone
		}
	}
	return st, baseSeq, nil
}

func readProjectionWithExternalSnapshots(ctx context.Context, view storage.SessionView, snaps Snapshots, sid string) (eventlog.Projection, error) {
	if snaps != nil {
		snap, err := snaps.Get(ctx, sid)
		if err != nil && !errors.Is(err, ErrSnapshotCorrupt) {
			return eventlog.Projection{}, err
		}
		if err == nil && usableSnapshot(snap, sid) {
			rows, err := view.ReadEvents(ctx, snap.GetSeq()-1, 0)
			if err != nil && !errors.Is(err, eventlog.ErrInvalidPage) {
				return eventlog.Projection{}, err
			}
			if eventlog.Contiguous(rows, sid, snap.GetSeq()-1) && len(rows) > 0 {
				return eventlog.Projection{Snapshot: snap, Events: rows[1:]}, nil
			}
		}
	}
	rows, err := view.ReadEvents(ctx, 0, 0)
	if err != nil {
		return eventlog.Projection{}, err
	}
	if !eventlog.Contiguous(rows, sid, 0) {
		return eventlog.Projection{}, eventlog.ErrInvalidPage
	}
	return eventlog.Projection{Events: rows}, nil
}

// ReadHistoryPageInTx 在只读 SessionView 内透明读取历史事件页（含封存冷归档前缀）。
func (s *Store) ReadHistoryPageInTx(ctx context.Context, sid string, view storage.SessionView, after uint64, limit int) ([]*v1.Event, error) {
	rows, err := view.ReadEvents(ctx, after, limit)
	if err == nil {
		if (limit > 0 && len(rows) > limit) || !eventlog.Contiguous(rows, sid, after) {
			err = eventlog.ErrInvalidPage
		} else {
			return rows, nil
		}
	}
	if !errors.Is(err, eventlog.ErrInvalidPage) || s.Archives == nil {
		return nil, err
	}
	manifest, found, lookupErr := s.Archives.GetManifest(ctx, sid)
	if lookupErr != nil {
		return nil, lookupErr
	}
	if !found || manifest.SessionID != sid || manifest.ArchivedThroughSeq <= after {
		return nil, err
	}
	return s.readArchivedPage(ctx, manifest, after, limit)
}

// CommitDecision 只尝试一次。调用方在有其他写入的事务中遇到冲突时必须回滚整个事务。
func (s *Store) CommitDecision(ctx context.Context, st *State, d Decision) error {
	if len(d.Events) == 0 {
		return nil
	}
	if d.Wake && s.Waking == nil {
		return ErrNoWaking
	}
	if e := d.PreserveEventID; e != nil {
		if !slices.Contains(d.Events, e) || !strings.HasPrefix(e.GetId(), "evt_v1_") {
			return invalidError{errors.New("preallocated event ID must belong to the batch and use evt_v1_ prefix")}
		}
	}
	events := d.Events
	now := timestamppb.New(s.Clock.Now())
	// seq 每次按当前投影重新编号：冲突后同步、以同一批事件重试时，上一次的编号已经过时。
	for i, e := range events {
		if e != d.PreserveEventID {
			e.Id = s.IDs()
		}
		e.SessionId, e.Seq, e.Time = st.SessionID, st.Seq+uint64(i)+1, now
	}
	next, envelopes, err := st.prepareCommit(events...)
	if err != nil {
		return invalidError{err}
	}
	guard, _ := s.Log.(eventlog.DeletionGuard)
	if d.Wake {
		guard, _ = s.Waking.(eventlog.DeletionGuard)
	}
	covered := guard != nil && guard.CoversDeletions(s.Deletions)
	// 从已验证的创建事件取得身份。包括首次创建、普通输入和定时任务，决策方无权关闭核验。
	scope, err := s.commitScope(next)
	if err != nil {
		return err
	}
	// 独立的删除记录需要单独核验，存储自身仍须在实际提交时检查本库屏障。
	if !covered {
		if err := s.checkCommit(ctx, scope); err != nil {
			return err
		}
	}
	if d.Wake {
		wake := workqueue.Wake{Class: next.WorkClass(), Admission: d.Admission}
		_, err = s.Waking.AppendAndEnqueue(ctx, scope, st.Seq, wake, envelopes, events...)
	} else {
		_, err = s.Log.Append(ctx, scope, st.Seq, envelopes, events...)
	}
	guarded := err == nil && covered
	// 丢响应也可能已经提交；复查不能只放在成功返回的分支，且不能继承已取消的请求。
	if !guarded && (s.Interactions != nil || s.Outbox != nil && len(envelopes) > 0) {
		gone, recheckErr := lifecycle.Recheck(context.WithoutCancel(ctx), s.Deletions, st.SessionID, func(ctx context.Context) error {
			var cleanup error
			if s.Outbox != nil && len(envelopes) > 0 {
				cleanup = s.Outbox.DeleteSession(ctx, st.SessionID)
			}
			if s.Interactions != nil {
				cleanup = errors.Join(cleanup, s.Interactions.DeleteSession(ctx, st.SessionID))
			}
			return cleanup
		})
		if gone {
			return errors.Join(ErrGone, recheckErr)
		}
		if recheckErr != nil {
			return errors.Join(err, recheckErr)
		}
	}
	if err != nil {
		return err
	}
	if !covered && scope.EndUser != "" {
		if gone, err := lifecycle.EndUserDeleted(ctx, s.Deletions, scope.BusinessLine, scope.EndUser); err != nil {
			return err
		} else if gone {
			return ErrGone
		}
	}
	for _, e := range events {
		next.recordTailEvent(e)
	}
	// 追加成功且删除复查通过后，才发布已校验的投影。失败路径保留原投影。
	*st = *next
	return nil
}

// Decision 是一次决策的结果：要追加的事件，以及是否在同一事务中唤醒 Session（CommitAndWake）。
type Decision struct {
	Events []*v1.Event
	Wake   bool
	// Admission 是本次唤醒的入队限制，只在开启新交互执行时设置。
	Admission workqueue.Admission
	// PreserveEventID 是批次中已用 ids.Generator.ForSession 分配 ID 的事件。
	PreserveEventID *v1.Event
}

// MaxCommitRetries 是乐观并发冲突后重新决策的次数上限。
const MaxCommitRetries = 16

// ErrTooManyConflicts 表示连续 MaxCommitRetries 次冲突（包装时带 Session ID）。
var ErrTooManyConflicts = tracing.NewError("session_too_many_conflicts", "too many commit conflicts")

// Update 以 st 为起点执行"决策-提交"循环：decide 看着当前投影决定事件；提交遇到 eventlog.ErrConflict 时
// SyncAfterConflict 后重新 decide。decide 返回 error 时立即停止并原样返回；返回零个事件时不写、返回 nil。
// SyncAfterConflict 的 ErrGone 与 Commit 的校验错误（ErrInvalid）原样返回，由调用方按各自策略处理。
// 每次冲突递增 metrics.CommitConflicts。
//
// 冲突后必须重新决策而不是重放同一批事件：冲突意味着别人改变了投影（如 Run 已被中断、提问已被回答），
// 原来的决定可能已不成立。协议集中在这里，各写入方只描述"看到这个状态时写什么"。
func (s *Store) Update(ctx context.Context, st *State, decide func(*State) (Decision, error)) error {
	_, err := s.UpdateEvents(ctx, st, decide)
	return err
}

// UpdateEvents 与 Update 相同，并返回本次成功提交的事件列表，避免调用方再读日志发通知。
func (s *Store) UpdateEvents(ctx context.Context, st *State, decide func(*State) (Decision, error)) ([]*v1.Event, error) {
	for range MaxCommitRetries {
		d, err := decide(st)
		if err != nil {
			return nil, err
		}
		err = s.CommitDecision(ctx, st, d)
		if err == nil {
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

// historyPage 是扫描日志时每页读取的事件数。
const historyPage = 512

// ScanLog 按页读取 Session 的全部日志，逐个交给 fn；fn 返回 false 时停止。用于投影不再保留明细的历史查询
// （如 Janitor 的设备清除），这些路径罕见或在后台，不在活跃推进的代价之内。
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

// WorkClass 返回 Session 唤醒时对应的工作队列优先级。
func (s *State) WorkClass() workqueue.Class {
	if s == nil {
		return workqueue.Class{Priority: workqueue.Interactive}
	}
	var w workqueue.Work
	if a := s.Active(); a != nil {
		turns := math.MaxInt
		if a.StateRev <= math.MaxInt {
			turns = int(a.StateRev)
		}
		w = workqueue.Work{Turns: turns, Resume: a.Resume}
	}
	return workqueue.Classify(s.Created.GetBusinessLine(), w)
}
