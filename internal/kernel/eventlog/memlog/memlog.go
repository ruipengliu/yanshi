// Package memlog 是 eventlog.Log 的进程内实现，用于单二进制模式与测试。
package memlog

import (
	"context"
	"errors"
	"sync"

	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/memoutbox"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/memqueue"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type Log struct {
	mu             sync.Mutex
	sessions       map[string]*stream
	archives       map[string]storage.ArchiveManifest
	archiveObjects map[string]storage.ArchiveObject
	deletions      *lifecycle.MemDeletions
	inputs         eventlog.InputIndexStore
	interactions   *eventlog.MemInteractionIndex
	snapshots      storage.SnapshotStore
}

type stream struct {
	// baseSeq 是 events[0] 之前已裁剪的最高序号；events[0].Seq == baseSeq + 1。
	baseSeq uint64
	events  []*v1.Event
	// changed 在每次追加后关闭并替换，用于唤醒 Wait。
	changed chan struct{}
}

func New() *Log { return NewWithOutbox(memoutbox.New()) }

func NewWithOutbox(o *memoutbox.Store) *Log {
	return NewWithStores(lifecycle.NewMemDeletionsWithOutbox(o), eventlog.NewMemInputIndex())
}

// NewWithStores 让追加、索引、信封和删除共用提交边界。
func NewWithStores(d *lifecycle.MemDeletions, inputs eventlog.InputIndexStore) *Log {
	return &Log{
		sessions:       map[string]*stream{},
		archives:       map[string]storage.ArchiveManifest{},
		archiveObjects: map[string]storage.ArchiveObject{},
		deletions:      d,
		inputs:         inputs,
		interactions:   eventlog.NewMemInteractionIndex(),
	}
}

// WithSnapshots 关联内存快照存储，使封存归档裁剪热事件前缀时同步写入锚点快照。
func (l *Log) WithSnapshots(snaps storage.SnapshotStore) *Log {
	l.snapshots = snaps
	return l
}

// WithInputIndex 在装配日志时设置索引。
func (l *Log) WithInputIndex(inputs eventlog.InputIndexStore) *Log {
	l.inputs = inputs
	return l
}

// InputIndex 提供随日志维护的索引，供直接装配内存日志的调用方复用。
func (l *Log) InputIndex() eventlog.InputIndexStore { return l.inputs }

// InteractionIndex 提供随日志维护的交互索引。
func (l *Log) InteractionIndex() eventlog.InteractionIndexStore { return l.interactions }

// CoversDeletions 报告日志是否与指定的删除记录共用同一个内存存储实例。
func (l *Log) CoversDeletions(d lifecycle.TombstoneReader) bool {
	return d != nil && l.deletions == d
}

var _ eventlog.Log = (*Log)(nil)

func (l *Log) stream(id string) *stream {
	s := l.sessions[id]
	if s == nil {
		s = &stream{changed: make(chan struct{})}
		l.sessions[id] = s
	}
	return s
}

func (l *Log) Append(ctx context.Context, scope lifecycle.Scope, expectedSeq uint64, envelopes []outbox.Envelope, events ...*v1.Event) (uint64, error) {
	sessionID := scope.SessionID
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := eventlog.ValidateAppend(scope, expectedSeq, len(events), envelopes); err != nil {
		return 0, err
	}
	// 与持久化实现一致：无法序列化的事件（如含非法 UTF-8）一律拒绝，而不是只在内存中存在。
	for _, e := range events {
		if _, err := proto.Marshal(e); err != nil {
			return 0, err
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	var head uint64
	if s := l.sessions[sessionID]; s != nil {
		head = s.baseSeq + uint64(len(s.events))
	}
	if head != expectedSeq {
		return 0, eventlog.ErrConflict
	}
	err := l.deletions.CommitLive(ctx, scope, head+uint64(len(events)), envelopes, func() error {
		if err := l.interactions.CommitAppend(sessionID, expectedSeq, events, func() error {
			if idx, ok := l.inputs.(interface {
				IndexAppend(context.Context, string, uint64, []*v1.Event) error
			}); ok {
				return idx.IndexAppend(ctx, sessionID, expectedSeq, events)
			}
			return nil
		}); err != nil {
			return err
		}
		s := l.stream(sessionID)
		for i, e := range events {
			e.SessionId = sessionID
			e.Seq = expectedSeq + uint64(i) + 1
			s.events = append(s.events, proto.Clone(e).(*v1.Event))
		}
		if len(events) > 0 {
			close(s.changed)
			s.changed = make(chan struct{})
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return head + uint64(len(events)), nil
}

// Waking 返回日志与 q 的原子组合（eventlog.WakingLog）：追加在队列锁内完成，成功才入队。
func (l *Log) Waking(q *memqueue.Queue) eventlog.WakingLog { return waking{l: l, q: q} }

type waking struct {
	l *Log
	q *memqueue.Queue
}

func (w waking) AppendAndEnqueue(ctx context.Context, scope lifecycle.Scope, expectedSeq uint64, wake workqueue.Wake, envelopes []outbox.Envelope, events ...*v1.Event) (uint64, error) {
	sessionID := scope.SessionID
	if err := wake.Validate(); err != nil {
		return 0, err
	}
	var head uint64
	wakeSeq := expectedSeq + uint64(len(events))
	err := w.q.EnqueueIf(sessionID, wake, wakeSeq, func() (err error) {
		head, err = w.l.Append(ctx, scope, expectedSeq, envelopes, events...)
		return err
	})
	if errors.Is(err, workqueue.ErrFull) {
		// 并发重试可能已被另一请求写入。优先报告冲突，让调用方重新读取回执。
		if seq, _ := w.l.HeadHint(sessionID); seq != expectedSeq {
			return 0, eventlog.ErrConflict
		}
	}
	return head, err
}

func (l *Log) Read(ctx context.Context, sessionID string, after uint64, limit int) ([]*v1.Event, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	s := l.sessions[sessionID]
	if s == nil {
		return nil, nil
	}
	head := s.baseSeq + uint64(len(s.events))
	if after >= head {
		return nil, nil
	}
	var start uint64
	if after > s.baseSeq {
		start = after - s.baseSeq
	}
	out := s.events[start:]
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return append([]*v1.Event(nil), out...), nil
}

func (l *Log) Wait(ctx context.Context, sessionID string, after uint64) (uint64, error) {
	for {
		l.mu.Lock()
		s := l.stream(sessionID)
		head, changed := s.baseSeq+uint64(len(s.events)), s.changed
		l.mu.Unlock()
		if head > after {
			return head, nil
		}
		select {
		case <-ctx.Done():
			return head, ctx.Err()
		case <-changed:
		}
	}
}

func (l *Log) Delete(ctx context.Context, sessionID string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.inputs != nil {
		if err := l.inputs.DeleteSession(ctx, sessionID); err != nil {
			return err
		}
	}
	if err := l.interactions.DeleteSession(ctx, sessionID); err != nil {
		return err
	}
	// 清单保留到 PurgeArchive 成功删除冷对象，供清扫失败后重试。
	if s := l.sessions[sessionID]; s != nil {
		close(s.changed) // 唤醒等待者，使其重新检查
		delete(l.sessions, sessionID)
	}
	return nil
}

func (l *Log) HeadHint(sessionID string) (uint64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if s := l.sessions[sessionID]; s != nil {
		return s.baseSeq + uint64(len(s.events)), true
	}
	return 0, true
}
