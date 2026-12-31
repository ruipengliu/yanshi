package session

import (
	"bytes"
	"context"
	"sync"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session/snapshotcodec"
)

// MemSnapshots 是 Snapshots 的进程内实现。存放序列化后的副本，与持久化实现一样不与调用方共享对象。
type MemSnapshots struct {
	mu        sync.Mutex
	m         map[string]snapshotRow
	deletions lifecycle.Deletions
}

type snapshotRow struct {
	seq  uint64
	data []byte
}

func NewMemSnapshots() *MemSnapshots { return NewMemSnapshotsWithDeletions(nil) }

// NewMemSnapshotsWithDeletions 在快照锁内查墓碑。装配的 MemDeletions.Get 只取自身锁，
// 替换实现时不得在持有删除记录锁时回调快照存储。
func NewMemSnapshotsWithDeletions(d lifecycle.Deletions) *MemSnapshots {
	return &MemSnapshots{m: map[string]snapshotRow{}, deletions: d}
}

var _ Snapshots = (*MemSnapshots)(nil)

func (s *MemSnapshots) Get(_ context.Context, id string) (*v1.SessionSnapshot, error) {
	s.mu.Lock()
	row, ok := s.m[id]
	s.mu.Unlock()
	if !ok {
		return nil, nil
	}
	return snapshotcodec.Decode(row.data, id, row.seq)
}

func (s *MemSnapshots) Put(ctx context.Context, snap *v1.SessionSnapshot) error {
	b, err := snapshotcodec.Encode(snap)
	if err != nil {
		return err
	}
	// 长期保留压缩结果时释放比载荷大的工作区。
	if cap(b) > 2*len(b) {
		b = bytes.Clone(b)
	}
	id := snap.GetSessionId()
	s.mu.Lock()
	old, ok := s.m[id]
	if ok && old.seq == snap.GetSeq() {
		// 恢复投影时不占用所有会话的互斥锁。重新加锁后核对原行，并重新检查删除记录。
		s.mu.Unlock()
		if bytes.Equal(old.data, b) || !CanRepairSnapshot(old.data, snap) {
			return nil
		}
		s.mu.Lock()
		if current := s.m[id]; current.seq != old.seq || !bytes.Equal(current.data, old.data) {
			s.mu.Unlock()
			return nil
		}
	}
	defer s.mu.Unlock()
	if s.deletions != nil {
		if gone, err := lifecycle.Deleted(ctx, s.deletions, id); err != nil || gone {
			return err
		}
	}
	if old.seq > snap.GetSeq() {
		return nil
	}
	s.m[id] = snapshotRow{seq: snap.GetSeq(), data: b}
	return nil
}

func (s *MemSnapshots) Delete(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.m, id)
	return nil
}

// Has 报告是否存有该 Session 的快照（模拟测试检查删除是否彻底）。
func (s *MemSnapshots) Has(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.m[id]
	return ok
}
