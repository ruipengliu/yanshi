package session

import (
	"context"
	"fmt"
	"sync"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
)

// MemSnapshots 是 Snapshots 的进程内实现。存放序列化后的副本，与持久化实现一样不与调用方共享对象。
type MemSnapshots struct {
	mu        sync.Mutex
	m         map[string][]byte
	deletions lifecycle.Deletions
}

func NewMemSnapshots() *MemSnapshots { return NewMemSnapshotsWithDeletions(nil) }

// NewMemSnapshotsWithDeletions 在快照锁内查墓碑。装配的 MemDeletions.Get 只取自身锁，
// 替换实现时不得在持有删除记录锁时回调快照存储。
func NewMemSnapshotsWithDeletions(d lifecycle.Deletions) *MemSnapshots {
	return &MemSnapshots{m: map[string][]byte{}, deletions: d}
}

var _ Snapshots = (*MemSnapshots)(nil)

func (s *MemSnapshots) Get(_ context.Context, id string) (*v2.SessionSnapshot, error) {
	s.mu.Lock()
	b, ok := s.m[id]
	s.mu.Unlock()
	if !ok {
		return nil, nil
	}
	snap := &v2.SessionSnapshot{}
	if err := proto.Unmarshal(b, snap); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrSnapshotCorrupt, err)
	}
	return snap, nil
}

func (s *MemSnapshots) Put(ctx context.Context, snap *v2.SessionSnapshot) error {
	b, err := proto.Marshal(snap)
	if err != nil {
		return err
	}
	id := snap.GetSessionId()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.deletions != nil {
		if gone, err := lifecycle.Deleted(ctx, s.deletions, id); err != nil || gone {
			return err
		}
	}
	if old, ok := s.m[id]; ok {
		prev := &v2.SessionSnapshot{}
		if proto.Unmarshal(old, prev) == nil && prev.GetSeq() >= snap.GetSeq() {
			return nil
		}
	}
	s.m[id] = b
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
