package session

import "google.golang.org/protobuf/proto"

// Equal 比较两个有效 Session 投影对应的快照是否完全一致（仅测试可见）。
func Equal(a, b *State) bool {
	sa, sb := a.Snapshot(), b.Snapshot()
	return sa != nil && sb != nil && proto.Equal(sa, sb)
}

// CorruptSnapshot 只在测试中破坏帧，保留行身份和序号。
func (s *MemSnapshots) CorruptSnapshot(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.m[id]
	row.data = []byte{0xff}
	s.m[id] = row
}
