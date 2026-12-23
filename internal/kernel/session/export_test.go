package session

import "google.golang.org/protobuf/proto"

// Equal 比较两个有效 Session 投影对应的快照是否完全一致（仅测试可见）。
func Equal(a, b *State) bool {
	sa, sb := a.Snapshot(), b.Snapshot()
	return sa != nil && sb != nil && proto.Equal(sa, sb)
}
