package wiring_test

import (
	"bytes"
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

// 文本字段单字节损坏可能仍是合法的 protobuf。缓存不能改变会话身份，
// 联合查询必须丢弃全部缓存内容，改用同一份日志恢复。
func TestProjectionCorruptionCannotChangeOwner(t *testing.T) {
	ctx := t.Context()
	pool, n := pgtest.Fresh(t)
	k, st := activeProjection(t, pgwiring.Postgres(pool, n, clock.Real{}))
	base := st.Snapshot()
	if err := k.Store.Snapshots.Put(ctx, base); err != nil {
		t.Fatal(err)
	}
	if _, used, err := k.Store.LoadReadOnly(ctx, st.SessionID); err != nil || used != st.Seq {
		t.Fatalf("snapshot not used, base %d err %v", used, err)
	}
	var wire []byte
	if err := pool.QueryRow(ctx, "SELECT data FROM session_snapshots WHERE session_id=$1", st.SessionID).Scan(&wire); err != nil {
		t.Fatal(err)
	}
	pos := bytes.Index(wire, []byte("biz"))
	if pos < 0 {
		pos = len(wire) - 1
	}
	wire[pos] ^= 1
	if _, err := pool.Exec(ctx, "UPDATE session_snapshots SET data=$2 WHERE session_id=$1", st.SessionID, wire); err != nil {
		t.Fatal(err)
	}
	if cache, err := k.Store.Snapshots.Get(ctx, st.SessionID); cache != nil || !errors.Is(err, session.ErrSnapshotCorrupt) {
		t.Error("cache reader accepted corrupt bytes")
	}
	got, used, err := k.Store.LoadReadOnly(ctx, st.SessionID)
	if err != nil || used != 0 || got == nil || !proto.Equal(got.Snapshot(), base) {
		t.Fatalf("recovery changed projection, base %d err %v", used, err)
	}
}
