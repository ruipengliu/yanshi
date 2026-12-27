package pgtest_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

// 演练走代理重连。管理连接上的 SHOW 不能证明实际写入池使用相同的持久性设置。
func TestFreshAtUsesSynchronousWritesOnEveryConnection(t *testing.T) {
	ctx := t.Context()
	pool, _ := pgtest.FreshAt(t, pgtest.DSN(t))
	for range 2 {
		conn, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Release()
		var mode string
		if err := conn.QueryRow(ctx, "SHOW synchronous_commit").Scan(&mode); err != nil {
			t.Fatal(err)
		}
		if mode != "on" {
			t.Fatalf("writer synchronous_commit=%s, want on", mode)
		}
	}
}
