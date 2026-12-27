package pg_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

// 初始化通过之后，故障切换或角色配置变化可能让新连接使用不同的提交级别。
// 必须实测每条新连接的最终设置，不能只看 DSN 或保留一次 Ping 的结果。
func TestWriterVerifiesEachNewConnection(t *testing.T) {
	dsn := pgtest.Database(t)
	ctx := t.Context()
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = admin.Close(context.Background()) }()
	db := pgx.Identifier{admin.Config().Database}.Sanitize()
	set := func(mode string) {
		t.Helper()
		if _, err := admin.Exec(ctx, "ALTER DATABASE "+db+" SET synchronous_commit TO "+mode); err != nil {
			t.Fatal(err)
		}
	}
	defer func() {
		if _, err := admin.Exec(context.Background(), "ALTER DATABASE "+db+" RESET synchronous_commit"); err != nil {
			t.Error(err)
		}
	}()
	pool, err := pg.Open(ctx, dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	set("off")
	pool.Reset()
	if err := pool.Ping(ctx); err == nil {
		t.Error("writer returned a connection with asynchronous commit")
	}
	if other, err := pg.OpenDirect(ctx, dsn); err == nil {
		other.Close()
		t.Error("direct writer accepted asynchronous commit")
	}
	set("remote_apply")
	pool.Reset()
	var level string
	if err := pool.QueryRow(ctx, "show synchronous_commit").Scan(&level); err != nil || level != "remote_apply" {
		t.Fatalf("durability after recovery = %q err=%v", level, err)
	}
}
