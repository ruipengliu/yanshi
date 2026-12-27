package pg_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/ruipengliu/yanshi/internal/platform/pg"
)

// CLI 会在连接失败时打印错误。仍需保留错误链，供故障分类和重试判断使用。
func TestPrivateWriterError(t *testing.T) {
	ctx := t.Context()
	const marker = "private-config-fixture"
	invalid := "postgres://" + marker + "@localhost/" + marker + "?connect_timeout=bad"
	check := func(err error) {
		t.Helper()
		if err == nil {
			t.Fatal("accepted invalid connection")
		}
		if strings.Contains(fmt.Errorf("connect postgres: %w", err).Error(), marker) {
			t.Error("connection diagnostic contains configuration data")
		}
	}
	_, err := pg.OpenShard(ctx, invalid, false)
	check(err)
	if _, ok := errors.AsType[*pgconn.ParseConfigError](err); !ok {
		t.Fatal("lost configuration error type")
	}
	_, err = pg.OpenDirect(ctx, invalid)
	check(err)
	// 只访问空的本地套接字目录，不建立网络连接。
	_, err = pg.Open(ctx, "host='"+t.TempDir()+"' dbname="+marker+" user="+marker, "")
	check(err)
	if !pg.IsUnavailable(err) {
		t.Fatal("connection failure no longer classified as unavailable")
	}
}
