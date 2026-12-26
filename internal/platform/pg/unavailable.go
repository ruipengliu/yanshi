package pg

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/puddle/v2"

	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

// IsUnavailable 只识别连接故障、时限与分片不可用（含迁槽围栏）；约束、事务和清理回调的错误仍由调用方处理。
func IsUnavailable(err error) bool {
	if errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, shard.ErrUnavailable) {
		return true
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, puddle.ErrClosedPool) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) {
		return true
	}
	var connection *pgconn.ConnectError
	var network net.Error
	if errors.As(err, &connection) || errors.As(err, &network) || pgconn.Timeout(err) {
		return true
	}
	var database *pgconn.PgError
	if errors.As(err, &database) {
		return database.Code == "YS001" || strings.HasPrefix(database.Code, "08") || database.Code == "57P01" ||
			database.Code == "57P02" || database.Code == "57P03"
	}
	return false
}
