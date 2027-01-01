package eventlog

import (
	"context"
	"errors"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// LiveHeadReader 在同一份存储视图里核验投影、删除记录及槽位归属（公开定义于 spi/storage）。
type LiveHeadReader = storage.LiveHeadReader

// CheckLiveHead 仅允许可见的当前投影继续交付。分离的存储最后读取删除屏障，
// 防止在等待日志时已经生效的删除被先前的可见性结果覆盖。
func CheckLiveHead(ctx context.Context, log Log, d lifecycle.TombstoneReader, scope lifecycle.Scope, expected uint64) (bool, error) {
	if reader, ok := log.(LiveHeadReader); ok && reader.CoversDeletions(d) {
		return reader.CheckLiveHead(ctx, scope, expected)
	}
	headErr := CheckHead(ctx, log, scope.SessionID, expected)
	if headErr != nil && !errors.Is(headErr, ErrConflict) {
		return false, headErr
	}
	if deleted, err := lifecycle.Blocked(ctx, d, scope); deleted || err != nil {
		return deleted, err
	}
	return false, headErr
}
