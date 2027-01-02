package eventlog

import (
	"context"
	"errors"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// LiveHeadReader 在同一份存储视图里核验投影、删除记录及槽位归属（公开定义于 spi/storage）。
type LiveHeadReader = storage.LiveHeadReader

// CheckLiveHead 仅允许可见的当前投影继续交付。当 integratedDeletions 为 true 且 Log 实现 LiveHeadReader 时单往返核验，
// 否则额外核验独立删除屏障。
func CheckLiveHead(ctx context.Context, log Log, d lifecycle.TombstoneReader, integratedDeletions bool, scope lifecycle.Scope, expected uint64) (bool, error) {
	if reader, ok := log.(LiveHeadReader); ok {
		deleted, headErr := reader.CheckLiveHead(ctx, scope, expected)
		if errors.Is(headErr, storage.ErrConflict) && !errors.Is(headErr, ErrConflict) {
			headErr = errors.Join(ErrConflict, headErr)
		}
		if deleted || (headErr != nil && !errors.Is(headErr, ErrConflict)) {
			return deleted, headErr
		}
		if d != nil && !integratedDeletions {
			if dDel, dErr := lifecycle.Blocked(ctx, d, scope); dDel || dErr != nil {
				return dDel, dErr
			}
		}
		return false, headErr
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
