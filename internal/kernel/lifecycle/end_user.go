package lifecycle

import (
	"context"
	"errors"
	"time"

	"github.com/ruipengliu/yanshi/spi/storage"
)

// DefaultEndUserGrace 拦住注销前已在途、清除完成后才落盘的写入；业务线仍须先使用户令牌失效。
const DefaultEndUserGrace = 24 * time.Hour

// EndUserTombstone 在注销执行期与完成后的宽限期内保存 EndUser，期满后由 Janitor 删除。
// Sessions 只记待清理的 Session ID，避免跨 EndUser 与 Session 键事务；逐个确认删除完成后才开始宽限期。
type EndUserTombstone = storage.EndUserTombstone

// EndUserDeleted 报告该业务线的 EndUser 屏障是否仍在（执行期或宽限期）。
func EndUserDeleted(ctx context.Context, d TombstoneReader, businessLine, endUser string) (bool, error) {
	if d == nil || endUser == "" {
		return false, nil
	}
	_, err := d.GetEndUser(ctx, businessLine, endUser)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// RecheckEndUser 是按 EndUser 写入的“先写、后查”：查到屏障后用不随请求取消的上下文撤回。
// withdraw 得到屏障中的请求 ID，撤回的新 Session 因此与原注销一起等待清理完成。
func RecheckEndUser(ctx context.Context, d TombstoneReader, businessLine, endUser string, withdraw func(context.Context, *EndUserTombstone) error) (bool, error) {
	if d == nil || endUser == "" {
		return false, nil
	}
	b, err := d.GetEndUser(ctx, businessLine, endUser)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, withdraw(context.WithoutCancel(ctx), b)
}

// EndUserHolder 是注销时需要清理的一处按 EndUser 保存的数据；到期屏障删除前再清一遍，
// 兜住写入已提交、复查之前进程崩溃的窗口。登记由装配图提供。
type EndUserHolder struct {
	Name   string
	Delete func(ctx context.Context, businessLine, endUser string) error
	// Invalidate 在清理事务结束后失效缓存；可为 nil。
	Invalidate func(businessLine, endUser string)
}
