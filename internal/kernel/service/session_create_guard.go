package service

import (
	"context"
	"errors"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
)

// creationProgress 描述本次请求对指定 ID 能承担的清理责任，不能从返回的 replay 或 err 倒推。
type creationProgress uint8

const (
	creationUnbound        creationProgress = iota // 未确认归属，或已证实记录属于其他人。
	creationExisting                               // 只读重放，有真实注销屏障时才跟踪。
	creationWriteAttempted                         // 索引可能已写入，但尚无本次追加成功的证据。
	creationCommitted                              // 本次追加已成功。
)

// ownsCreation 只用于屏障查询失败时的补偿。相同幂等键会产生相同的会话 ID，
// 追加结果未知时只有首条创建事实的事件 ID 能区分并发写入者。读不到证据就保留原错误，禁止猜测性删除。
func (s *Service) ownsCreation(ctx context.Context, c *sessionCreation) (bool, error) {
	if c.req.IdempotencyKey == "" {
		return c.req.SessionID == "", nil
	}
	if c.uncertainEventID == "" {
		return c.progress == creationCommitted, nil
	}
	rows, err := eventlog.ReadPage(ctx, s.Store.Log, c.id, 0, 1)
	if err != nil || len(rows) == 0 {
		return false, err
	}
	return rows[0].GetId() == c.uncertainEventID && createOwnerMatches(c.req, rows[0].GetSessionCreated()), nil
}

func (s *Service) recheckCreation(ctx context.Context, c *sessionCreation, replay bool, createErr error) error {
	req := c.req
	keyed := req.IdempotencyKey != ""
	mayHaveWritten := c.progress == creationWriteAttempted || c.progress == creationCommitted
	checkCtx := ctx
	if keyed && mayHaveWritten {
		// 连接可能在写入之后、回包之前断开；仍须读屏障，断线重试才能取得已写入的 Session。
		checkCtx = context.WithoutCancel(ctx)
	}
	withdraw := func(ctx context.Context, b *lifecycle.EndUserTombstone) error {
		// 首次创建可能在复查前崩溃，重放确认归属后也须把 Session 纳入已发现的注销。
		if c.progress == creationUnbound {
			return nil
		}
		trackErr := s.Deletions.AddEndUserSessions(ctx, b, []string{c.id})
		return errors.Join(trackErr, s.markDeletion(ctx, c.id, req.BusinessLine, "account_deletion", b.RequestID))
	}
	gone, checkErr := lifecycle.RecheckEndUser(checkCtx, s.Deletions, req.BusinessLine, req.EndUser, withdraw)
	if checkErr != nil && !gone {
		if own, err := s.ownsCreation(checkCtx, c); err != nil {
			checkErr = errors.Join(checkErr, err)
		} else if own {
			checkErr = errors.Join(checkErr, s.withdrawUnconfirmed(context.WithoutCancel(ctx), c))
		}
	} else if !gone && keyed && replay && createErr == nil && s.Deletions != nil {
		// 另一进程可能刚完成首次追加、还没读到用户屏障。返回重放成功前先排除它的异常补偿。
		confirmErr := s.Deletions.ConfirmCreationReplay(checkCtx, c.id)
		// 确认可能等候会话锁，期间用户库可独立接受注销。
		gone, checkErr = lifecycle.RecheckEndUser(checkCtx, s.Deletions, req.BusinessLine, req.EndUser, withdraw)
		checkErr = errors.Join(confirmErr, checkErr)
	}
	sessionGone, sessionErr := lifecycle.Recheck(checkCtx, s.Deletions, c.id, func(ctx context.Context) error {
		if !mayHaveWritten {
			return nil
		}
		return s.withdrawCreatedSession(ctx, req.EndUser, c.id)
	})

	checkErr = errors.Join(checkErr, sessionErr)
	if gone || sessionGone || errors.Is(checkErr, lifecycle.ErrGone) {
		return errors.Join(ErrNotFound, checkErr)
	}
	if checkErr != nil {
		return errors.Join(createErr, checkErr)
	}
	return createErr
}

func (s *Service) withdrawUnconfirmed(ctx context.Context, c *sessionCreation) error {
	marked, err := s.Deletions.WithdrawCreation(ctx, &lifecycle.Tombstone{
		SessionID: c.id, BusinessLine: c.req.BusinessLine, Reason: "account_deletion", RequestedAt: s.Store.Clock.Now(),
	})
	if err != nil || !marked {
		return err
	}
	return s.afterDeletionMark(ctx, c.id, c.req.BusinessLine)
}

// withdrawCreatedSession 兜住“索引已列入注销并清理、创建随后才追加日志”的窗口。
// 已完成时当前创建只重新写了日志与索引，立即清掉；未完成时沿原删除路径再交 Janitor 清理。
func (s *Service) withdrawCreatedSession(ctx context.Context, endUser, sessionID string) error {
	t, err := s.Deletions.Get(ctx, sessionID)
	if err != nil {
		return err
	}
	// 先入队，直接撤回失败时仍由 Janitor 重试；已完成的删除不会再出现在 Pending 中。
	enqueueErr := s.enqueueJanitor(ctx, sessionID, t.BusinessLine)
	if !t.CompletedAt.IsZero() {
		if s.InputAcceptances != nil {
			enqueueErr = errors.Join(enqueueErr, s.InputAcceptances.DeleteSession(ctx, sessionID))
		}
		if err := s.Store.Log.Delete(ctx, sessionID); err != nil {
			return errors.Join(enqueueErr, err)
		}
		if s.Store.Snapshots != nil {
			if err := s.Store.Snapshots.Delete(ctx, sessionID); err != nil {
				return errors.Join(enqueueErr, err)
			}
		}
		if s.Index != nil {
			if err := s.Index.Delete(ctx, endUser, sessionID); err != nil {
				return errors.Join(enqueueErr, err)
			}
		}
	}
	return enqueueErr
}
