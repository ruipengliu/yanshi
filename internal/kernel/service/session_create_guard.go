package service

import (
	"context"
	"errors"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
)

// creationProgress 描述本次请求对指定 ID 能承担的清理责任，不能从返回的 replay 或 err 倒推。
type creationProgress uint8

const (
	creationUnbound          creationProgress = iota // 未确认归属，或已证实记录属于其他人。
	creationExisting                                 // 只读重放，有真实注销屏障时才跟踪。
	creationWriteAttempted                           // 索引可能已写入，但尚无本次追加成功的证据。
	creationMayHaveCommitted                         // 日志追加已成功，或带键追加的结果未知。
)

func (s *Service) recheckCreation(ctx context.Context, c *sessionCreation, createErr error) error {
	req := c.req
	keyed := req.IdempotencyKey != ""
	mayHaveWritten := c.progress == creationWriteAttempted || c.progress == creationMayHaveCommitted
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
		var trackErr error
		requestID := ""
		if b != nil {
			requestID = b.RequestID
			trackErr = s.Deletions.AddEndUserSessions(ctx, b, []string{c.id})
		}
		return errors.Join(trackErr, s.markDeletion(ctx, c.id, req.BusinessLine, "account_deletion", requestID))
	}
	gone, checkErr := lifecycle.RecheckEndUser(checkCtx, s.Deletions, req.BusinessLine, req.EndUser, withdraw)
	if checkErr != nil && !gone && ((!keyed && req.SessionID == "") || c.progress == creationMayHaveCommitted) {
		// 无法确认屏障时撤回本次新建；指定 ID 的幂等重试不因一次读取故障删除已有 Session。
		checkErr = errors.Join(checkErr, withdraw(context.WithoutCancel(ctx), nil))
	}
	sessionGone, sessionErr := lifecycle.Recheck(checkCtx, s.Deletions, c.id, func(ctx context.Context) error {
		if !mayHaveWritten {
			return nil
		}
		return s.withdrawCreatedSession(ctx, req.EndUser, c.id)
	})

	checkErr = errors.Join(checkErr, sessionErr)
	if gone || sessionGone {
		return errors.Join(ErrNotFound, checkErr)
	}
	if checkErr != nil {
		return errors.Join(createErr, checkErr)
	}
	return createErr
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
