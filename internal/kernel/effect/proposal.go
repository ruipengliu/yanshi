package effect

import (
	"context"

	"github.com/ruipengliu/yanshi/internal/platform/txscope"
)

// CommitProposal 在已持锁的同一会话事务中提交回执与效果。返回行与意图顺序一致。
// 任一步失败，调用方必须回滚整个事务。跨会话、缺失事务或混用存储均不得分步提交。
func CommitProposal(ctx context.Context, effects Effects, receipts ProposalReceipts, receipt ProposalReceipt, rows []Effect) ([]Effect, error) {
	if effects == nil || receipts == nil || !txscope.OwnsSession(ctx, receipt.SessionID) || !validProposalReceipt(receipt) {
		return nil, ErrInvalid
	}
	for _, row := range rows {
		if row.SessionID != receipt.SessionID {
			return nil, ErrInvalid
		}
	}
	stored, err := receipts.PutProposalReceipt(ctx, receipt)
	if err != nil {
		return nil, err
	}
	if stored.AcceptedSeq != receipt.AcceptedSeq {
		return nil, ErrConflict
	}
	created := make([]Effect, len(rows))
	for i, row := range rows {
		created[i], err = effects.Create(ctx, row)
		if err != nil {
			return nil, err
		}
	}
	return created, nil
}
