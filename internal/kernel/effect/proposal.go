package effect

import (
	"context"
	"errors"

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

	// 只有原始账本和原始回执可合并。包装层可能带有额外约束，必须逐一调用。
	if len(rows) != 0 {
		ledger, plainLedger := effects.(*Ledger)
		proposals, plainReceipts := receipts.(*Proposals)
		if plainLedger && plainReceipts {
			if writer, ok := ledger.backend.(proposalWriter); ok {
				return ledger.writeProposal(ctx, writer, proposals, receipt, rows)
			}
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

type proposalWriter interface {
	InsertWithProposalReceipt(context.Context, ProposalReceipts, []Effect, ProposalReceipt) error
}

func (l *Ledger) writeProposal(ctx context.Context, writer proposalWriter, p *Proposals, r ProposalReceipt, rows []Effect) ([]Effect, error) {
	if err := checkDeleted(ctx, l.deleted, r.SessionID); err != nil {
		return nil, err
	}
	if err := checkDeleted(ctx, p.deleted, r.SessionID); err != nil {
		return nil, err
	}
	r.CreatedAt = storageTime(l.clock.Now())
	out := make([]Effect, len(rows))
	for i, row := range rows {
		e, err := initializeEffect(row, r.CreatedAt)
		if err != nil {
			return nil, err
		}
		out[i] = e
	}
	withdraw := func(ctx context.Context, sid string) error {
		return errors.Join(p.DeleteSession(ctx, sid), l.DeleteSession(ctx, sid))
	}
	err := writer.InsertWithProposalReceipt(ctx, p.backend, out, r)
	if err := recheck(ctx, l.deleted, r.SessionID, withdraw, err); err != nil {
		return nil, err
	}
	if err := recheck(ctx, p.deleted, r.SessionID, withdraw, nil); err != nil {
		return nil, err
	}
	return out, nil
}
