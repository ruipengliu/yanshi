package pgeffect

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
)

const proposalSelect = `SELECT proposal_digest,accepted_seq,result_json,created_at
	FROM proposal_receipts WHERE session_id=$1 AND proposal_id=$2`

const insertProposalCTE = `WITH ins AS (
	INSERT INTO proposal_receipts
		(session_id,proposal_id,proposal_digest,accepted_seq,result_json,created_at)
	VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING
	RETURNING proposal_digest,accepted_seq,result_json,created_at
)
SELECT proposal_digest,accepted_seq,result_json,created_at FROM ins
UNION ALL
SELECT proposal_digest,accepted_seq,result_json,created_at FROM proposal_receipts
WHERE session_id=$1 AND proposal_id=$2 AND NOT EXISTS (SELECT 1 FROM ins)`

const insertEffectSQL = `INSERT INTO effects (` + columns + `)
	VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,
		NULL,$27,0,0,NULL,$28,NULL,$29,$30,$31,$32,$33,$34,$35,$36,$37,$38,$39,$40) ON CONFLICT DO NOTHING`

func scanProposal(ctx context.Context, r rowReader, sid, id string) (effect.ProposalReceipt, error) {
	p := effect.ProposalReceipt{SessionID: sid, ProposalID: id}
	err := r.QueryRow(ctx, proposalSelect, sid, id).Scan(&p.ProposalDigest, &p.AcceptedSeq, &p.ResultJSON, &p.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		err = effect.ErrNotFound
	}
	p.CreatedAt = p.CreatedAt.UTC()
	return p, err
}

func (b *Backend) GetProposalReceipt(ctx context.Context, sid, id string) (effect.ProposalReceipt, error) {
	r, err := b.reader(ctx)
	if err != nil {
		return effect.ProposalReceipt{}, err
	}
	if !validPGText(sid, id) {
		return effect.ProposalReceipt{}, effect.ErrNotFound
	}
	return scanProposal(ctx, r, sid, id)
}

func scanStoredProposal(row pgx.Row, in effect.ProposalReceipt) (effect.ProposalReceipt, error) {
	out := effect.ProposalReceipt{SessionID: in.SessionID, ProposalID: in.ProposalID}
	err := row.Scan(&out.ProposalDigest, &out.AcceptedSeq, &out.ResultJSON, &out.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return effect.ProposalReceipt{}, effect.ErrNotFound
	}
	if err != nil {
		return effect.ProposalReceipt{}, err
	}
	if out.ProposalDigest != in.ProposalDigest {
		return effect.ProposalReceipt{}, effect.ErrProposalDigestConflict
	}
	out.CreatedAt = out.CreatedAt.UTC()
	return out, nil
}

// EnqueueInsertBatch 将提案回执与全部 planned 效果行压入调用方共享 pgx.Batch，
// 供 pgwiring 与事件追加合并为 1 次往返。
func (b *Backend) EnqueueInsertBatch(ctx context.Context, tx pgx.Tx, batch *pgx.Batch, rows []effect.Effect, in effect.ProposalReceipt) (func() error, error) {
	if err := b.lockLiveSession(ctx, tx, in.SessionID); err != nil {
		return nil, err
	}
	var firstErr error
	setErr := func(err error) {
		if firstErr == nil && err != nil {
			firstErr = err
		}
	}
	batch.Queue(insertProposalCTE, in.SessionID, in.ProposalID, in.ProposalDigest, in.AcceptedSeq, in.ResultJSON, in.CreatedAt).QueryRow(func(row pgx.Row) error {
		stored, err := scanStoredProposal(row, in)
		if err != nil {
			setErr(err)
			return err
		}
		if stored.AcceptedSeq != in.AcceptedSeq {
			setErr(effect.ErrConflict)
			return effect.ErrConflict
		}
		return nil
	})
	for _, e := range rows {
		args, err := insertEffectArgs(e)
		if err != nil {
			return nil, err
		}
		batch.Queue(insertEffectSQL, args...).Exec(func(tag pgconn.CommandTag) error {
			if tag.RowsAffected() == 0 {
				setErr(effect.ErrConflict)
				return effect.ErrConflict
			}
			return nil
		})
	}
	return func() error { return firstErr }, nil
}

// InsertBatch 在已开启的 PostgreSQL 单会话事务内批量原子写入提案回执与全部 planned 效果行。
func (b *Backend) InsertBatch(ctx context.Context, rows []effect.Effect, in effect.ProposalReceipt) error {
	tx, joined, err := pg.Tx(ctx, b.pool)
	if err != nil {
		return err
	}
	if !joined {
		return effect.ErrInvalid
	}
	batch := &pgx.Batch{}
	finish, err := b.EnqueueInsertBatch(ctx, tx, batch, rows, in)
	if err != nil {
		return err
	}
	closeErr := tx.SendBatch(ctx, batch).Close()
	if err := finish(); err != nil {
		return err
	}
	return closeErr
}

func (b *Backend) PutProposalReceipt(ctx context.Context, in effect.ProposalReceipt) (effect.ProposalReceipt, error) {
	var out effect.ProposalReceipt
	err := b.inTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		if err := b.lockLiveSession(ctx, tx, in.SessionID); err != nil {
			return err
		}
		var err error
		out, err = scanStoredProposal(tx.QueryRow(ctx, insertProposalCTE,
			in.SessionID, in.ProposalID, in.ProposalDigest, in.AcceptedSeq, in.ResultJSON, in.CreatedAt), in)
		return err
	})
	return out, err
}
