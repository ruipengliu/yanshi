package pgeffect

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
)

type proposals struct{ backend }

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

func (p proposals) GetProposalReceipt(ctx context.Context, sid, id string) (effect.ProposalReceipt, error) {
	r, err := p.reader(ctx)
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

// InsertProposalBatch 在已开启的 PostgreSQL 单会话事务内批量原子写入提案回执与全部 planned 效果行。
func (b backend) InsertProposalBatch(ctx context.Context, other effect.ProposalReceipts, rows []effect.Effect, in effect.ProposalReceipt) error {
	return b.InsertWithProposalReceipt(ctx, other, rows, in)
}

func (b backend) InsertWithProposalReceipt(ctx context.Context, other effect.ProposalReceipts, rows []effect.Effect, in effect.ProposalReceipt) error {
	p, ok := other.(proposals)
	if !ok || p.pool != b.pool {
		return effect.ErrInvalid
	}
	tx, joined, err := pg.Tx(ctx, b.pool)
	if err != nil {
		return err
	}
	if !joined {
		return effect.ErrInvalid
	}
	if err := b.lockLiveSession(ctx, tx, in.SessionID); err != nil {
		return err
	}
	batch := &pgx.Batch{}
	batch.Queue(insertProposalCTE, in.SessionID, in.ProposalID, in.ProposalDigest, in.AcceptedSeq, in.ResultJSON, in.CreatedAt)
	for _, e := range rows {
		args, err := insertEffectArgs(e)
		if err != nil {
			return err
		}
		batch.Queue(insertEffectSQL, args...)
	}
	br := tx.SendBatch(ctx, batch)
	defer func() { _ = br.Close() }()
	stored, err := scanStoredProposal(br.QueryRow(), in)
	if err != nil {
		return err
	}
	if stored.AcceptedSeq != in.AcceptedSeq {
		return effect.ErrConflict
	}
	for range rows {
		tag, err := br.Exec()
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return effect.ErrConflict
		}
	}
	return br.Close()
}

func (p proposals) PutProposalReceipt(ctx context.Context, in effect.ProposalReceipt) (effect.ProposalReceipt, error) {
	var out effect.ProposalReceipt
	err := p.inTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		if err := p.lockLiveSession(ctx, tx, in.SessionID); err != nil {
			return err
		}
		var err error
		out, err = scanStoredProposal(tx.QueryRow(ctx, insertProposalCTE,
			in.SessionID, in.ProposalID, in.ProposalDigest, in.AcceptedSeq, in.ResultJSON, in.CreatedAt), in)
		return err
	})
	return out, err
}

func (p proposals) DeleteSession(ctx context.Context, sid string) error {
	return p.deleteSession(ctx, sid, "proposal_receipts")
}

func (p proposals) HasSession(ctx context.Context, sid string) (bool, error) {
	return p.hasSession(ctx, sid, `SELECT EXISTS (SELECT 1 FROM proposal_receipts WHERE session_id=$1)`)
}
