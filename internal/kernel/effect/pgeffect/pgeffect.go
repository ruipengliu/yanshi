// Package pgeffect 持久化外部效果、接收方证据和提案回执。
package pgeffect

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// Backend 是 storage.EffectBackend 的 PostgreSQL 实现。
type Backend struct{ pool *pgxpool.Pool }

var _ storage.EffectBackend = (*Backend)(nil)

// New 返回基于指定连接池的效果账本后端。
func New(pool *pgxpool.Pool) *Backend {
	return &Backend{pool: pool}
}

// WithTx 让提案接受、效果转移和事件调用共用同一个 Session 的事务。
// 调用方必须将任一步失败视为整体失败并回滚。
func WithTx(ctx context.Context, pool *pgxpool.Pool, tx pgx.Tx) context.Context {
	return pg.WithTx(ctx, pool, tx)
}

func (b *Backend) inTx(ctx context.Context, f func(context.Context, pgx.Tx) error) error {
	tx, joined, err := pg.Tx(ctx, b.pool)
	if err != nil {
		return err
	}
	if joined {
		state := pg.SessionState(ctx, b.pool)
		if state == nil || !state.ReadCommittedVerified {
			var isolation string
			if err := tx.QueryRow(ctx, "SHOW transaction_isolation").Scan(&isolation); err != nil {
				return err
			}
			if isolation != "read committed" {
				return fmt.Errorf("pgeffect: session writes require read committed isolation")
			}
			if state != nil {
				state.ReadCommittedVerified = true
			}
		}
		return f(ctx, tx)
	}
	return pgx.BeginTxFunc(ctx, b.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		txCtx := pg.WithTx(ctx, b.pool, tx)
		if state := pg.SessionState(txCtx, b.pool); state != nil {
			state.ReadCommittedVerified = true
		}
		return f(txCtx, tx)
	})
}

type rowReader interface {
	QueryRow(context.Context, string, ...any) pgx.Row
	SendBatch(context.Context, *pgx.Batch) pgx.BatchResults
}

func (b *Backend) reader(ctx context.Context) (rowReader, error) {
	tx, joined, err := pg.Tx(ctx, b.pool)
	if err != nil {
		return nil, err
	}
	if joined {
		return tx, nil
	}
	return b.pool, nil
}

// 创建与清扫使用统一会话锁；外部事务中的插入尚未提交时，Janitor 也必须等到它可见后再清扫。
// 先标墓碑再清扫，所以先拿到锁的清扫者结束后，创建者会读到墓碑并拒绝插入。
func (b *Backend) lockLiveSession(ctx context.Context, tx pgx.Tx, sid string) error {
	state := pg.SessionState(ctx, b.pool)
	if state != nil && state.LiveSessions[sid] {
		return nil
	}
	if err := pg.LockSession(ctx, b.pool, tx, sid); err != nil {
		return err
	}
	var gone bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM session_tombstones WHERE session_id = $1)`, sid).Scan(&gone); err != nil {
		return err
	}
	if gone {
		return effect.ErrDeleted
	}
	if state != nil {
		if state.LiveSessions == nil {
			state.LiveSessions = make(map[string]bool)
		}
		state.LiveSessions[sid] = true
	}
	return nil
}

func (b *Backend) Insert(ctx context.Context, e effect.Effect) error {
	return b.inTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		if err := b.lockLiveSession(ctx, tx, e.SessionID); err != nil {
			return err
		}
		args, err := insertEffectArgs(e)
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, insertEffectSQL, args...)
		if err == nil && tag.RowsAffected() == 0 {
			return effect.ErrConflict
		}
		return err
	})
}

func (b *Backend) Get(ctx context.Context, key effect.Key) (effect.Effect, error) {
	r, err := b.reader(ctx)
	if err != nil {
		return effect.Effect{}, err
	}
	if !validPGText(key.SessionID, key.EffectID) {
		return effect.Effect{}, effect.ErrNotFound
	}
	return scanEffect(r.QueryRow(ctx, `SELECT `+columns+` FROM effects WHERE session_id=$1 AND effect_id=$2`, key.SessionID, key.EffectID))
}

func (b *Backend) GetReceipt(ctx context.Context, key effect.Key, receiptID string) (effect.Receipt, bool, error) {
	r, err := b.reader(ctx)
	if err != nil {
		return effect.Receipt{}, false, err
	}
	if !validPGText(key.SessionID, key.EffectID, receiptID) {
		return effect.Receipt{}, false, nil
	}
	var out effect.Receipt
	err = r.QueryRow(ctx, `SELECT dispatch_epoch, outcome_knowledge, cancel_disposition, evidence_ref, metadata_sha256
		FROM effect_receipts WHERE session_id=$1 AND effect_id=$2 AND receiver_receipt_id=$3`,
		key.SessionID, key.EffectID, receiptID).Scan(&out.DispatchEpoch, &out.Outcome, &out.Cancel, &out.EvidenceRef, &out.MetadataSHA256)
	if errors.Is(err, pgx.ErrNoRows) {
		return effect.Receipt{}, false, nil
	}
	if err != nil {
		return effect.Receipt{}, false, err
	}
	return out, true, nil
}

const (
	insertReceiptSQL = `INSERT INTO effect_receipts
		(session_id,effect_id,receiver_receipt_id,dispatch_epoch,outcome_knowledge,cancel_disposition,evidence_ref,metadata_sha256,created_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`
	updateEffectSQL = `UPDATE effects SET dispatch_stage=$3,outcome_knowledge=$4,cancel_disposition=$5,
		approval_proof_id=$6,approval_proof_token=$7,approval_approver=$8,approval_revocation_epoch=$9,
		approval_consumed=$10,delivery_no=$11,dispatch_epoch=$12,next_reconcile_at=$13,
		reconcile_lease_until=$14,dispatched_at=$15,updated_at=$16,last_retry_claim=$17,
		params_json=$18,safety_projection_proto=$19,target_effect_id=$20,
		authorization_epoch=$21,execution_proof_id=$22,execution_proof_expires_at=$23,consumed_delivery_no=$24,
		prepared_command=$25,display_manifest_jcs=$26,resource_version=$27 WHERE session_id=$1 AND effect_id=$2`
	optimisticUpdateWithReceiptSQL = `WITH ins AS (
		INSERT INTO effect_receipts
			(session_id,effect_id,receiver_receipt_id,dispatch_epoch,outcome_knowledge,cancel_disposition,evidence_ref,metadata_sha256,created_at)
		VALUES ($1,$2,$28,$29,$30,$31,$32,$33,$34)
		ON CONFLICT (session_id, effect_id, receiver_receipt_id) DO NOTHING
		RETURNING 1
	), upd AS (
		UPDATE effects SET dispatch_stage=$3,outcome_knowledge=$4,cancel_disposition=$5,
			approval_proof_id=$6,approval_proof_token=$7,approval_approver=$8,approval_revocation_epoch=$9,
			approval_consumed=$10,delivery_no=$11,dispatch_epoch=$12,next_reconcile_at=$13,
			reconcile_lease_until=$14,dispatched_at=$15,updated_at=$16,last_retry_claim=$17,
			params_json=$18,safety_projection_proto=$19,target_effect_id=$20,
			authorization_epoch=$21,execution_proof_id=$22,execution_proof_expires_at=$23,consumed_delivery_no=$24,
			prepared_command=$25,display_manifest_jcs=$26,resource_version=$27
		WHERE session_id=$1 AND effect_id=$2 AND EXISTS (SELECT 1 FROM ins)
	)
	SELECT EXISTS (SELECT 1 FROM ins)`
	optimisticInsertReceiptOnlySQL = `WITH ins AS (
		INSERT INTO effect_receipts
			(session_id,effect_id,receiver_receipt_id,dispatch_epoch,outcome_knowledge,cancel_disposition,evidence_ref,metadata_sha256,created_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
		ON CONFLICT (session_id, effect_id, receiver_receipt_id) DO NOTHING
		RETURNING 1
	)
	SELECT EXISTS (SELECT 1 FROM ins)`
)

// PrepareBatchUpdate 在已持锁的 pgx.Tx 中锁定读取单条效果并执行回调，将其写入 SQL 压入共享 pgx.Batch，
// 供 pgwiring 与事件追加合并为 1 次网络往返。若乐观首次回执命中已有回执，finish 会在事务内执行精确冲突核对。
func (b *Backend) PrepareBatchUpdate(
	ctx context.Context,
	tx pgx.Tx,
	key effect.Key,
	f func(*effect.Effect, effect.PutReceipt) error,
	batch *pgx.Batch,
) (func() error, error) {
	if !validPGText(key.SessionID, key.EffectID) {
		return nil, effect.ErrNotFound
	}
	if err := b.lockLiveSession(ctx, tx, key.SessionID); err != nil {
		return nil, err
	}
	e, err := scanEffect(tx.QueryRow(ctx, `SELECT `+columns+` FROM effects WHERE session_id=$1 AND effect_id=$2 FOR UPDATE`, key.SessionID, key.EffectID))
	if err != nil {
		return nil, err
	}
	before := e
	canOptimistic := before.DispatchStage == storage.EffectReady && before.DeliveryNo == 0
	var receiptID string
	var receipt effect.Receipt
	var at time.Time
	var optimistic bool
	queryPut := func(id string, incoming effect.Receipt, created time.Time) (bool, error) {
		var old effect.Receipt
		err := tx.QueryRow(ctx, `SELECT dispatch_epoch, outcome_knowledge, cancel_disposition, evidence_ref, metadata_sha256
			FROM effect_receipts WHERE session_id=$1 AND effect_id=$2 AND receiver_receipt_id=$3`,
			key.SessionID, key.EffectID, id).Scan(&old.DispatchEpoch, &old.Outcome, &old.Cancel, &old.EvidenceRef, &old.MetadataSHA256)
		if errors.Is(err, pgx.ErrNoRows) {
			receiptID, receipt, at = id, incoming, created
			return true, nil
		}
		if err == nil && old != incoming {
			err = effect.ErrConflict
		}
		return false, err
	}
	put := queryPut
	if canOptimistic {
		put = func(id string, incoming effect.Receipt, created time.Time) (bool, error) {
			if receiptID == "" {
				receiptID, receipt, at, optimistic = id, incoming, created, true
				return true, nil
			}
			return queryPut(id, incoming, created)
		}
	}
	if err := f(&e, put); err != nil {
		return nil, err
	}
	changed := e != before
	var revEpoch int64
	if changed {
		revEpoch, err = uint64EpochArg(e.ApprovalRevocationEpoch)
		if err != nil {
			return nil, err
		}
	}
	if optimistic && receiptID != "" {
		var inserted bool
		var scanErr error
		if changed {
			batch.Queue(optimisticUpdateWithReceiptSQL,
				e.SessionID, e.EffectID, e.DispatchStage, e.OutcomeKnowledge, e.CancelDisposition,
				e.ApprovalProofID, e.ApprovalProofToken, e.ApprovalApprover, revEpoch,
				e.ApprovalConsumed, e.DeliveryNo, e.DispatchEpoch, nullable(e.NextReconcileAt), nullable(e.ReconcileLeaseUntil),
				nullable(e.DispatchedAt), e.UpdatedAt, e.LastRetryClaim,
				nullableBytes(e.ParamsJSON), nullableBytes(e.SafetyProjectionProto), e.TargetEffectID,
				e.AuthorizationEpoch, e.ExecutionProofID, nullable(e.ExecutionProofExpiresAt), e.ConsumedDeliveryNo,
				nullableBytes(e.PreparedCommand), nullableBytes(e.DisplayManifestJCS), e.ResourceVersion,
				receiptID, receipt.DispatchEpoch, receipt.Outcome, receipt.Cancel, receipt.EvidenceRef, receipt.MetadataSHA256, at,
			).QueryRow(func(row pgx.Row) error {
				scanErr = row.Scan(&inserted)
				return scanErr
			})
		} else {
			batch.Queue(optimisticInsertReceiptOnlySQL,
				key.SessionID, key.EffectID, receiptID, receipt.DispatchEpoch,
				receipt.Outcome, receipt.Cancel, receipt.EvidenceRef, receipt.MetadataSHA256, at,
			).QueryRow(func(row pgx.Row) error {
				scanErr = row.Scan(&inserted)
				return scanErr
			})
		}
		return func() error {
			if scanErr != nil {
				return scanErr
			}
			if inserted {
				return nil
			}
			// 罕见回退：已存在同名回执，使用精确查询路径重算并补写。
			e2 := before
			receiptID, receipt, at = "", effect.Receipt{}, time.Time{}
			if err := f(&e2, queryPut); err != nil {
				return err
			}
			return b.execUpdate(ctx, tx, key, before, e2, receiptID, receipt, at)
		}, nil
	}
	if receiptID != "" {
		batch.Queue(insertReceiptSQL, key.SessionID, key.EffectID, receiptID, receipt.DispatchEpoch,
			receipt.Outcome, receipt.Cancel, receipt.EvidenceRef, receipt.MetadataSHA256, at)
	}
	if changed {
		batch.Queue(updateEffectSQL,
			e.SessionID, e.EffectID, e.DispatchStage, e.OutcomeKnowledge, e.CancelDisposition,
			e.ApprovalProofID, e.ApprovalProofToken, e.ApprovalApprover, revEpoch,
			e.ApprovalConsumed, e.DeliveryNo, e.DispatchEpoch, nullable(e.NextReconcileAt), nullable(e.ReconcileLeaseUntil),
			nullable(e.DispatchedAt), e.UpdatedAt, e.LastRetryClaim,
			nullableBytes(e.ParamsJSON), nullableBytes(e.SafetyProjectionProto), e.TargetEffectID,
			e.AuthorizationEpoch, e.ExecutionProofID, nullable(e.ExecutionProofExpiresAt), e.ConsumedDeliveryNo,
			nullableBytes(e.PreparedCommand), nullableBytes(e.DisplayManifestJCS), e.ResourceVersion)
	}
	return func() error { return nil }, nil
}

func (b *Backend) execUpdate(ctx context.Context, tx pgx.Tx, key effect.Key, before, e effect.Effect, receiptID string, receipt effect.Receipt, at time.Time) error {
	changed := e != before
	revEpoch, err := uint64EpochArg(e.ApprovalRevocationEpoch)
	if changed && err != nil {
		return err
	}
	if receiptID != "" && changed {
		batch := &pgx.Batch{}
		batch.Queue(insertReceiptSQL, key.SessionID, key.EffectID, receiptID, receipt.DispatchEpoch,
			receipt.Outcome, receipt.Cancel, receipt.EvidenceRef, receipt.MetadataSHA256, at)
		batch.Queue(updateEffectSQL,
			e.SessionID, e.EffectID, e.DispatchStage, e.OutcomeKnowledge, e.CancelDisposition,
			e.ApprovalProofID, e.ApprovalProofToken, e.ApprovalApprover, revEpoch,
			e.ApprovalConsumed, e.DeliveryNo, e.DispatchEpoch, nullable(e.NextReconcileAt), nullable(e.ReconcileLeaseUntil),
			nullable(e.DispatchedAt), e.UpdatedAt, e.LastRetryClaim,
			nullableBytes(e.ParamsJSON), nullableBytes(e.SafetyProjectionProto), e.TargetEffectID,
			e.AuthorizationEpoch, e.ExecutionProofID, nullable(e.ExecutionProofExpiresAt), e.ConsumedDeliveryNo,
			nullableBytes(e.PreparedCommand), nullableBytes(e.DisplayManifestJCS), e.ResourceVersion)
		return tx.SendBatch(ctx, batch).Close()
	}
	if receiptID != "" {
		_, err = tx.Exec(ctx, insertReceiptSQL, key.SessionID, key.EffectID, receiptID, receipt.DispatchEpoch,
			receipt.Outcome, receipt.Cancel, receipt.EvidenceRef, receipt.MetadataSHA256, at)
		return err
	}
	if changed {
		_, err = tx.Exec(ctx, updateEffectSQL,
			e.SessionID, e.EffectID, e.DispatchStage, e.OutcomeKnowledge, e.CancelDisposition,
			e.ApprovalProofID, e.ApprovalProofToken, e.ApprovalApprover, revEpoch,
			e.ApprovalConsumed, e.DeliveryNo, e.DispatchEpoch, nullable(e.NextReconcileAt), nullable(e.ReconcileLeaseUntil),
			nullable(e.DispatchedAt), e.UpdatedAt, e.LastRetryClaim,
			nullableBytes(e.ParamsJSON), nullableBytes(e.SafetyProjectionProto), e.TargetEffectID,
			e.AuthorizationEpoch, e.ExecutionProofID, nullable(e.ExecutionProofExpiresAt), e.ConsumedDeliveryNo,
			nullableBytes(e.PreparedCommand), nullableBytes(e.DisplayManifestJCS), e.ResourceVersion)
		return err
	}
	return nil
}

func (b *Backend) Update(ctx context.Context, key effect.Key, f func(*effect.Effect, effect.PutReceipt) error) (effect.Effect, error) {
	var result effect.Effect
	err := b.inTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		batch := &pgx.Batch{}
		var updated effect.Effect
		finish, err := b.PrepareBatchUpdate(ctx, tx, key, func(cur *effect.Effect, put effect.PutReceipt) error {
			if err := f(cur, put); err != nil {
				return err
			}
			updated = *cur
			return nil
		}, batch)
		if err != nil {
			return err
		}
		if batch.Len() > 0 {
			if err := tx.SendBatch(ctx, batch).Close(); err != nil {
				return err
			}
		}
		if err := finish(); err != nil {
			return err
		}
		result = updated
		return nil
	})
	return result, err
}

func (b *Backend) DeleteSession(ctx context.Context, sid string) error {
	del := func(ctx context.Context) error {
		if _, err := pg.Exec(ctx, b.pool, `DELETE FROM proposal_receipts WHERE session_id=$1`, sid); err != nil {
			return err
		}
		_, err := pg.Exec(ctx, b.pool, `DELETE FROM effects WHERE session_id=$1`, sid)
		return err
	}
	if tx, joined, err := pg.Tx(ctx, b.pool); err != nil {
		return err
	} else if joined {
		if err := pg.LockSession(ctx, b.pool, tx, sid); err != nil {
			return err
		}
		return del(ctx)
	}
	return b.inTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		if err := pg.LockSession(ctx, b.pool, tx, sid); err != nil {
			return err
		}
		return del(ctx)
	})
}

func (b *Backend) HasSession(ctx context.Context, sid string) (bool, error) {
	r, err := b.reader(ctx)
	if err != nil {
		return false, err
	}
	var has bool
	err = r.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM effects WHERE session_id=$1)
		OR EXISTS (SELECT 1 FROM effect_receipts WHERE session_id=$1)
		OR EXISTS (SELECT 1 FROM proposal_receipts WHERE session_id=$1)`, sid).Scan(&has)
	return has, err
}
