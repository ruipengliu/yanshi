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
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
)

type backend struct{ pool *pgxpool.Pool }

func New(pool *pgxpool.Pool, clk clock.Clock, deleted lifecycle.TombstoneReader) (*effect.Ledger, *effect.Proposals) {
	b := backend{pool: pool}
	if deleted != nil {
		deleted = txDeletions{deleted, b}
	}
	return effect.NewLedger(b, clk, deleted), effect.NewProposals(proposals{b}, clk, deleted)
}

// WithTx 让提案接受、效果转移和事件调用共用同一个 Session 的事务。
// 调用方必须将任一步失败视为整体失败并回滚。
func WithTx(ctx context.Context, pool *pgxpool.Pool, tx pgx.Tx) context.Context {
	return pg.WithTx(ctx, pool, tx)
}

func (b backend) inTx(ctx context.Context, f func(context.Context, pgx.Tx) error) error {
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

// 事务内的墓碑复查沿用同一连接，避免小连接池因二次借连接而阻塞。
type txDeletions struct {
	lifecycle.TombstoneReader
	backend
}

func (d txDeletions) Get(ctx context.Context, sid string) (*lifecycle.Tombstone, error) {
	tx, joined, err := pg.Tx(ctx, d.pool)
	if err != nil {
		return nil, err
	}
	if !joined {
		return d.TombstoneReader.Get(ctx, sid)
	}
	if state := pg.SessionState(ctx, d.pool); state != nil && state.LiveSessions[sid] {
		// 本事务已持有统一会话锁且确认无墓碑，并发清扫者须等待本事务提交后才会清扫。
		return nil, lifecycle.ErrNotFound
	}
	var gone bool
	err = tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM session_tombstones WHERE session_id = $1)`, sid).Scan(&gone)
	if err == nil && !gone {
		return nil, lifecycle.ErrNotFound
	}
	return &lifecycle.Tombstone{SessionID: sid}, err
}

type rowReader interface {
	QueryRow(context.Context, string, ...any) pgx.Row
	SendBatch(context.Context, *pgx.Batch) pgx.BatchResults
}

func (b backend) reader(ctx context.Context) (rowReader, error) {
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
func (b backend) lockLiveSession(ctx context.Context, tx pgx.Tx, sid string) error {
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

func (b backend) Insert(ctx context.Context, e effect.Effect) error {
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

func (b backend) Get(ctx context.Context, key effect.Key) (effect.Effect, error) {
	r, err := b.reader(ctx)
	if err != nil {
		return effect.Effect{}, err
	}
	if !validPGText(key.SessionID, key.EffectID) {
		return effect.Effect{}, effect.ErrNotFound
	}
	return scanEffect(r.QueryRow(ctx, `SELECT `+columns+` FROM effects WHERE session_id=$1 AND effect_id=$2`, key.SessionID, key.EffectID))
}

func (b backend) GetReceipt(ctx context.Context, key effect.Key, receiptID string) (effect.Receipt, bool, error) {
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

func (b backend) Update(ctx context.Context, key effect.Key, f func(*effect.Effect, effect.PutReceipt) error) (effect.Effect, error) {
	var result effect.Effect
	err := b.inTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		if !validPGText(key.SessionID, key.EffectID) {
			return effect.ErrNotFound
		}
		if err := b.lockLiveSession(ctx, tx, key.SessionID); err != nil {
			return err
		}
		e, err := scanEffect(tx.QueryRow(ctx, `SELECT `+columns+` FROM effects WHERE session_id=$1 AND effect_id=$2 FOR UPDATE`, key.SessionID, key.EffectID))
		if err != nil {
			return err
		}
		before := e
		// 先核对重复标识，再在转移校验通过时写入，避免调用方捕获业务错误后提交孤立回执。
		var receiptID string
		var receipt effect.Receipt
		var at time.Time
		if err := f(&e, func(id string, incoming effect.Receipt, created time.Time) (bool, error) {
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
		}); err != nil {
			return err
		}
		changed := e != before
		revEpoch, err := uint64EpochArg(e.ApprovalRevocationEpoch)
		if changed && err != nil {
			return err
		}
		const insertReceiptSQL = `INSERT INTO effect_receipts
			(session_id,effect_id,receiver_receipt_id,dispatch_epoch,outcome_knowledge,cancel_disposition,evidence_ref,metadata_sha256,created_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`
		const updateEffectSQL = `UPDATE effects SET dispatch_stage=$3,outcome_knowledge=$4,cancel_disposition=$5,
			approval_proof_id=$6,approval_proof_token=$7,approval_approver=$8,approval_revocation_epoch=$9,
			approval_consumed=$10,delivery_no=$11,dispatch_epoch=$12,next_reconcile_at=$13,
			reconcile_lease_until=$14,dispatched_at=$15,updated_at=$16,last_retry_claim=$17,
			params_json=$18,safety_projection_proto=$19,target_effect_id=$20,
			authorization_epoch=$21,execution_proof_id=$22,execution_proof_expires_at=$23,consumed_delivery_no=$24,
			prepared_command=$25,display_manifest_jcs=$26,resource_version=$27 WHERE session_id=$1 AND effect_id=$2`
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
			if err := tx.SendBatch(ctx, batch).Close(); err != nil {
				return err
			}
		} else if receiptID != "" {
			if _, err = tx.Exec(ctx, insertReceiptSQL, key.SessionID, key.EffectID, receiptID, receipt.DispatchEpoch,
				receipt.Outcome, receipt.Cancel, receipt.EvidenceRef, receipt.MetadataSHA256, at); err != nil {
				return err
			}
		} else if changed {
			_, err = tx.Exec(ctx, updateEffectSQL,
				e.SessionID, e.EffectID, e.DispatchStage, e.OutcomeKnowledge, e.CancelDisposition,
				e.ApprovalProofID, e.ApprovalProofToken, e.ApprovalApprover, revEpoch,
				e.ApprovalConsumed, e.DeliveryNo, e.DispatchEpoch, nullable(e.NextReconcileAt), nullable(e.ReconcileLeaseUntil),
				nullable(e.DispatchedAt), e.UpdatedAt, e.LastRetryClaim,
				nullableBytes(e.ParamsJSON), nullableBytes(e.SafetyProjectionProto), e.TargetEffectID,
				e.AuthorizationEpoch, e.ExecutionProofID, nullable(e.ExecutionProofExpiresAt), e.ConsumedDeliveryNo,
				nullableBytes(e.PreparedCommand), nullableBytes(e.DisplayManifestJCS), e.ResourceVersion)
			if err != nil {
				return err
			}
		}
		result = e
		return nil
	})
	return result, err
}

func (b backend) CompleteOutputFast(ctx context.Context, expected, updated effect.Effect, receiptID string, now time.Time) error {
	revEpoch, err := uint64EpochArg(expected.ApprovalRevocationEpoch)
	if err != nil {
		return err
	}
	if _, err := uint64EpochArg(updated.ApprovalRevocationEpoch); err != nil {
		return err
	}
	return b.inTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		if !validPGText(expected.SessionID, expected.EffectID, receiptID) {
			return effect.ErrNotFound
		}
		if err := b.lockLiveSession(ctx, tx, expected.SessionID); err != nil {
			return err
		}
		var found, inserted bool
		err := tx.QueryRow(ctx, `WITH cur AS (
			SELECT 1 FROM effects WHERE session_id=$1 AND effect_id=$2 FOR UPDATE
		), upd AS (
			UPDATE effects SET
				dispatch_stage='dispatch_started', outcome_knowledge='succeeded', cancel_disposition='none',
				approval_proof_token='', delivery_no=$47, dispatch_epoch=$48,
				next_reconcile_at=NULL, reconcile_lease_until=NULL, dispatched_at=$49, updated_at=$50,
				params_json=NULL, safety_projection_proto=NULL, prepared_command=NULL, display_manifest_jcs=NULL
			WHERE session_id=$1 AND effect_id=$2
				AND EXISTS (SELECT 1 FROM cur)
				AND NOT EXISTS (SELECT 1 FROM effect_receipts WHERE session_id=$1 AND effect_id=$2 AND receiver_receipt_id=$46)
				AND exec_id=$3 AND adapter_id=$4 AND capability_id=$5 AND capability_version=$6
				AND idempotency_mode=$7 AND idempotency_window_seconds=$8 AND reconcile_mode=$9 AND cancel_mode=$10
				AND dispatch_stage=$11 AND outcome_knowledge=$12 AND cancel_disposition=$13
				AND params_sha256=$14 AND projection_sha256=$15 AND approval_proof_id=$16
				AND approval_proof_token=$17 AND approval_approver=$18 AND approval_revocation_epoch=$19
				AND approval_consumed=$20 AND delivery_no=$21 AND dispatch_epoch=$22
				AND recipient=$23 AND resource=$24 AND compensation_of=$25 AND target_effect_id=$26
				AND next_reconcile_at IS NOT DISTINCT FROM $27 AND reconcile_until=$28
				AND reconcile_claim=$29 AND last_retry_claim=$30
				AND reconcile_lease_until IS NOT DISTINCT FROM $31 AND accepts_late_evidence=$32
				AND dispatched_at IS NOT DISTINCT FROM $33 AND updated_at=$34 AND created_at=$35
				AND proposal_id=$36 AND params_json IS NOT DISTINCT FROM $37
				AND safety_projection_proto IS NOT DISTINCT FROM $38
				AND authorization_epoch=$39 AND execution_proof_id=$40
				AND execution_proof_expires_at IS NOT DISTINCT FROM $41 AND consumed_delivery_no=$42
				AND prepared_command IS NOT DISTINCT FROM $43 AND display_manifest_jcs IS NOT DISTINCT FROM $44
				AND resource_version=$45
			RETURNING 1
		), ins_rec AS (
			INSERT INTO effect_receipts
				(session_id,effect_id,receiver_receipt_id,dispatch_epoch,outcome_knowledge,cancel_disposition,evidence_ref,created_at)
			SELECT $1,$2,$46,$48,'succeeded','none','',$50 FROM upd
			RETURNING 1
		)
		SELECT EXISTS (SELECT 1 FROM cur), EXISTS (SELECT 1 FROM ins_rec)`,
			expected.SessionID, expected.EffectID, expected.ExecID, expected.AdapterID, expected.CapabilityID, expected.CapabilityVersion,
			expected.IdempotencyMode, int64(expected.IdempotencyWindowSeconds), expected.ReconcileMode, expected.CancelMode,
			expected.DispatchStage, expected.OutcomeKnowledge, expected.CancelDisposition,
			expected.ParamsSHA256, expected.ProjectionSHA256, expected.ApprovalProofID,
			expected.ApprovalProofToken, expected.ApprovalApprover, revEpoch,
			expected.ApprovalConsumed, expected.DeliveryNo, expected.DispatchEpoch,
			expected.Recipient, expected.Resource, expected.CompensationOf, expected.TargetEffectID,
			nullable(expected.NextReconcileAt), expected.ReconcileUntil,
			expected.ReconcileClaim, expected.LastRetryClaim,
			nullable(expected.ReconcileLeaseUntil), expected.AcceptsLateEvidence,
			nullable(expected.DispatchedAt), expected.UpdatedAt, expected.CreatedAt,
			expected.ProposalID, nullableBytes(expected.ParamsJSON), nullableBytes(expected.SafetyProjectionProto),
			expected.AuthorizationEpoch, expected.ExecutionProofID, nullable(expected.ExecutionProofExpiresAt), expected.ConsumedDeliveryNo,
			nullableBytes(expected.PreparedCommand), nullableBytes(expected.DisplayManifestJCS), expected.ResourceVersion,
			receiptID, updated.DeliveryNo, updated.DispatchEpoch, nullable(updated.DispatchedAt), now).
			Scan(&found, &inserted)
		if err != nil {
			return err
		}
		if !found {
			return effect.ErrNotFound
		}
		if !inserted {
			return effect.ErrConflict
		}
		return nil
	})
}

func (b backend) DeleteSession(ctx context.Context, sid string) error {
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

func (b backend) HasSession(ctx context.Context, sid string) (bool, error) {
	return b.hasSession(ctx, sid, `SELECT EXISTS (SELECT 1 FROM effects WHERE session_id=$1)
		OR EXISTS (SELECT 1 FROM effect_receipts WHERE session_id=$1)
		OR EXISTS (SELECT 1 FROM proposal_receipts WHERE session_id=$1)`)
}

func (b backend) hasSession(ctx context.Context, sid, query string) (bool, error) {
	r, err := b.reader(ctx)
	if err != nil {
		return false, err
	}
	var has bool
	err = r.QueryRow(ctx, query, sid).Scan(&has)
	return has, err
}

func (b backend) deleteSession(ctx context.Context, sid, table string) error {
	del := func(ctx context.Context) error {
		_, err := pg.Exec(ctx, b.pool, `DELETE FROM `+table+` WHERE session_id=$1`, sid)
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
