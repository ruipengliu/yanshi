// Package pgeffect 持久化外部效果、接收方证据和提案回执。
package pgeffect

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

type backend struct{ pool *pgxpool.Pool }
type proposals struct{ backend }

func New(pool *pgxpool.Pool, clk clock.Clock, deleted lifecycle.Deletions) (*effect.Ledger, *effect.Proposals) {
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
	lifecycle.Deletions
	backend
}

func (d txDeletions) Get(ctx context.Context, sid string) (*lifecycle.Tombstone, error) {
	tx, joined, err := pg.Tx(ctx, d.pool)
	if err != nil {
		return nil, err
	}
	if !joined {
		return d.Deletions.Get(ctx, sid)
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

// 创建与清扫使用统一会话锁（443447）；外部事务中的插入尚未提交时，Janitor 也必须等到它可见后再清扫。
// 先标墓碑再清扫，所以先拿到锁的清扫者结束后，创建者会读到墓碑并拒绝插入。
func (b backend) lockLiveSession(ctx context.Context, tx pgx.Tx, sid string) error {
	state := pg.SessionState(ctx, b.pool)
	if state != nil && state.LiveSessions[sid] {
		return nil
	}
	if err := pg.LockSession(ctx, b.pool, tx, sid); err != nil {
		return err
	}
	// 必须在取得事务锁后的新语句中检查墓碑与围栏，确保 READ COMMITTED 下看到持锁等待期间提交的状态。
	slot := pg.SessionSlotArg(sid)
	var gone, fenced bool
	var err error
	if slot >= 0 {
		err = tx.QueryRow(ctx, `SELECT
			EXISTS (SELECT 1 FROM session_tombstones WHERE session_id = $1),
			EXISTS (SELECT 1 FROM slot_fences WHERE slot = $2 AND state = 'fenced')`, sid, slot).Scan(&gone, &fenced)
	} else {
		err = tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM session_tombstones WHERE session_id = $1)`, sid).Scan(&gone)
	}
	if err != nil {
		return err
	}
	if fenced {
		return shard.ErrSlotFenced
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

const columns = `session_id, effect_id, exec_id, adapter_id, capability_id, capability_version,
	idempotency_mode, idempotency_window_seconds, reconcile_mode, cancel_mode, dispatch_stage,
	outcome_knowledge, cancel_disposition, params_sha256, projection_sha256, approval_proof_id,
	approval_proof_token, approval_approver, approval_revocation_epoch,
	approval_consumed, delivery_no, dispatch_epoch, recipient, resource, compensation_of, target_effect_id,
	next_reconcile_at, reconcile_until, reconcile_claim, last_retry_claim, reconcile_lease_until, accepts_late_evidence,
	dispatched_at, updated_at, created_at, proposal_id, params_json, safety_projection_proto,
	authorization_epoch, execution_proof_id, execution_proof_expires_at, consumed_delivery_no,
	prepared_command, display_manifest_jcs, resource_version`

func scanEffect(row pgx.Row) (effect.Effect, error) {
	var e effect.Effect
	var next, leased, dispatched, executionExpires *time.Time
	var paramsJSON, safetyProjection, preparedCommand, displayManifest []byte
	var revocationEpoch, authorizationEpoch int64
	err := row.Scan(&e.SessionID, &e.EffectID, &e.ExecID, &e.AdapterID, &e.CapabilityID, &e.CapabilityVersion,
		&e.IdempotencyMode, &e.IdempotencyWindowSeconds, &e.ReconcileMode, &e.CancelMode, &e.DispatchStage,
		&e.OutcomeKnowledge, &e.CancelDisposition, &e.ParamsSHA256, &e.ProjectionSHA256, &e.ApprovalProofID,
		&e.ApprovalProofToken, &e.ApprovalApprover, &revocationEpoch,
		&e.ApprovalConsumed, &e.DeliveryNo, &e.DispatchEpoch, &e.Recipient, &e.Resource, &e.CompensationOf, &e.TargetEffectID,
		&next, &e.ReconcileUntil, &e.ReconcileClaim, &e.LastRetryClaim, &leased, &e.AcceptsLateEvidence,
		&dispatched, &e.UpdatedAt, &e.CreatedAt, &e.ProposalID, &paramsJSON, &safetyProjection,
		&authorizationEpoch, &e.ExecutionProofID, &executionExpires, &e.ConsumedDeliveryNo,
		&preparedCommand, &displayManifest, &e.ResourceVersion)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return effect.Effect{}, effect.ErrNotFound
		}
		return effect.Effect{}, err
	}
	if authorizationEpoch > 0 {
		e.AuthorizationEpoch = uint64(authorizationEpoch)
	}
	if executionExpires != nil {
		e.ExecutionProofExpiresAt = executionExpires.UTC()
	}
	e.PreparedCommand, e.DisplayManifestJCS = string(preparedCommand), string(displayManifest)
	if revocationEpoch > 0 {
		e.ApprovalRevocationEpoch = uint64(revocationEpoch)
	}
	if len(paramsJSON) > 0 {
		e.ParamsJSON = string(paramsJSON)
	}
	if len(safetyProjection) > 0 {
		e.SafetyProjectionProto = string(safetyProjection)
	}
	if next != nil {
		e.NextReconcileAt = next.UTC()
	}
	if leased != nil {
		e.ReconcileLeaseUntil = leased.UTC()
	}
	if dispatched != nil {
		e.DispatchedAt = dispatched.UTC()
	}
	e.ReconcileUntil, e.UpdatedAt, e.CreatedAt = e.ReconcileUntil.UTC(), e.UpdatedAt.UTC(), e.CreatedAt.UTC()
	return e, err
}

func nullable(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t
}

func nullableBytes(s string) []byte {
	if s == "" {
		return nil
	}
	return []byte(s)
}

func uint64EpochArg(v uint64) (int64, error) {
	if v > math.MaxInt64 {
		return 0, effect.ErrInvalid
	}
	return int64(v), nil
}

func (b backend) Insert(ctx context.Context, e effect.Effect) error {
	return b.inTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		if err := b.lockLiveSession(ctx, tx, e.SessionID); err != nil {
			return err
		}
		revEpoch, err := uint64EpochArg(e.ApprovalRevocationEpoch)
		if err != nil {
			return err
		}
		tag, err := pg.Exec(ctx, b.pool, `INSERT INTO effects (`+columns+`)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,
				NULL,$27,0,0,NULL,$28,NULL,$29,$30,$31,$32,$33,$34,$35,$36,$37,$38,$39,$40) ON CONFLICT DO NOTHING`,
			e.SessionID, e.EffectID, e.ExecID, e.AdapterID, e.CapabilityID, e.CapabilityVersion,
			e.IdempotencyMode, int64(e.IdempotencyWindowSeconds), e.ReconcileMode, e.CancelMode, e.DispatchStage,
			e.OutcomeKnowledge, e.CancelDisposition, e.ParamsSHA256, e.ProjectionSHA256, e.ApprovalProofID,
			e.ApprovalProofToken, e.ApprovalApprover, revEpoch,
			e.ApprovalConsumed, e.DeliveryNo, e.DispatchEpoch, e.Recipient, e.Resource, e.CompensationOf, e.TargetEffectID,
			e.ReconcileUntil, e.AcceptsLateEvidence, e.UpdatedAt, e.CreatedAt,
			e.ProposalID, nullableBytes(e.ParamsJSON), nullableBytes(e.SafetyProjectionProto),
			e.AuthorizationEpoch, e.ExecutionProofID, nullable(e.ExecutionProofExpiresAt), e.ConsumedDeliveryNo,
			nullableBytes(e.PreparedCommand), nullableBytes(e.DisplayManifestJCS), e.ResourceVersion)
		if err == nil && tag.RowsAffected() == 0 {
			return effect.ErrConflict
		}
		return err
	})
}

func validPGText(values ...string) bool {
	for _, v := range values {
		if !utf8.ValidString(v) || strings.ContainsRune(v, 0) {
			return false
		}
	}
	return true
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
			err := tx.QueryRow(ctx, `SELECT dispatch_epoch, outcome_knowledge, cancel_disposition, evidence_ref
				FROM effect_receipts WHERE session_id=$1 AND effect_id=$2 AND receiver_receipt_id=$3`,
				key.SessionID, key.EffectID, id).Scan(&old.DispatchEpoch, &old.Outcome, &old.Cancel, &old.EvidenceRef)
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
			(session_id,effect_id,receiver_receipt_id,dispatch_epoch,outcome_knowledge,cancel_disposition,evidence_ref,created_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`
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
				receipt.Outcome, receipt.Cancel, receipt.EvidenceRef, at)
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
				receipt.Outcome, receipt.Cancel, receipt.EvidenceRef, at); err != nil {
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

const reconcileDueSQL = `FROM effects
		WHERE dispatch_stage='dispatch_started' AND next_reconcile_at <= $1
			AND NOT EXISTS (SELECT FROM slot_fences f WHERE f.slot=yanshi_session_slot(effects.session_id) AND f.state<>'')
			AND (reconcile_lease_until IS NULL OR reconcile_lease_until <= $1)
		ORDER BY next_reconcile_at, session_id COLLATE "C", effect_id COLLATE "C"`

func (b backend) PeekDue(ctx context.Context, now time.Time) (effect.Key, time.Time, error) {
	if err := pg.CheckPool(ctx, nil); err != nil {
		return effect.Key{}, time.Time{}, err
	}
	var key effect.Key
	var at time.Time
	err := b.pool.QueryRow(ctx, `SELECT session_id,effect_id,next_reconcile_at `+reconcileDueSQL+` LIMIT 1`, now).Scan(&key.SessionID, &key.EffectID, &at)
	if errors.Is(err, pgx.ErrNoRows) {
		err = effect.ErrNotFound
	}
	return key, at, err
}

func (b backend) Claim(ctx context.Context, now, until time.Time, limit int) ([]effect.Effect, error) {
	// 扫描仅用于候选认领，所有履约写入仍按单个 Session 路由。
	if pg.CheckPool(ctx, nil) != nil {
		return nil, fmt.Errorf("pgeffect: reconciliation scan requires a standalone transaction")
	}
	rows, err := b.pool.Query(ctx, `WITH due AS (
		SELECT session_id,effect_id `+reconcileDueSQL+` LIMIT $3 FOR UPDATE SKIP LOCKED
	), claimed AS (
		UPDATE effects e SET reconcile_claim=e.reconcile_claim+1,reconcile_lease_until=$2,updated_at=$1
		FROM due WHERE e.session_id=due.session_id AND e.effect_id=due.effect_id RETURNING e.*
	)
	SELECT `+columns+` FROM claimed ORDER BY next_reconcile_at, session_id COLLATE "C", effect_id COLLATE "C"`, now, until, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (effect.Effect, error) { return scanEffect(row) })
}

func (b backend) DeleteSession(ctx context.Context, sid string) error {
	return b.deleteSession(ctx, sid, "effects")
}

func (b backend) HasSession(ctx context.Context, sid string) (bool, error) {
	return b.hasSession(ctx, sid, `SELECT EXISTS (SELECT 1 FROM effects WHERE session_id=$1)
		OR EXISTS (SELECT 1 FROM effect_receipts WHERE session_id=$1)`)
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

const proposalSelect = `SELECT proposal_digest,accepted_seq,result_json,created_at
	FROM proposal_receipts WHERE session_id=$1 AND proposal_id=$2`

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

func (b backend) InsertMany(ctx context.Context, rows []effect.Effect) error {
	if len(rows) == 0 {
		return nil
	}
	if len(rows) == 1 {
		return b.Insert(ctx, rows[0])
	}
	return b.inTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		seen := make(map[string]bool, 1)
		for _, e := range rows {
			if _, err := uint64EpochArg(e.ApprovalRevocationEpoch); err != nil {
				return err
			}
			if !seen[e.SessionID] {
				seen[e.SessionID] = true
				if err := b.lockLiveSession(ctx, tx, e.SessionID); err != nil {
					return err
				}
			}
		}
		batch := &pgx.Batch{}
		for _, e := range rows {
			revEpoch, err := uint64EpochArg(e.ApprovalRevocationEpoch)
			if err != nil {
				return err
			}
			batch.Queue(`INSERT INTO effects (`+columns+`)
				VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,
					NULL,$27,0,0,NULL,$28,NULL,$29,$30,$31,$32,$33,$34,$35,$36,$37,$38,$39,$40) ON CONFLICT DO NOTHING`,
				e.SessionID, e.EffectID, e.ExecID, e.AdapterID, e.CapabilityID, e.CapabilityVersion,
				e.IdempotencyMode, int64(e.IdempotencyWindowSeconds), e.ReconcileMode, e.CancelMode, e.DispatchStage,
				e.OutcomeKnowledge, e.CancelDisposition, e.ParamsSHA256, e.ProjectionSHA256, e.ApprovalProofID,
				e.ApprovalProofToken, e.ApprovalApprover, revEpoch,
				e.ApprovalConsumed, e.DeliveryNo, e.DispatchEpoch, e.Recipient, e.Resource, e.CompensationOf, e.TargetEffectID,
				e.ReconcileUntil, e.AcceptsLateEvidence, e.UpdatedAt, e.CreatedAt,
				e.ProposalID, nullableBytes(e.ParamsJSON), nullableBytes(e.SafetyProjectionProto),
				e.AuthorizationEpoch, e.ExecutionProofID, nullable(e.ExecutionProofExpiresAt), e.ConsumedDeliveryNo,
				nullableBytes(e.PreparedCommand), nullableBytes(e.DisplayManifestJCS), e.ResourceVersion)
		}
		br := tx.SendBatch(ctx, batch)
		defer func() { _ = br.Close() }()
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
	})
}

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

func (b backend) InsertWithProposalReceipt(ctx context.Context, other effect.ProposalReceipts, rows []effect.Effect, in effect.ProposalReceipt) (effect.ProposalReceipt, bool, error) {
	otherP, ok := other.(proposals)
	if !ok || otherP.pool != b.pool {
		return effect.ProposalReceipt{}, false, nil
	}
	var out effect.ProposalReceipt
	err := b.inTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		seen := make(map[string]bool, 1)
		seen[in.SessionID] = true
		if err := b.lockLiveSession(ctx, tx, in.SessionID); err != nil {
			return err
		}
		for _, e := range rows {
			if _, err := uint64EpochArg(e.ApprovalRevocationEpoch); err != nil {
				return err
			}
			if !seen[e.SessionID] {
				seen[e.SessionID] = true
				if err := b.lockLiveSession(ctx, tx, e.SessionID); err != nil {
					return err
				}
			}
		}
		batch := &pgx.Batch{}
		batch.Queue(insertProposalCTE, in.SessionID, in.ProposalID, in.ProposalDigest, in.AcceptedSeq, in.ResultJSON, in.CreatedAt)
		for _, e := range rows {
			revEpoch, err := uint64EpochArg(e.ApprovalRevocationEpoch)
			if err != nil {
				return err
			}
			batch.Queue(insertEffectSQL,
				e.SessionID, e.EffectID, e.ExecID, e.AdapterID, e.CapabilityID, e.CapabilityVersion,
				e.IdempotencyMode, int64(e.IdempotencyWindowSeconds), e.ReconcileMode, e.CancelMode, e.DispatchStage,
				e.OutcomeKnowledge, e.CancelDisposition, e.ParamsSHA256, e.ProjectionSHA256, e.ApprovalProofID,
				e.ApprovalProofToken, e.ApprovalApprover, revEpoch,
				e.ApprovalConsumed, e.DeliveryNo, e.DispatchEpoch, e.Recipient, e.Resource, e.CompensationOf, e.TargetEffectID,
				e.ReconcileUntil, e.AcceptsLateEvidence, e.UpdatedAt, e.CreatedAt,
				e.ProposalID, nullableBytes(e.ParamsJSON), nullableBytes(e.SafetyProjectionProto),
				e.AuthorizationEpoch, e.ExecutionProofID, nullable(e.ExecutionProofExpiresAt), e.ConsumedDeliveryNo,
				nullableBytes(e.PreparedCommand), nullableBytes(e.DisplayManifestJCS), e.ResourceVersion)
		}
		br := tx.SendBatch(ctx, batch)
		defer func() { _ = br.Close() }()
		out = effect.ProposalReceipt{SessionID: in.SessionID, ProposalID: in.ProposalID}
		err := br.QueryRow().Scan(&out.ProposalDigest, &out.AcceptedSeq, &out.ResultJSON, &out.CreatedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return effect.ErrNotFound
		}
		if err != nil {
			return err
		}
		out.CreatedAt = out.CreatedAt.UTC()
		if out.ProposalDigest != in.ProposalDigest {
			return effect.ErrProposalDigestConflict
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
	})
	return out, true, err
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

func (p proposals) PutProposalReceipt(ctx context.Context, in effect.ProposalReceipt) (effect.ProposalReceipt, error) {
	var out effect.ProposalReceipt
	err := p.inTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		if err := p.lockLiveSession(ctx, tx, in.SessionID); err != nil {
			return err
		}
		out = effect.ProposalReceipt{SessionID: in.SessionID, ProposalID: in.ProposalID}
		err := tx.QueryRow(ctx, insertProposalCTE,
			in.SessionID, in.ProposalID, in.ProposalDigest, in.AcceptedSeq, in.ResultJSON, in.CreatedAt).
			Scan(&out.ProposalDigest, &out.AcceptedSeq, &out.ResultJSON, &out.CreatedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return effect.ErrNotFound
		}
		out.CreatedAt = out.CreatedAt.UTC()
		if err == nil && out.ProposalDigest != in.ProposalDigest {
			return effect.ErrProposalDigestConflict
		}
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

func (b backend) ReconcileStats(ctx context.Context) (effect.ReconcileStats, error) {
	var out effect.ReconcileStats
	var oldest *time.Time
	err := b.pool.QueryRow(ctx, `SELECT p.pending,
		(SELECT count(*) FROM effects WHERE dispatch_stage='dispatch_started' AND outcome_knowledge='unknown'),
		p.oldest
		FROM (SELECT count(*) AS pending, min(dispatched_at) AS oldest
			FROM effects
			WHERE dispatch_stage='dispatch_started' AND next_reconcile_at IS NOT NULL) p`).Scan(&out.Pending, &out.Unknown, &oldest)
	if oldest != nil {
		out.Oldest = *oldest
	}
	return out, err
}
