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

	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/platform/txscope"
)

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

// 单条写入和与回执合批的写入共用同一列顺序。
func insertEffectArgs(e effect.Effect) ([]any, error) {
	revEpoch, err := uint64EpochArg(e.ApprovalRevocationEpoch)
	if err != nil {
		return nil, err
	}
	return []any{e.SessionID, e.EffectID, e.ExecID, e.AdapterID, e.CapabilityID, e.CapabilityVersion,
		e.IdempotencyMode, int64(e.IdempotencyWindowSeconds), e.ReconcileMode, e.CancelMode, e.DispatchStage,
		e.OutcomeKnowledge, e.CancelDisposition, e.ParamsSHA256, e.ProjectionSHA256, e.ApprovalProofID,
		e.ApprovalProofToken, e.ApprovalApprover, revEpoch,
		e.ApprovalConsumed, e.DeliveryNo, e.DispatchEpoch, e.Recipient, e.Resource, e.CompensationOf, e.TargetEffectID,
		e.ReconcileUntil, e.AcceptsLateEvidence, e.UpdatedAt, e.CreatedAt,
		e.ProposalID, nullableBytes(e.ParamsJSON), nullableBytes(e.SafetyProjectionProto),
		e.AuthorizationEpoch, e.ExecutionProofID, nullable(e.ExecutionProofExpiresAt), e.ConsumedDeliveryNo,
		nullableBytes(e.PreparedCommand), nullableBytes(e.DisplayManifestJCS), e.ResourceVersion}, nil
}

func validPGText(values ...string) bool {
	for _, v := range values {
		if !utf8.ValidString(v) || strings.ContainsRune(v, 0) {
			return false
		}
	}
	return true
}

const reconcileDueSQL = `FROM effects
		WHERE dispatch_stage='dispatch_started' AND next_reconcile_at <= $1
			AND NOT EXISTS (SELECT FROM slot_fences f WHERE f.slot=yanshi_session_slot(effects.session_id) AND f.state<>'')
			AND (reconcile_lease_until IS NULL OR reconcile_lease_until <= $1)
		ORDER BY next_reconcile_at, session_id COLLATE "C", effect_id COLLATE "C"`

func (b backend) PeekDue(ctx context.Context, now time.Time) (effect.Key, time.Time, error) {
	if err := txscope.RequireOutside(ctx); err != nil {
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
	if txscope.RequireOutside(ctx) != nil {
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

func (b backend) ReconcileStats(ctx context.Context) (effect.ReconcileStats, error) {
	var out effect.ReconcileStats
	var oldest *time.Time
	err := b.pool.QueryRow(ctx, `SELECT p.pending,
		(SELECT count(*) FROM effects WHERE dispatch_stage='dispatch_started' AND outcome_knowledge='unknown'
			AND NOT EXISTS (SELECT FROM slot_fences f WHERE f.slot=yanshi_session_slot(effects.session_id) AND f.state<>'')),
		p.oldest
		FROM (SELECT count(*) AS pending, min(dispatched_at) AS oldest
			FROM effects
			WHERE dispatch_stage='dispatch_started' AND next_reconcile_at IS NOT NULL
				AND NOT EXISTS (SELECT FROM slot_fences f WHERE f.slot=yanshi_session_slot(effects.session_id) AND f.state<>'')) p`).Scan(&out.Pending, &out.Unknown, &oldest)
	if oldest != nil {
		out.Oldest = *oldest
	}
	return out, err
}
