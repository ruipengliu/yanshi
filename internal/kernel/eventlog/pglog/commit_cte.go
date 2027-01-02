package pglog

import (
	"context"
	"fmt"
	"math"

	"github.com/jackc/pgx/v5"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/pgoutbox"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/pgqueue"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type argBuilder struct {
	args []any
}

func (a *argBuilder) add(v any) string {
	a.args = append(a.args, v)
	return fmt.Sprintf("$%d", len(a.args))
}

type inputPlanMode uint8

const (
	inputNone inputPlanMode = iota
	inputWatermarkOnly
	inputSingleNewRoot
)

type inputPlan struct {
	mode inputPlanMode
	next storage.InputIndexState
	row  storage.InputAcceptance
}

type interPlanMode uint8

const (
	interNone interPlanMode = iota
	interWatermarkOnly
	interBindRun
)

type interPlan struct {
	mode      interPlanMode
	execID    string
	sourceRun string
}

type captureChanges struct {
	bindCount  int
	otherCount int
	lastExecID string
	lastSource string
}

func (c *captureChanges) BindRun(execID, runID string) {
	c.bindCount++
	c.lastExecID = execID
	c.lastSource = runID
}

func (c *captureChanges) Open(storage.InteractionRecord) { c.otherCount++ }

func (c *captureChanges) Settle(string, string, string, uint64, bool) { c.otherCount++ }

func (c *captureChanges) Invalidate(string, string, uint64) { c.otherCount++ }

func (l *Log) planCTE(sessionID string, expectedSeq uint64, events []*v1.Event) (inputPlan, interPlan, bool) {
	var ip inputPlan
	if l.inputs != nil {
		pgIn, ok := l.inputs.(InputIndex)
		if !ok || !pgIn.UsesPool(l.pool) {
			return ip, interPlan{}, false
		}
		next, rows, err := storage.ApplyInputPage(storage.InputIndexState{IndexedThroughSeq: expectedSeq}, sessionID, expectedSeq, events)
		if err != nil {
			return ip, interPlan{}, false
		}
		switch {
		case len(rows) == 0 && next.CurrentExecSeq == 0:
			ip = inputPlan{mode: inputWatermarkOnly, next: next}
		case expectedSeq > 0 && len(rows) == 1 && rows[0].CausalRootSeq > expectedSeq:
			ip = inputPlan{mode: inputSingleNewRoot, next: next, row: rows[0]}
		default:
			return ip, interPlan{}, false
		}
	}

	var xp interPlan
	if l.interactions != nil {
		pgInter, ok := l.interactions.(InteractionIndex)
		if !ok || !pgInter.UsesPool(l.pool) || storage.InteractionRequiresWatermark(events) {
			return ip, xp, false
		}
		var cap captureChanges
		applier := storage.InteractionApplier{
			BindRun:    cap.BindRun,
			Open:       cap.Open,
			Settle:     cap.Settle,
			Invalidate: cap.Invalidate,
		}
		if _, err := storage.ApplyInteractionPage(applier, expectedSeq, sessionID, expectedSeq, events); err != nil {
			return ip, xp, false
		}
		switch {
		case cap.otherCount > 0 || cap.bindCount > 1:
			return ip, xp, false
		case cap.bindCount == 1:
			xp = interPlan{mode: interBindRun, execID: cap.lastExecID, sourceRun: cap.lastSource}
		default:
			xp = interPlan{mode: interWatermarkOnly}
		}
	}
	return ip, xp, true
}

func (l *Log) buildCommitSQL(ctx context.Context, batch appendBatch, rows [][]byte, ip inputPlan, xp interPlan) (string, []any, bool, bool, error) {
	sessionID, expectedSeq := batch.scope.SessionID, batch.expected
	q, wake, envelopes := batch.queue, batch.wake, batch.envelopes
	var err error
	var ob pgoutbox.BatchArgs
	if len(envelopes) > 0 {
		ob, err = pgoutbox.PrepareBatchArgs(envelopes, l.notifier)
		if err != nil {
			return "", nil, false, false, err
		}
	}

	state := pg.SessionState(ctx, l.pool)
	locked := state != nil && state.ReadCommittedVerified && state.LockedSessions[sessionID]
	queueLock := !locked && batch.scope.EndUser != ""
	endSeq := expectedSeq + uint64(len(rows))
	var b argBuilder
	pSID := b.add(sessionID)
	pExpected := b.add(expectedSeq)
	pRows := b.add(rows)
	key := eventKey(sessionID)
	pEvCh := b.add(l.notifier.Channel(pg.TopicEvents, key))
	pEvPayload := b.add(fmt.Sprintf("%s:%d", key, endSeq))

	deletedExpr := "yanshi_session_deleted(" + pSID + ")"
	if locked || queueLock {
		deletedExpr = "EXISTS (SELECT 1 FROM session_tombstones WHERE session_id = " + pSID + ")"
	}
	if owner := batch.scope; owner.EndUser != "" {
		line, user := b.add(owner.BusinessLine), b.add(owner.EndUser)
		deletedExpr += " OR EXISTS (SELECT FROM end_user_tombstones WHERE business_line = " + line + " AND end_user = " + user + ")"
	}

	ctes := fmt.Sprintf(`fence AS (SELECT %s AS deleted),
ins AS (
	INSERT INTO events (session_id, seq, data, schema_version)
	SELECT %s, %s + t.ord, t.d, %d FROM unnest(%s::bytea[]) WITH ORDINALITY AS t(d, ord)
	WHERE NOT (SELECT deleted FROM fence)
	  AND (SELECT coalesce(max(seq), 0) FROM events WHERE session_id = %s) = %s
	RETURNING 1
),
n AS (SELECT count(*) AS c FROM ins)`, deletedExpr, pSID, pExpected, eventSchemaVersion, pRows, pSID, pExpected)

	signals := fmt.Sprintf(`SELECT %s::text, %s::text FROM n WHERE n.c > 0`, pEvCh, pEvPayload)

	if q != nil {
		ch, pl := q.NotifyArgs(sessionID)
		pWorkCh, pWorkPayload := b.add(ch), b.add(pl)
		pBL := b.add(wake.Class.BusinessLine)
		pPrio := b.add(int16(wake.Class.Priority))
		pNow := b.add(q.Now())
		pUserTag := b.add(wake.UserTag.Bytes())
		upRows := fmt.Sprintf("SELECT %s::text, %s::text, %s::smallint, %s::timestamptz, %s::bigint + n.c, %s::bytea FROM n WHERE n.c > 0",
			pSID, pBL, pPrio, pNow, pExpected, pUserTag)
		var upsert string
		if q.UsesSessionsTable() {
			ctes += fmt.Sprintf(`,
cleared_due AS (
	DELETE FROM work_dues WHERE session_id = %s AND (SELECT c FROM n) > 0 RETURNING ord, due_at
)`, pSID)
			upsert = q.UpsertWithDuesSQL(upRows, "cleared_due")
		} else {
			upsert = q.UpsertSQL(upRows)
		}
		ctes += fmt.Sprintf(`,
up AS (%s)`, upsert)
		signals += fmt.Sprintf(` UNION ALL SELECT %s::text, %s::text FROM up WHERE up.claimable`, pWorkCh, pWorkPayload)
	}

	if len(envelopes) > 0 {
		pEnvIDs := b.add(ob.EnvelopeIDs)
		pBLs := b.add(ob.BusinessLines)
		pSIDs := b.add(ob.SessionIDs)
		pSeqs := b.add(ob.Seqs)
		pKinds := b.add(ob.Kinds)
		pEUs := b.add(ob.EndUsers)
		pExecIDs := b.add(ob.ExecIDs)
		pTargetIDs := b.add(ob.TargetIDs)
		pVers := b.add(ob.TargetVersions)
		pReasons := b.add(ob.Reasons)
		pReqs := b.add(ob.Requests)
		pProps := b.add(ob.ProposalIDs)
		pEffs := b.add(ob.EffectIDs)
		pObChs := b.add(ob.NotifyChannels)
		pObPls := b.add(ob.NotifyPayloads)
		ctes += fmt.Sprintf(`,
ob_ins AS (
	INSERT INTO outbox (envelope_id, business_line, session_id, seq, kind, end_user, exec_id, target_id, target_version, reason, deletion_request_id, proposal_id, effect_id)
	SELECT t.* FROM unnest(%s::text[],%s::text[],%s::text[],%s::bigint[],%s::text[],%s::text[],%s::text[],%s::text[],%s::text[],%s::text[],%s::text[],%s::text[],%s::text[]) AS t
	WHERE (SELECT c FROM n) > 0
	RETURNING 1
)`, pEnvIDs, pBLs, pSIDs, pSeqs, pKinds, pEUs, pExecIDs, pTargetIDs, pVers, pReasons, pReqs, pProps, pEffs)
		signals += fmt.Sprintf(` UNION ALL SELECT t.ch,t.p FROM unnest(%s::text[], %s::text[]) AS t(ch,p)
            WHERE (SELECT c FROM n)>0`, pObChs, pObPls)
	}

	switch ip.mode {
	case inputWatermarkOnly:
		pThrough := b.add(ip.next.IndexedThroughSeq)
		pUpdated := b.add(ip.next.UpdatedAt)
		if expectedSeq == 0 {
			ctes += fmt.Sprintf(`,
in_adv AS (
	INSERT INTO input_acceptance_state (session_id, indexed_through_seq, updated_at)
	SELECT %s, %s, %s WHERE (SELECT c FROM n) > 0
	ON CONFLICT (session_id) DO UPDATE
	SET indexed_through_seq = EXCLUDED.indexed_through_seq, updated_at = EXCLUDED.updated_at
	WHERE input_acceptance_state.indexed_through_seq = 0
)`, pSID, pThrough, pUpdated)
		} else {
			ctes += fmt.Sprintf(`,
in_adv AS (
	UPDATE input_acceptance_state SET indexed_through_seq = %s, updated_at = %s
	WHERE session_id = %s AND indexed_through_seq = %s AND (SELECT c FROM n) > 0
)`, pThrough, pUpdated, pSID, pExpected)
		}
	case inputSingleNewRoot:
		a := ip.row
		pThrough := b.add(ip.next.IndexedThroughSeq)
		pCurExec := b.add(ip.next.CurrentExecID)
		pCurSeq := b.add(ip.next.CurrentExecSeq)
		pUpdated := b.add(ip.next.UpdatedAt)
		pInID := b.add(a.InputID)
		pAccSeq := b.add(a.AcceptedSeq)
		pEvID := b.add(a.EventID)
		pExecID := b.add(a.ExecID)
		pKind := b.add(a.Kind)
		pRoot := b.add(a.CausalRootSeq)
		pCreated := b.add(a.CreatedAt)
		ctes += fmt.Sprintf(`,
in_adv AS (
	UPDATE input_acceptance_state SET indexed_through_seq = %s, current_exec_id = %s, current_exec_seq = %s, updated_at = %s
	WHERE session_id = %s AND indexed_through_seq = %s AND (SELECT c FROM n) > 0
	RETURNING session_id
),
in_ins AS (
	INSERT INTO input_acceptances (session_id, input_id, accepted_seq, event_id, exec_id, kind, causal_root_seq, created_at)
	SELECT session_id, %s, %s, %s, %s, %s, %s, %s FROM in_adv
)`, pThrough, pCurExec, pCurSeq, pUpdated, pSID, pExpected, pInID, pAccSeq, pEvID, pExecID, pKind, pRoot, pCreated)
	}

	switch xp.mode {
	case interWatermarkOnly, interBindRun:
		pEnd := b.add(endSeq)
		if expectedSeq == 0 {
			ctes += fmt.Sprintf(`,
ix_adv AS (
	INSERT INTO interaction_index_state (session_id, indexed_through_seq)
	SELECT %s, %s WHERE (SELECT c FROM n) > 0
	ON CONFLICT (session_id) DO UPDATE
	SET indexed_through_seq = EXCLUDED.indexed_through_seq
	WHERE interaction_index_state.indexed_through_seq = 0
	RETURNING session_id
)`, pSID, pEnd)
		} else {
			ctes += fmt.Sprintf(`,
ix_adv AS (
	UPDATE interaction_index_state SET indexed_through_seq = %s
	WHERE session_id = %s AND indexed_through_seq = %s AND (SELECT c FROM n) > 0
	RETURNING session_id
)`, pEnd, pSID, pExpected)
		}
		if xp.mode == interBindRun {
			pExec := b.add([]byte(xp.execID))
			pSrc := b.add([]byte(xp.sourceRun))
			ctes += fmt.Sprintf(`,
ix_bind AS (
	INSERT INTO interaction_executions (session_id, source_exec_id, exec_id)
	SELECT session_id, %s::bytea, %s::bytea FROM ix_adv
	WHERE NOT EXISTS (
		SELECT 1 FROM interaction_executions
		WHERE session_id = ix_adv.session_id AND exec_id_hash = sha256(%s::bytea) AND exec_id = %s::bytea
	)
)`, pSrc, pExec, pExec, pExec)
		}
	}

	claimableExpr := "false"
	if q != nil {
		claimableExpr = "coalesce((SELECT claimable FROM up), false)"
	}
	sql := "WITH " + ctes + ", notifications AS (INSERT INTO event_notifications (channel,payload) " + signals +
		") SELECT (SELECT deleted FROM fence), n.c, " + claimableExpr + " FROM n"
	return sql, b.args, locked, queueLock, nil
}

func (l *Log) writeBatch(ctx context.Context, tx pgx.Tx, batch appendBatch, rows [][]byte, ip inputPlan, xp interPlan) (bool, error) {
	sql, args, locked, queueLock, err := l.buildCommitSQL(ctx, batch, rows, ip, xp)
	if err != nil {
		return false, err
	}
	var deleted, claimable bool
	var inserted int64
	queryRow, sendBatch := l.pool.QueryRow, l.pool.SendBatch
	if tx != nil {
		queryRow, sendBatch = tx.QueryRow, tx.SendBatch
	}
	if queueLock {
		var stmts pgx.Batch
		pg.QueueSessionLock(&stmts, batch.scope.SessionID)
		stmts.Queue(sql, args...).QueryRow(func(row pgx.Row) error {
			return row.Scan(&deleted, &inserted, &claimable)
		})
		err = sendBatch(ctx, &stmts).Close()
	} else {
		err = queryRow(ctx, sql, args...).Scan(&deleted, &inserted, &claimable)
	}
	if err == nil && deleted {
		return false, eventlog.ErrGone
	}
	if err == nil && inserted == 0 {
		return false, eventlog.ErrConflict
	}
	if err == nil && locked {
		l.markLive(ctx, batch.scope.SessionID)
	}
	return claimable, err
}

// EnqueueCommitBatch 在已持锁的 pgx.Tx 上下文中将单条事件/Outbox/Wake 提交 CTE 压入共享 pgx.Batch，
// 供 pgwiring 将提案/效果写入与事件追加合并为 1 次网络往返。
// 当需要回退逐条写索引或校验队列容量限额时返回 queued=false，调用方回退调用 CommitBatch。
func (l *Log) EnqueueCommitBatch(
	txCtx context.Context,
	pgBatch *pgx.Batch,
	scope storage.Scope,
	expected uint64,
	queue *pgqueue.Queue,
	wake *storage.Wake,
	envelopes []storage.OutboxEnvelope,
	events ...*v1.Event,
) (queued bool, finish func() (uint64, error), err error) {
	var q *pgqueue.Queue
	var w workqueue.Wake
	if wake != nil {
		if queue == nil {
			return false, nil, fmt.Errorf("pglog: wake requested without workqueue")
		}
		if wake.Enabled() {
			return false, nil, nil
		}
		q, w = queue, *wake
	}
	if err := eventlog.ValidateAppend(scope, expected, len(events), envelopes); err != nil {
		return false, nil, err
	}
	if expected > math.MaxInt64-uint64(len(events)) {
		return false, nil, fmt.Errorf("pglog: sequence overflows int64")
	}
	ip, xp, inline := l.planCTE(scope.SessionID, expected, events)
	if !inline {
		return false, nil, nil
	}
	rows, err := marshal(scope.SessionID, expected, events)
	if err != nil {
		return false, nil, err
	}
	a := appendBatch{scope: scope, expected: expected, queue: q, wake: w, envelopes: envelopes, events: events}
	sql, args, locked, queueLock, err := l.buildCommitSQL(txCtx, a, rows, ip, xp)
	if err != nil {
		return false, nil, err
	}
	if queueLock {
		pg.QueueSessionLock(pgBatch, scope.SessionID)
	}
	var deleted, claimable bool
	var inserted int64
	var scanErr error
	pgBatch.Queue(sql, args...).QueryRow(func(row pgx.Row) error {
		scanErr = row.Scan(&deleted, &inserted, &claimable)
		return scanErr
	})
	return true, func() (uint64, error) {
		err := scanErr
		if err == nil && deleted {
			err = eventlog.ErrGone
		} else if err == nil && inserted == 0 {
			err = eventlog.ErrConflict
		}
		if err == nil && locked {
			l.markLive(txCtx, scope.SessionID)
		}
		next, err := l.appended(scope.SessionID, expected, events, err)
		if err == nil {
			var wakeTable string
			if claimable && q != nil {
				wakeTable = q.Table()
			}
			l.noteCommitted(txCtx, true, scope.SessionID, next, wakeTable)
		}
		return next, err
	}, nil
}
