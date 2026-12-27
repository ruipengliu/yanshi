package pglog

import (
	"context"
	"fmt"
	"math"

	"github.com/jackc/pgx/v5"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/inputindex"
	"github.com/ruipengliu/yanshi/internal/kernel/inputindex/pginputindex"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction/pginteraction"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/pgoutbox"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/pgqueue"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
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
	next inputindex.IndexState
	row  inputindex.Acceptance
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

func (c *captureChanges) Open(interaction.Row) { c.otherCount++ }

func (c *captureChanges) Settle(string, string, string, uint64, bool) { c.otherCount++ }

func (c *captureChanges) Invalidate(string, string, uint64) { c.otherCount++ }

func (l *Log) planCTE(sessionID string, expectedSeq uint64, events []*v2.Event) (inputPlan, interPlan, bool) {
	var ip inputPlan
	if l.inputs != nil {
		pgIn, ok := l.inputs.(pginputindex.Store)
		if !ok || !pgIn.UsesPool(l.pool) {
			return ip, interPlan{}, false
		}
		next, rows, err := inputindex.ApplyPage(inputindex.IndexState{IndexedThroughSeq: expectedSeq}, sessionID, expectedSeq, events)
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
		pgInter, ok := l.interactions.(pginteraction.Store)
		if !ok || !pgInter.UsesPool(l.pool) || interaction.RequiresWatermark(events) {
			return ip, xp, false
		}
		var cap captureChanges
		for i, e := range events {
			interaction.Apply(&cap, expectedSeq+uint64(i)+1, e)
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

func (l *Log) tryAppendCTE(
	ctx context.Context,
	tx pgx.Tx,
	joined bool,
	sessionID string,
	expectedSeq uint64,
	rows [][]byte,
	events []*v2.Event,
	envelopes []outbox.Envelope,
	q *pgqueue.Queue,
	wake workqueue.Wake,
) (handled bool, newSeq uint64, err error) {
	ip, xp, ok := l.planCTE(sessionID, expectedSeq, events)
	if !ok {
		return false, 0, nil
	}
	var ob pgoutbox.BatchArgs
	if len(envelopes) > 0 {
		ob, err = pgoutbox.PrepareBatchArgs(envelopes, l.notifier)
		if err != nil {
			return true, 0, err
		}
	}

	state := pg.SessionState(ctx, l.pool)
	checkDeleted := joined && state != nil && state.LockedSessions[sessionID]
	observeDeleted := !checkDeleted && tx == nil && pg.HasStandaloneTombstoneTracker(ctx)
	var markGen uint64
	if checkDeleted || observeDeleted {
		markGen = pglifecycle.SnapshotMarkGen()
	}

	endSeq := expectedSeq + uint64(len(events))
	if expectedSeq > math.MaxInt64 || endSeq < expectedSeq || endSeq > math.MaxInt64 {
		return true, 0, fmt.Errorf("pglog: sequence overflows int64")
	}
	var b argBuilder
	pSID := b.add(sessionID)
	pExpected := b.add(int64(expectedSeq))
	pRows := b.add(rows)
	pSlot := b.add(pg.SessionSlotArg(sessionID))
	pEvCh := b.add(l.notifier.Channel(pg.TopicEvents, sessionID))
	pEvPayload := b.add(pg.SafeNotifyPayload(fmt.Sprintf("%s:%d", sessionID, endSeq)))

	fenceSQL := fmt.Sprintf("(%s::int >= 0 AND EXISTS (SELECT 1 FROM slot_fences WHERE slot = %s AND state = 'fenced')) AS fenced", pSlot, pSlot)
	deletedExpr := "false AS deleted"
	deletedGuard := ""
	if checkDeleted || observeDeleted {
		deletedExpr = fmt.Sprintf("EXISTS (SELECT 1 FROM session_tombstones WHERE session_id = %s) AS deleted", pSID)
	}
	if checkDeleted {
		deletedGuard = " AND NOT (SELECT deleted FROM fence)"
	}

	ctes := fmt.Sprintf(`fence AS (SELECT %s, %s),
ins AS (
	INSERT INTO events (session_id, seq, data, schema_version)
	SELECT %s, %s + t.ord, t.d, 2 FROM unnest(%s::bytea[]) WITH ORDINALITY AS t(d, ord)
	WHERE NOT (SELECT fenced FROM fence)%s
	  AND (SELECT coalesce(max(seq), 0) FROM events WHERE session_id = %s) = %s
	RETURNING 1
),
n AS (SELECT count(*) AS c FROM ins)`, fenceSQL, deletedExpr, pSID, pExpected, pRows, deletedGuard, pSID, pExpected)

	finalSelect := fmt.Sprintf(`SELECT (SELECT fenced FROM fence), (SELECT deleted FROM fence), n.c,
	CASE WHEN n.c > 0 THEN pg_notify(%s, %s) END`, pEvCh, pEvPayload)

	if q != nil {
		pWorkCh, pWorkPayload := b.add(""), b.add("")
		ch, pl := q.NotifyArgs(sessionID)
		b.args[len(b.args)-2], b.args[len(b.args)-1] = ch, pl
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
		finalSelect += fmt.Sprintf(`,
	(SELECT pg_notify(%s, %s) FROM up WHERE up.claimable)`, pWorkCh, pWorkPayload)
	}

	if len(envelopes) > 0 {
		pEnvIDs := b.add(ob.EnvelopeIDs)
		pBLs := b.add(ob.BusinessLines)
		pSIDs := b.add(ob.SessionIDs)
		pSeqs := b.add(ob.Seqs)
		pKinds := b.add(ob.Kinds)
		pEUs := b.add(ob.EndUsers)
		pExecIDs := b.add(ob.ExecIDs)
		pCallIDs := b.add(ob.CallIDs)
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
	INSERT INTO outbox (envelope_id, business_line, session_id, seq, kind, end_user, exec_id, call_id, target_id, target_version, reason, deletion_request_id, proposal_id, effect_id)
	SELECT t.* FROM unnest(%s::text[],%s::text[],%s::text[],%s::bigint[],%s::text[],%s::text[],%s::text[],%s::text[],%s::text[],%s::text[],%s::text[],%s::text[],%s::text[],%s::text[]) AS t
	WHERE (SELECT c FROM n) > 0
	RETURNING 1
)`, pEnvIDs, pBLs, pSIDs, pSeqs, pKinds, pEUs, pExecIDs, pCallIDs, pTargetIDs, pVers, pReasons, pReqs, pProps, pEffs)
		finalSelect += fmt.Sprintf(`,
	(SELECT count(*) FROM (SELECT pg_notify(t.ch, t.p) FROM unnest(%s::text[], %s::text[]) AS t(ch, p) WHERE (SELECT c FROM n) > 0) _ob)`, pObChs, pObPls)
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
		pAns := b.add(a.AnsweredCallID)
		pRoot := b.add(a.CausalRootSeq)
		pCreated := b.add(a.CreatedAt)
		ctes += fmt.Sprintf(`,
in_adv AS (
	UPDATE input_acceptance_state SET indexed_through_seq = %s, current_exec_id = %s, current_exec_seq = %s, updated_at = %s
	WHERE session_id = %s AND indexed_through_seq = %s AND (SELECT c FROM n) > 0
	RETURNING session_id
),
in_ins AS (
	INSERT INTO input_acceptances (session_id, input_id, accepted_seq, event_id, exec_id, kind, answered_call_id, causal_root_seq, created_at)
	SELECT session_id, %s, %s, %s, %s, %s, %s, %s, %s FROM in_adv
)`, pThrough, pCurExec, pCurSeq, pUpdated, pSID, pExpected, pInID, pAccSeq, pEvID, pExecID, pKind, pAns, pRoot, pCreated)
	}

	switch xp.mode {
	case interWatermarkOnly, interBindRun:
		pEnd := b.add(int64(endSeq))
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

	sql := "WITH " + ctes + "\n" + finalSelect + "\nFROM n"
	// pg_notify 返回 void（OID 2278）；必须传无类型 nil 让 pgx 丢弃该列。
	var fenced, deleted bool
	var inserted int64
	scanTargets := []any{&fenced, &deleted, &inserted, nil}
	if q != nil {
		scanTargets = append(scanTargets, nil)
	}
	if len(envelopes) > 0 {
		scanTargets = append(scanTargets, nil)
	}

	var queryRow func(context.Context, string, ...any) pgx.Row
	if tx != nil {
		queryRow = tx.QueryRow
	} else {
		queryRow = l.pool.QueryRow
	}
	err = queryRow(ctx, sql, b.args...).Scan(scanTargets...)
	if err == nil && fenced {
		return true, 0, shard.ErrSlotFenced
	}
	if err == nil && checkDeleted && deleted {
		return true, 0, effect.ErrDeleted
	}
	if err == nil && inserted == 0 {
		return true, 0, eventlog.ErrConflict
	}
	if err == nil && checkDeleted && inserted > 0 && !deleted && markGen != 0 {
		state.TombstoneCleanAtMarkGen = markGen
		if state.LiveSessions == nil {
			state.LiveSessions = make(map[string]bool)
		}
		state.LiveSessions[sessionID] = true
	}
	if err == nil && observeDeleted && inserted > 0 && !deleted && markGen != 0 {
		pg.MarkStandaloneTombstoneClean(ctx, markGen)
	}
	if err == nil && tx == nil {
		l.notifier.NoteCommitted(pg.TopicEvents, sessionID, endSeq)
	}
	next, err := l.appended(sessionID, expectedSeq, events, err)
	return true, next, err
}
