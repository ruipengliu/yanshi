package pglog

import (
	"context"
	"errors"
	"math"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// InteractionIndex 将交互索引与事件、信封和唤醒写在同一个 PostgreSQL 事务内。
type InteractionIndex struct{ Pool *pgxpool.Pool }

// NewInteractionIndex 返回基于指定连接池的交互索引。
func NewInteractionIndex(pool *pgxpool.Pool) InteractionIndex { return InteractionIndex{Pool: pool} }

// UsesPool 报告索引是否与给定连接池共库，供 pglog 单条 CTE 原子写入判断。
func (s InteractionIndex) UsesPool(pool *pgxpool.Pool) bool { return s.Pool == pool }

var _ storage.InteractionIndexStore = InteractionIndex{}

const interSessionMatch = `session_id = $1`
const interWatermarkSQL = `SELECT indexed_through_seq FROM interaction_index_state WHERE ` + interSessionMatch

func (s InteractionIndex) Watermark(ctx context.Context, sid string) (uint64, error) {
	query, err := s.queryRow(ctx)
	if err != nil {
		return 0, err
	}
	var seq uint64
	err = query(ctx, interWatermarkSQL, sid).Scan(&seq)
	if errors.Is(err, pgx.ErrNoRows) {
		err = nil
	}
	return seq, err
}

func (s InteractionIndex) Lookup(ctx context.Context, sid, id string, through uint64) (storage.InteractionRecord, error) {
	query, err := s.queryRow(ctx)
	if err != nil {
		return storage.InteractionRecord{}, err
	}
	var r storage.InteractionRecord
	var deadline *time.Time
	var ns int64
	var version string
	var interactionID, execID, kind, sourceRunID, responseID, digest []byte
	var scope [][]byte
	err = query(ctx, `SELECT i.interaction_id, i.exec_id, i.kind,
		i.source_exec_id, coalesce(i.version,0)::text, i.responder_scope, i.deadline, coalesce(i.deadline_ns_remainder,0),
		coalesce(i.opened_seq,0), coalesce(i.responded_seq,0), coalesce(i.invalidated_seq,0),
		i.response_id, i.response_digest
		FROM interaction_index_state w
		LEFT JOIN interactions i ON i.session_id = w.session_id
			AND i.interaction_id_hash = sha256($2) AND i.interaction_id = $2
		WHERE w.session_id = $1 AND w.indexed_through_seq >= $3`,
		sid, []byte(id), min(through, math.MaxInt64)).
		Scan(&interactionID, &execID, &kind, &sourceRunID, &version, &scope, &deadline, &ns,
			&r.OpenedSeq, &r.RespondedSeq, &r.InvalidatedSeq, &responseID, &digest)
	if errors.Is(err, pgx.ErrNoRows) {
		if through == 0 {
			return storage.InteractionRecord{}, nil
		}
		return storage.InteractionRecord{}, eventlog.ErrInteractionIndexNotReady
	}
	if err != nil {
		return storage.InteractionRecord{}, err
	}
	r.Version, err = strconv.ParseUint(version, 10, 64)
	r.ID, r.ExecID, r.Kind, r.SourceExecID = string(interactionID), string(execID), string(kind), string(sourceRunID)
	r.ResponseID, r.ResponseDigest = string(responseID), string(digest)
	for _, value := range scope {
		r.ResponderScope = append(r.ResponderScope, string(value))
	}
	if deadline != nil {
		r.Deadline = deadline.UTC().Add(time.Duration(ns))
	}
	return r.At(through), err
}

func (s InteractionIndex) IndexAppend(ctx context.Context, sid string, after uint64, events []*v1.Event) error {
	return s.write(ctx, sid, after, events, true)
}

func (s InteractionIndex) BackfillPage(ctx context.Context, sid string, after uint64, events []*v1.Event) error {
	if _, err := storage.ApplyInteractionPage(storage.InteractionApplier{}, after, sid, after, events); err != nil {
		if errors.Is(err, storage.ErrGap) {
			return eventlog.ErrInteractionIndexGap
		}
		return err
	}
	return s.write(ctx, sid, after, events, false)
}

func (s InteractionIndex) write(ctx context.Context, sid string, after uint64, events []*v1.Event, appendOnly bool) error {
	if len(events) == 0 {
		return nil
	}
	return pg.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		end := after + uint64(len(events))
		start := after
		if appendOnly {
			updated, err := advanceInterWatermark(ctx, tx, sid, after, end)
			if err != nil {
				return err
			}
			if !updated {
				if storage.InteractionRequiresWatermark(events) {
					return eventlog.ErrInteractionIndexNotReady
				}
				return nil
			}
		} else {
			if after == 0 {
				if _, err := tx.Exec(ctx, `INSERT INTO interaction_index_state (session_id, indexed_through_seq)
				VALUES ($1,0) ON CONFLICT DO NOTHING`, sid); err != nil {
					return err
				}
			}
			err := tx.QueryRow(ctx, interWatermarkSQL+` FOR UPDATE`, sid).Scan(&start)
			if errors.Is(err, pgx.ErrNoRows) || err == nil && start < after {
				return eventlog.ErrInteractionIndexGap
			}
			if err != nil || start >= end {
				return err
			}
		}
		changes := &interBatchChanges{sid: sid}
		applier := storage.InteractionApplier{
			BindRun:    changes.BindRun,
			Open:       changes.Open,
			Settle:     changes.Settle,
			Invalidate: changes.Invalidate,
		}
		if _, err := storage.ApplyInteractionPage(applier, start, sid, after, events); err != nil {
			if errors.Is(err, storage.ErrGap) {
				return eventlog.ErrInteractionIndexGap
			}
			return err
		}
		if !appendOnly {
			changes.batch.Queue(`UPDATE interaction_index_state SET indexed_through_seq = $2 WHERE `+interSessionMatch, sid, end)
		}
		if changes.batch.Len() == 0 {
			return nil
		}
		return tx.SendBatch(ctx, &changes.batch).Close()
	})
}

func advanceInterWatermark(ctx context.Context, tx pgx.Tx, sid string, after, end uint64) (bool, error) {
	if after == 0 {
		tag, err := tx.Exec(ctx, `INSERT INTO interaction_index_state (session_id, indexed_through_seq)
			VALUES ($1, $2) ON CONFLICT (session_id) DO UPDATE
			SET indexed_through_seq = EXCLUDED.indexed_through_seq
			WHERE interaction_index_state.indexed_through_seq = 0`, sid, end)
		return tag.RowsAffected() != 0, err
	}
	tag, err := tx.Exec(ctx, `UPDATE interaction_index_state SET indexed_through_seq = $3
		WHERE `+interSessionMatch+` AND indexed_through_seq = $2`, sid, after, end)
	return tag.RowsAffected() != 0, err
}

type interBatchChanges struct {
	sid   string
	batch pgx.Batch
}

const interExecutionMatch = interSessionMatch + ` AND exec_id_hash = sha256($3) AND exec_id = $3`
const interKeyMatch = interSessionMatch + ` AND interaction_id_hash = sha256($2) AND interaction_id = $2`

func (b *interBatchChanges) BindRun(execID, runID string) {
	b.batch.Queue(`INSERT INTO interaction_executions (session_id, source_exec_id, exec_id)
		SELECT $1, $2::bytea, $3 WHERE NOT EXISTS (SELECT 1 FROM interaction_executions WHERE `+interExecutionMatch+`)`,
		b.sid, []byte(runID), []byte(execID))
}

func (b *interBatchChanges) Open(r storage.InteractionRecord) {
	var deadline *time.Time
	if !r.Deadline.IsZero() {
		deadline = &r.Deadline
	}
	scope := make([][]byte, len(r.ResponderScope))
	for i, value := range r.ResponderScope {
		scope[i] = []byte(value)
	}
	b.batch.Queue(`INSERT INTO interactions
		(session_id, interaction_id, exec_id, kind, version, responder_scope, deadline, deadline_ns_remainder, source_exec_id, opened_seq)
		SELECT $1, $2, $3, $4::bytea, $5::text::numeric, $6::bytea[], $7::timestamptz, $8::smallint,
			coalesce((SELECT source_exec_id FROM interaction_executions WHERE `+interExecutionMatch+`),$9::bytea), $10::bigint
		WHERE NOT EXISTS (SELECT 1 FROM interactions WHERE `+interKeyMatch+`)`,
		b.sid, []byte(r.ID), []byte(r.ExecID), []byte(r.Kind), strconv.FormatUint(r.Version, 10), scope,
		deadline, r.Deadline.Nanosecond()%1000, []byte(r.SourceExecID), r.OpenedSeq)
}

func (b *interBatchChanges) Settle(id, responseID, digest string, seq uint64, consume bool) {
	const unconsumed = ` WHERE ` + interKeyMatch + ` AND NOT consumed`
	if consume {
		b.batch.Queue(`UPDATE interactions SET consumed = true, responded_seq = $3, response_id = $4, response_digest = $5`+
			unconsumed, b.sid, []byte(id), seq, []byte(responseID), []byte(digest))
	} else {
		b.batch.Queue(`UPDATE interactions SET invalidated_seq = $3`+unconsumed+` AND invalidated_seq = 0`, b.sid, []byte(id), seq)
	}
}

func (b *interBatchChanges) Invalidate(runID, kind string, seq uint64) {
	const base = `UPDATE interactions SET invalidated_seq = $2 WHERE ` + interSessionMatch + ` AND NOT consumed AND invalidated_seq = 0`
	const runMatch = ` AND source_exec_id_hash = sha256($3) AND source_exec_id = $3`
	switch {
	case runID == "":
		b.batch.Queue(base, b.sid, seq)
	case kind == "":
		b.batch.Queue(base+runMatch, b.sid, seq, []byte(runID))
	default:
		b.batch.Queue(base+runMatch+` AND kind = $4 AND exec_id = ''::bytea`, b.sid, seq, []byte(runID), []byte(kind))
	}
}

func (s InteractionIndex) DeleteSession(ctx context.Context, sid string) error {
	key := sid
	return pg.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		b := &pgx.Batch{}
		b.Queue(`DELETE FROM interaction_index_state WHERE `+interSessionMatch, key)
		b.Queue(`DELETE FROM interaction_executions WHERE `+interSessionMatch, key)
		b.Queue(`DELETE FROM interactions WHERE `+interSessionMatch, key)
		return tx.SendBatch(ctx, b).Close()
	})
}

func (s InteractionIndex) HasSession(ctx context.Context, sid string) (bool, error) {
	query, err := s.queryRow(ctx)
	if err != nil {
		return false, err
	}
	var has bool
	err = query(ctx, `SELECT EXISTS (SELECT 1 FROM interaction_index_state WHERE `+interSessionMatch+`)
		OR EXISTS (SELECT 1 FROM interaction_executions WHERE `+interSessionMatch+`)
		OR EXISTS (SELECT 1 FROM interactions WHERE `+interSessionMatch+`)`, sid).Scan(&has)
	return has, err
}

func (s InteractionIndex) queryRow(ctx context.Context) (func(context.Context, string, ...any) pgx.Row, error) {
	tx, joined, err := pg.Tx(ctx, s.Pool)
	if err != nil {
		return nil, err
	}
	if joined {
		return tx.QueryRow, nil
	}
	return s.Pool.QueryRow, nil
}
