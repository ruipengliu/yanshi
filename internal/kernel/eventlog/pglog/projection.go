package pglog

import (
	"context"
	"fmt"
	"math"

	"github.com/jackc/pgx/v5/pgtype"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/summary/pgsummary"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

var _ eventlog.ProjectionLoader = (*Log)(nil)

// LoadProjection 在单次 SQL 往返中同时读取墓碑状态、槽位围栏、摘要存在性、可选快照以及锚点及其之后的事件。
// 若快照字节损坏或无法与锚点事件对齐，退回全量读取。
func (l *Log) LoadProjection(ctx context.Context, sessionID string, includeSnapshot, skipIfDeleted bool) (*v2.SessionSnapshot, []*v2.Event, bool, error) {
	tx, joined, err := pg.Tx(ctx, l.pool)
	if err != nil {
		return nil, nil, false, err
	}
	l.notifier.WarmChannel(pg.TopicEvents, sessionID)
	sumGen := pgsummary.SnapshotWriteGen()
	delGen := pglifecycle.SnapshotMarkGen()
	query := l.pool.Query
	if joined {
		query = tx.Query
	}
	rows, err := query(ctx, `WITH meta AS (
		SELECT
			EXISTS (SELECT 1 FROM session_tombstones WHERE session_id = $1) AS deleted,
			($4::int >= 0 AND EXISTS (SELECT 1 FROM slot_fences WHERE slot = $4 AND state = 'fenced')) AS fenced,
			EXISTS (SELECT 1 FROM summary_checkpoints WHERE session_id = $1) AS has_summaries,
			snap.seq AS snap_seq,
			snap.data AS snap_data
		FROM (SELECT 1) _
		LEFT JOIN LATERAL (
			SELECT seq, data FROM session_snapshots WHERE session_id = $1 AND $2::boolean
		) snap ON true
	)
	SELECT
		m.deleted,
		m.fenced,
		m.has_summaries,
		CASE WHEN row_number() OVER (ORDER BY e.seq NULLS FIRST) = 1 THEN m.snap_data END,
		e.data,
		e.schema_version
	FROM meta m
	LEFT JOIN LATERAL (
		SELECT seq, data, schema_version FROM events
		WHERE session_id = $1 AND seq >= greatest(coalesce(m.snap_seq, 1), 1)
			AND NOT ($3::boolean AND m.deleted)
			AND NOT m.fenced
		ORDER BY seq
	) e ON NOT ($3::boolean AND m.deleted) AND NOT m.fenced
	ORDER BY e.seq NULLS FIRST`, sessionID, includeSnapshot, skipIfDeleted, pg.SessionSlotArg(sessionID))
	if err != nil {
		return nil, nil, false, err
	}
	defer rows.Close()

	var deleted, fenced, hasSummaries bool
	var snapBytes []byte
	var haveSnap bool
	var events []*v2.Event
	var evBytes pgtype.DriverBytes
	var schemaVer *int16
	for rows.Next() {
		var rowSnap pgtype.DriverBytes
		if err := rows.Scan(&deleted, &fenced, &hasSummaries, &rowSnap, &evBytes, &schemaVer); err != nil {
			return nil, nil, false, err
		}
		if !haveSnap && rowSnap != nil {
			haveSnap = true
			snapBytes = append([]byte(nil), rowSnap...)
		}
		if schemaVer == nil {
			continue
		}
		if *schemaVer != eventSchemaVersion {
			return nil, nil, false, fmt.Errorf("%w: got %d, want %d (in-place v1->v2 upgrade is not supported)", ErrUnsupportedEventSchema, *schemaVer, eventSchemaVersion)
		}
		e := &v2.Event{}
		if err := proto.Unmarshal(evBytes, e); err != nil {
			return nil, nil, false, fmt.Errorf("decode event: %w", err)
		}
		events = append(events, e)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, false, err
	}
	if fenced && joined {
		if state := pg.SessionState(ctx, l.pool); state != nil && state.LockedSessions[sessionID] {
			return nil, nil, false, shard.ErrSlotFenced
		}
	}
	if deleted && skipIfDeleted {
		return nil, nil, true, nil
	}
	if !deleted && !fenced {
		if !hasSummaries && sumGen != 0 && delGen != 0 {
			pg.MarkProjectionSummaryClean(ctx, sumGen, delGen)
		}
		if joined {
			if state := pg.SessionState(ctx, l.pool); state != nil && state.LockedSessions[sessionID] {
				if state.LiveSessions == nil {
					state.LiveSessions = make(map[string]bool)
				}
				state.LiveSessions[sessionID] = true
			}
		}
	}
	if !includeSnapshot || !haveSnap {
		return nil, events, deleted, nil
	}
	snap := &v2.SessionSnapshot{}
	if err := proto.Unmarshal(snapBytes, snap); err != nil ||
		snap.GetSessionId() != sessionID || snap.GetSeq() == 0 || snap.GetCreated() == nil ||
		len(events) == 0 || events[0].GetSeq() != snap.GetSeq() || events[0].GetSessionId() != sessionID {
		all, err := l.Read(ctx, sessionID, 0, 0)
		return nil, all, deleted, err
	}
	return snap, events[1:], deleted, nil
}

// SyncProjection 在单次 SQL 往返中核验墓碑、槽位围栏和已知锚点 seq，并返回增量事件。
// 当在已持有统一会话锁的 SessionTx 中验证通过时，将 sid 记入 LiveSessions 避免后续 pgeffect 重复查库。
func (l *Log) SyncProjection(ctx context.Context, sessionID string, afterSeq uint64) ([]*v2.Event, bool, bool, error) {
	if afterSeq > math.MaxInt64 {
		return nil, false, false, fmt.Errorf("pglog: cursor sequence overflows int64")
	}
	tx, joined, err := pg.Tx(ctx, l.pool)
	if err != nil {
		return nil, false, false, err
	}
	l.notifier.WarmChannel(pg.TopicEvents, sessionID)
	query := l.pool.Query
	if joined {
		query = tx.Query
	}
	rows, err := query(ctx, `WITH meta AS (
		SELECT
			EXISTS (SELECT 1 FROM session_tombstones WHERE session_id = $1) AS deleted,
			($3::int >= 0 AND EXISTS (SELECT 1 FROM slot_fences WHERE slot = $3 AND state = 'fenced')) AS fenced,
			EXISTS (SELECT 1 FROM events WHERE session_id = $1 AND seq = $2) AS anchor_ok
	)
	SELECT m.deleted, m.fenced, m.anchor_ok, e.data, e.schema_version
	FROM meta m
	LEFT JOIN LATERAL (
		SELECT seq, data, schema_version FROM events
		WHERE session_id = $1 AND seq > $2 AND m.anchor_ok AND NOT m.deleted AND NOT m.fenced
		ORDER BY seq
	) e ON true
	ORDER BY e.seq NULLS FIRST`, sessionID, int64(afterSeq), pg.SessionSlotArg(sessionID))
	if err != nil {
		return nil, false, false, err
	}
	defer rows.Close()

	var deleted, fenced, anchorOK bool
	var events []*v2.Event
	var evBytes pgtype.DriverBytes
	var schemaVer *int16
	for rows.Next() {
		if err := rows.Scan(&deleted, &fenced, &anchorOK, &evBytes, &schemaVer); err != nil {
			return nil, false, false, err
		}
		if schemaVer == nil {
			continue
		}
		if *schemaVer != eventSchemaVersion {
			return nil, false, false, fmt.Errorf("%w: got %d, want %d (in-place v1->v2 upgrade is not supported)", ErrUnsupportedEventSchema, *schemaVer, eventSchemaVersion)
		}
		e := &v2.Event{}
		if err := proto.Unmarshal(evBytes, e); err != nil {
			return nil, false, false, fmt.Errorf("decode event: %w", err)
		}
		events = append(events, e)
	}
	if err := rows.Err(); err != nil {
		return nil, false, false, err
	}
	if fenced {
		return nil, false, false, shard.ErrSlotFenced
	}
	if deleted {
		return nil, anchorOK, true, nil
	}
	if joined && anchorOK {
		if state := pg.SessionState(ctx, l.pool); state != nil && state.LockedSessions[sessionID] {
			if state.LiveSessions == nil {
				state.LiveSessions = make(map[string]bool)
			}
			state.LiveSessions[sessionID] = true
		}
	}
	return events, anchorOK, false, nil
}
