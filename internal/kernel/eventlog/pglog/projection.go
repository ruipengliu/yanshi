package pglog

import (
	"context"
	"fmt"
	"math"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session/snapshotcodec"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
)

var _ eventlog.ProjectionLoader = (*Log)(nil)

func (l *Log) UsesPool(pool *pgxpool.Pool) bool { return pool != nil && l.pool == pool }

// LoadProjection 在单次 SQL 往返中同时读取墓碑状态、可选快照以及锚点及其之后的事件。
func (l *Log) LoadProjection(ctx context.Context, sessionID string, includeSnapshot, skipIfDeleted bool) (eventlog.Projection, error) {
	tx, joined, err := pg.Tx(ctx, l.pool)
	if err != nil {
		return eventlog.Projection{}, err
	}
	l.notifier.WarmChannel(pg.TopicEvents, eventKey(sessionID))
	query := l.pool.Query
	if joined {
		query = tx.Query
	}
	rows, err := query(ctx, `WITH meta AS MATERIALIZED (
		SELECT
			EXISTS (SELECT 1 FROM session_tombstones WHERE session_id = $1)
				OR ($3::boolean AND EXISTS (SELECT 1 FROM sessions s JOIN end_user_tombstones t ON t.business_line = s.business_line AND t.end_user = s.end_user WHERE s.session_id = $1)) AS deleted,
			snap.seq AS snap_seq,
			snap.data AS snap_data, owner.business_line, owner.end_user
		FROM (SELECT 1) _
		LEFT JOIN LATERAL (
			SELECT seq, data FROM session_snapshots WHERE session_id = $1 AND $2::boolean
		) snap ON true
		LEFT JOIN LATERAL (
			SELECT s.business_line, s.end_user FROM sessions s
			WHERE $3::boolean AND s.session_id = $1
			  AND NOT EXISTS (SELECT FROM end_user_tombstones t
			                  WHERE t.business_line = s.business_line AND t.end_user = s.end_user)
		) owner ON true
	)
	SELECT
		m.deleted,
		m.snap_seq,
		CASE WHEN e.seq = m.snap_seq THEN m.snap_data END,
		e.seq, e.data, e.schema_version,
		CASE WHEN e.seq = coalesce(m.snap_seq, 1) THEN m.business_line END,
		CASE WHEN e.seq = coalesce(m.snap_seq, 1) THEN m.end_user END
	FROM meta m
	LEFT JOIN LATERAL (
		SELECT seq, data, schema_version FROM events
		WHERE session_id = $1 AND seq >= greatest(coalesce(m.snap_seq, 1), 1)
			AND NOT ($3::boolean AND m.deleted)
		ORDER BY seq
	) e ON NOT ($3::boolean AND m.deleted)
	ORDER BY e.seq NULLS FIRST`, sessionID, includeSnapshot, skipIfDeleted)
	if err != nil {
		return eventlog.Projection{}, err
	}
	defer rows.Close()

	var deleted bool
	var line, user pgtype.Text
	live := lifecycle.Scope{SessionID: sessionID}
	var snap *v1.SessionSnapshot
	var snapSeq pgtype.Int8
	var haveSnap bool
	var events []*v1.Event
	var row eventRow
	var rowSnap pgtype.DriverBytes
	dest := []any{&deleted, &snapSeq, &rowSnap, &row.seq, &row.data, &row.schema, &line, &user}
	expected := uint64(1)
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return eventlog.Projection{}, err
		}
		if line.Valid && user.Valid {
			live.BusinessLine, live.EndUser = line.String, user.String
		}
		if !haveSnap && snapSeq.Valid {
			haveSnap = true
			if rowSnap != nil && snapSeq.Int64 > 0 {
				expected = uint64(snapSeq.Int64)
				snap, _ = snapshotcodec.Decode(rowSnap, sessionID, expected)
			}
		}
		if !row.seq.Valid || (haveSnap && snap == nil) {
			continue
		}
		e, err := row.decode(sessionID, expected)
		if err != nil {
			return eventlog.Projection{}, err
		}
		expected++
		events = append(events, e)
	}
	if err := rows.Err(); err != nil {
		return eventlog.Projection{}, err
	}
	if deleted && skipIfDeleted {
		return eventlog.Projection{Visibility: eventlog.Visibility{Deleted: true}}, nil
	}
	if !deleted && joined && live.BusinessLine != "" && live.EndUser != "" {
		l.markLive(ctx, sessionID)
	}
	visibility := eventlog.Visibility{Deleted: deleted, Live: live}
	if !includeSnapshot || !haveSnap {
		return eventlog.Projection{Events: events, Visibility: visibility}, nil
	}
	if snap.GetCreated() == nil ||
		len(events) == 0 || events[0].GetSeq() != snap.GetSeq() || events[0].GetSessionId() != sessionID {
		return l.LoadProjection(ctx, sessionID, false, skipIfDeleted)
	}
	return eventlog.Projection{Snapshot: snap, Events: events[1:], Visibility: visibility}, nil
}

// SyncProjection 在单次 SQL 往返中核验墓碑和已知锚点 seq，并返回增量事件。
func (l *Log) SyncProjection(ctx context.Context, scope lifecycle.Scope, afterSeq uint64) (eventlog.ProjectionDelta, error) {
	sessionID := scope.SessionID
	if afterSeq > math.MaxInt64 {
		return eventlog.ProjectionDelta{}, fmt.Errorf("pglog: cursor sequence overflows int64")
	}
	tx, joined, err := pg.Tx(ctx, l.pool)
	if err != nil {
		return eventlog.ProjectionDelta{}, err
	}
	l.notifier.WarmChannel(pg.TopicEvents, eventKey(sessionID))
	query := l.pool.Query
	if joined {
		query = tx.Query
	}
	args := append(pglifecycle.VisibilityArgs(scope), int64(afterSeq))
	rows, err := query(ctx, `WITH visibility AS (`+pglifecycle.VisibilitySQL+`), meta AS (
		SELECT deleted,
			EXISTS (SELECT 1 FROM events WHERE session_id = $1 AND seq = $4) AS anchor_ok,
			coalesce((SELECT seq FROM session_snapshots WHERE session_id = $1), 0) AS snapshot_seq
		FROM visibility
	)
	SELECT m.deleted, m.anchor_ok, m.snapshot_seq, e.seq, e.data, e.schema_version
	FROM meta m
	LEFT JOIN LATERAL (
		SELECT seq, data, schema_version FROM events
		WHERE session_id = $1 AND seq > $4 AND m.anchor_ok AND NOT m.deleted
		ORDER BY seq
	) e ON true
	ORDER BY e.seq NULLS FIRST`, args...)
	if err != nil {
		return eventlog.ProjectionDelta{}, err
	}
	defer rows.Close()

	var delta eventlog.ProjectionDelta
	var row eventRow
	dest := []any{&delta.Deleted, &delta.AnchorOK, &delta.SnapshotSeq, &row.seq, &row.data, &row.schema}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return eventlog.ProjectionDelta{}, err
		}
		if !row.seq.Valid {
			continue
		}
		e, err := row.decode(sessionID, afterSeq+uint64(len(delta.Events))+1)
		if err != nil {
			return eventlog.ProjectionDelta{}, err
		}
		delta.Events = append(delta.Events, e)
	}
	if err := rows.Err(); err != nil {
		return eventlog.ProjectionDelta{}, err
	}
	if !delta.Deleted && (scope.BusinessLine == "" || scope.EndUser == "") {
		if del, err := l.SessionDeleted(ctx, sessionID); err != nil {
			return eventlog.ProjectionDelta{}, err
		} else if del {
			return eventlog.ProjectionDelta{Deleted: true}, nil
		}
	}
	if joined && delta.AnchorOK && !delta.Deleted && scope.BusinessLine != "" && scope.EndUser != "" {
		l.markLive(ctx, sessionID)
	}
	return delta, nil
}

func (l *Log) markLive(ctx context.Context, sessionID string) {
	state := pg.SessionState(ctx, l.pool)
	if state == nil || !state.LockedSessions[sessionID] {
		return
	}
	if state.LiveSessions == nil {
		state.LiveSessions = make(map[string]bool)
	}
	state.LiveSessions[sessionID] = true
}

// CheckLiveHead 只取授权所需的判定值，不加载快照或事件正文。
func (l *Log) CheckLiveHead(ctx context.Context, scope lifecycle.Scope, expected uint64) (bool, error) {
	if expected > math.MaxInt64 {
		return false, eventlog.ErrConflict
	}
	tx, joined, err := pg.Tx(ctx, l.pool)
	if err != nil {
		return false, err
	}
	query := l.pool.QueryRow
	if joined {
		query = tx.QueryRow
	}
	args := append(pglifecycle.VisibilityArgs(scope), int64(expected))
	var deleted, atHead bool
	if err := query(ctx, pglifecycle.LiveHeadSQL, args...).Scan(&deleted, &atHead); err != nil {
		return false, err
	}
	if !deleted && (scope.BusinessLine == "" || scope.EndUser == "") {
		if deleted, err = l.SessionDeleted(ctx, scope.SessionID); err != nil {
			return false, err
		}
	}
	if !deleted && !atHead {
		return false, eventlog.ErrConflict
	}
	return deleted, nil
}
