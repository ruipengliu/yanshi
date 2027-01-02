package pglog

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/session/snapshotcodec"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/spi/storage"
)

var _ storage.ArchiveStore = (*Log)(nil)

type pgQuerier interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

func utcNow(t time.Time) time.Time {
	if t.IsZero() {
		return time.Now().UTC()
	}
	return t.UTC()
}

func (l *Log) querier(ctx context.Context) (pgQuerier, error) {
	tx, joined, err := pg.Tx(ctx, l.pool)
	if err != nil {
		return nil, err
	}
	if joined {
		return tx, nil
	}
	return l.pool, nil
}

func decodeSnapshotOwner(data []byte, sessionID string, seq uint64) (string, string) {
	snap, err := snapshotcodec.Decode(data, sessionID, seq)
	if err != nil || snap.GetCreated() == nil {
		return "", ""
	}
	return snap.GetCreated().GetBusinessLine(), snap.GetCreated().GetEndUser()
}

func sessionDeletedTx(ctx context.Context, tx pgx.Tx, sessionID string) (bool, error) {
	return pg.SessionDeleted(ctx, tx, sessionID, decodeSnapshotOwner)
}

// SessionDeleted 检查会话是否命中会话级或用户级墓碑；sessions 索引行缺失时兜底回查快照与首事件。
func (l *Log) SessionDeleted(ctx context.Context, sessionID string) (bool, error) {
	q, err := l.querier(ctx)
	if err != nil {
		return false, err
	}
	return pg.SessionDeleted(ctx, q, sessionID, decodeSnapshotOwner)
}

func safeArchiveThroughSeq(ctx context.Context, q pgQuerier, sessionID string) (uint64, error) {
	var safe int64
	err := q.QueryRow(ctx, `
		WITH snap AS (SELECT pg_snapshot_xmin(pg_current_snapshot()) AS xmin),
		bounds AS (
			SELECT
				greatest(coalesce((SELECT max(seq) FROM events WHERE session_id = $1), 0),
				         coalesce((SELECT max(to_seq) FROM session_archives WHERE session_id = $1), 0)) AS head_seq,
				least((SELECT min(seq) FROM events, snap WHERE session_id = $1 AND xid >= snap.xmin),
				      (SELECT min(seq) FROM outbox, snap WHERE session_id = $1 AND seq IS NOT NULL AND seq > 0 AND xid >= snap.xmin)) AS min_unsafe
		)
		SELECT CASE WHEN min_unsafe IS NOT NULL THEN greatest(min_unsafe - 1, 0) ELSE head_seq END FROM bounds`,
		sessionID).Scan(&safe)
	if err != nil {
		return 0, err
	}
	if safe < 0 {
		return 0, fmt.Errorf("pglog: corrupt safe archive watermark %d", safe)
	}
	return uint64(safe), nil
}

func (l *Log) querySegments(ctx context.Context, q pgQuerier, sessionID string) ([]storage.ArchiveSegment, uint64, error) {
	rows, err := q.Query(ctx, `SELECT from_seq, to_seq, blob_key, sha256, size_bytes, sealed_at FROM session_archives WHERE session_id = $1 ORDER BY from_seq ASC`, sessionID)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var segs []storage.ArchiveSegment
	var archivedThrough uint64
	for rows.Next() {
		var fromSeq, toSeq, sizeBytes int64
		var seg storage.ArchiveSegment
		if err := rows.Scan(&fromSeq, &toSeq, &seg.BlobKey, &seg.SHA256, &sizeBytes, &seg.SealedAt); err != nil {
			return nil, 0, err
		}
		wantFrom := archivedThrough + 1
		if fromSeq <= 0 || toSeq <= 0 || toSeq < fromSeq || sizeBytes <= 0 || seg.BlobKey == "" || seg.SHA256 == "" || uint64(fromSeq) != wantFrom {
			return nil, 0, fmt.Errorf("pglog: corrupt archive segments")
		}
		seg.FromSeq, seg.ToSeq, seg.SizeBytes = uint64(fromSeq), uint64(toSeq), sizeBytes
		segs = append(segs, seg)
		archivedThrough = seg.ToSeq
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return segs, archivedThrough, nil
}

// GetSegments 仅查询已提交冷归档分段元信息，不扫描对象账本也不计算 Outbox 安全水位。
func (l *Log) GetSegments(ctx context.Context, sessionID string) ([]storage.ArchiveSegment, error) {
	if sessionID == "" {
		return nil, fmt.Errorf("%w: empty session id", storage.ErrInvalid)
	}
	q, err := l.querier(ctx)
	if err != nil {
		return nil, err
	}
	segs, _, err := l.querySegments(ctx, q, sessionID)
	return segs, err
}

func (l *Log) GetManifest(ctx context.Context, sessionID string) (storage.ArchiveManifest, bool, error) {
	if sessionID == "" {
		return storage.ArchiveManifest{}, false, fmt.Errorf("%w: empty session id", storage.ErrInvalid)
	}
	q, err := l.querier(ctx)
	if err != nil {
		return storage.ArchiveManifest{}, false, err
	}
	segs, archivedThrough, err := l.querySegments(ctx, q, sessionID)
	if err != nil {
		return storage.ArchiveManifest{}, false, err
	}
	m := storage.ArchiveManifest{
		SessionID:          sessionID,
		ArchivedThroughSeq: archivedThrough,
		Segments:           segs,
	}
	objRows, err := q.Query(ctx, `SELECT blob_key, session_id, state, expires_at, created_at, updated_at FROM session_archive_objects WHERE session_id = $1 ORDER BY blob_key ASC`, sessionID)
	if err != nil {
		return storage.ArchiveManifest{}, false, err
	}
	if m.Objects, err = scanArchiveObjects(objRows); err != nil {
		return storage.ArchiveManifest{}, false, err
	}
	m.SafeThroughSeq, err = safeArchiveThroughSeq(ctx, q, sessionID)
	return m, len(m.Segments) > 0, err
}

// StageArchiveObject 在上传冷对象前于单会话咨询锁内检查墓碑并登记 staging 对象键。
func (l *Log) StageArchiveObject(ctx context.Context, sessionID, blobKey string, now, expiresAt time.Time) error {
	if sessionID == "" || blobKey == "" || now.IsZero() || expiresAt.IsZero() || expiresAt.Before(now) {
		return fmt.Errorf("%w: invalid archive object stage arguments", storage.ErrInvalid)
	}
	ctx, tx, err := pg.BeginLockedSessionTx(ctx, l.pool, sessionID)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if deleted, err := sessionDeletedTx(ctx, tx, sessionID); err != nil {
		return err
	} else if deleted {
		return storage.ErrGone
	}
	if _, err = tx.Exec(ctx, `INSERT INTO session_archive_objects (blob_key, session_id, state, expires_at, created_at, updated_at) VALUES ($1, $2, 'staging', $3, $4, $4)`,
		blobKey, sessionID, expiresAt.UTC(), now.UTC()); err != nil {
		if pg.IsUniqueViolation(err) {
			return storage.ErrConflict
		}
		return err
	}
	return tx.Commit(ctx)
}

// CommitStagedArchiveAndPrune 在单会话咨询锁事务内原子校验墓碑、staging 围栏、段连续性、热锚点与 Outbox 安全水位，
// 推进热快照并追加新不可变冷段（保留旧段 active），最后裁剪 seq < seg.ToSeq 的热事件前缀。
func (l *Log) CommitStagedArchiveAndPrune(ctx context.Context, sessionID string, seg storage.ArchiveSegment, anchorSnapshot *v1.SessionSnapshot) error {
	snapSeq := anchorSnapshot.GetSeq()
	if sessionID == "" || seg.FromSeq == 0 || seg.FromSeq > math.MaxInt64 || seg.ToSeq < seg.FromSeq || seg.ToSeq > math.MaxInt64 ||
		seg.BlobKey == "" || seg.SHA256 == "" || seg.SizeBytes <= 0 ||
		anchorSnapshot == nil || anchorSnapshot.GetSessionId() != sessionID || snapSeq < seg.ToSeq || snapSeq > math.MaxInt64 {
		return fmt.Errorf("%w: invalid archive commit arguments", storage.ErrInvalid)
	}
	fromSeqI64, toSeqI64, snapSeqI64 := int64(seg.FromSeq), int64(seg.ToSeq), int64(snapSeq)
	snapBytes, err := snapshotcodec.Encode(anchorSnapshot)
	if err != nil {
		return err
	}
	ctx, tx, err := pg.BeginLockedSessionTx(ctx, l.pool, sessionID)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if deleted, err := sessionDeletedTx(ctx, tx, sessionID); err != nil {
		return err
	} else if deleted {
		return storage.ErrGone
	}
	var existingSession, existingState string
	err = tx.QueryRow(ctx, `SELECT session_id, state FROM session_archive_objects WHERE blob_key = $1 FOR UPDATE`, seg.BlobKey).Scan(&existingSession, &existingState)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: staged archive object missing or already reclaimed", storage.ErrConflict)
	}
	if err != nil {
		return err
	}
	if existingSession != sessionID || existingState != string(storage.ArchiveObjectStaging) {
		return fmt.Errorf("%w: archive object fenced or mismatched", storage.ErrConflict)
	}
	var prevThrough int64
	if err := tx.QueryRow(ctx, `SELECT coalesce(max(to_seq), 0) FROM session_archives WHERE session_id = $1`, sessionID).Scan(&prevThrough); err != nil {
		return err
	}
	if prevThrough < 0 || seg.FromSeq != uint64(prevThrough)+1 {
		return fmt.Errorf("%w: archive segment discontinuity", storage.ErrConflict)
	}
	var hasSegAnchor, hasSnapAnchor, hasAny bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM events WHERE session_id = $1 AND seq = $2), EXISTS (SELECT 1 FROM events WHERE session_id = $1 AND seq = $3), EXISTS (SELECT 1 FROM events WHERE session_id = $1)`,
		sessionID, toSeqI64, snapSeqI64).Scan(&hasSegAnchor, &hasSnapAnchor, &hasAny); err != nil {
		return err
	}
	if !hasAny && prevThrough == 0 {
		return fmt.Errorf("%w: session events missing", storage.ErrNotFound)
	}
	if !hasSegAnchor || !hasSnapAnchor {
		return fmt.Errorf("%w: anchor event missing", storage.ErrConflict)
	}
	if safeSeq, err := safeArchiveThroughSeq(ctx, tx, sessionID); err != nil {
		return err
	} else if seg.ToSeq > safeSeq {
		return fmt.Errorf("%w: archive target %d exceeds outbox watermark %d", storage.ErrNotReady, seg.ToSeq, safeSeq)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO session_snapshots (session_id, seq, data, updated_at) VALUES ($1, $2, $3, now()) ON CONFLICT (session_id) DO UPDATE SET seq = EXCLUDED.seq, data = EXCLUDED.data, updated_at = now() WHERE session_snapshots.seq <= EXCLUDED.seq`,
		sessionID, snapSeqI64, snapBytes); err != nil {
		return err
	}
	now := utcNow(seg.SealedAt)
	if _, err := tx.Exec(ctx, `INSERT INTO session_archives (session_id, from_seq, to_seq, blob_key, sha256, size_bytes, sealed_at) VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		sessionID, fromSeqI64, toSeqI64, seg.BlobKey, seg.SHA256, seg.SizeBytes, now); err != nil {
		if pg.IsUniqueViolation(err) {
			return storage.ErrConflict
		}
		return err
	}
	if tag, err := tx.Exec(ctx, `UPDATE session_archive_objects SET state = 'active', expires_at = $2, updated_at = $2 WHERE blob_key = $1 AND session_id = $3 AND state = 'staging'`,
		seg.BlobKey, now, sessionID); err != nil {
		return err
	} else if tag.RowsAffected() != 1 {
		return storage.ErrConflict
	}
	if _, err := tx.Exec(ctx, `DELETE FROM events WHERE session_id = $1 AND seq < $2`, sessionID, toSeqI64); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// FenceSessionArchiveObjects 在单会话咨询锁内将该会话全部已追踪冷对象围栏为 obsolete 并返回。
func (l *Log) FenceSessionArchiveObjects(ctx context.Context, sessionID string, now time.Time) ([]storage.ArchiveObject, error) {
	if sessionID == "" {
		return nil, fmt.Errorf("%w: empty session id", storage.ErrInvalid)
	}
	now = utcNow(now)
	ctx, tx, err := pg.BeginLockedSessionTx(ctx, l.pool, sessionID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `INSERT INTO session_archive_objects (blob_key, session_id, state, expires_at, created_at, updated_at) SELECT blob_key, session_id, 'obsolete', $2, sealed_at, $2 FROM session_archives WHERE session_id = $1 ON CONFLICT (blob_key) DO NOTHING`, sessionID, now); err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, `UPDATE session_archive_objects SET expires_at = CASE WHEN state = 'active' THEN $2 ELSE expires_at END, state = 'obsolete', updated_at = $2 WHERE session_id = $1 RETURNING blob_key, session_id, state, expires_at, created_at, updated_at`, sessionID, now)
	if err != nil {
		return nil, err
	}
	objs, err := scanArchiveObjects(rows)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	slices.SortFunc(objs, func(a, b storage.ArchiveObject) int { return cmp.Compare(a.BlobKey, b.BlobKey) })
	return objs, nil
}

// ReclaimableArchiveObjects 先按会话锁将已过期的 staging 对象围栏为 obsolete（自愈已生效行），再返回可删除对象。
func (l *Log) ReclaimableArchiveObjects(ctx context.Context, now time.Time, limit int) ([]storage.ArchiveObject, error) {
	if limit <= 0 {
		limit = 100
	}
	now = utcNow(now)
	candRows, err := l.pool.Query(ctx, `SELECT blob_key, session_id FROM session_archive_objects WHERE state = 'staging' AND expires_at <= $1 ORDER BY expires_at ASC, blob_key ASC LIMIT $2`, now, limit)
	if err != nil {
		return nil, err
	}
	bySession := map[string][]string{}
	var sids []string
	for candRows.Next() {
		var blobKey, sid string
		if err := candRows.Scan(&blobKey, &sid); err != nil {
			candRows.Close()
			return nil, err
		}
		if _, seen := bySession[sid]; !seen {
			sids = append(sids, sid)
		}
		bySession[sid] = append(bySession[sid], blobKey)
	}
	if err := candRows.Err(); err != nil {
		candRows.Close()
		return nil, err
	}
	candRows.Close()
	slices.Sort(sids)
	for _, sid := range sids {
		if err := l.fenceExpiredStagingSession(ctx, sid, bySession[sid], now); err != nil {
			return nil, err
		}
	}
	rows, err := l.pool.Query(ctx, `SELECT blob_key, session_id, state, expires_at, created_at, updated_at FROM session_archive_objects WHERE state = 'obsolete' AND expires_at <= $1 ORDER BY expires_at ASC, blob_key ASC LIMIT $2`, now, limit)
	if err != nil {
		return nil, err
	}
	return scanArchiveObjects(rows)
}

func (l *Log) fenceExpiredStagingSession(ctx context.Context, sid string, keys []string, now time.Time) error {
	ctx, tx, err := pg.BeginLockedSessionTx(ctx, l.pool, sid)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `UPDATE session_archive_objects o SET state = 'active', updated_at = $3 WHERE o.session_id = $1 AND o.blob_key = ANY($2) AND o.state = 'staging' AND EXISTS (SELECT 1 FROM session_archives a WHERE a.session_id = $1 AND a.blob_key = o.blob_key)`, sid, keys, now); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE session_archive_objects o SET state = 'obsolete', updated_at = $3 WHERE o.session_id = $1 AND o.blob_key = ANY($2) AND o.state = 'staging' AND o.expires_at <= $3 AND NOT EXISTS (SELECT 1 FROM session_archives a WHERE a.session_id = $1 AND a.blob_key = o.blob_key)`, sid, keys, now); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// CompleteArchiveObjectDelete 在物理对象确认删除后移除非 active 账本记录，绝不删除当前活跃清单引用的对象。
func (l *Log) CompleteArchiveObjectDelete(ctx context.Context, blobKey string) error {
	if blobKey == "" {
		return nil
	}
	_, err := l.pool.Exec(ctx, `DELETE FROM session_archive_objects WHERE blob_key = $1 AND state <> 'active' AND NOT EXISTS (SELECT 1 FROM session_archives WHERE blob_key = $1)`, blobKey)
	return err
}

func (l *Log) ArchiveObjectStats(ctx context.Context) (storage.ArchiveObjectStats, error) {
	rows, err := l.pool.Query(ctx, `SELECT state, count(*) FROM session_archive_objects GROUP BY state`)
	if err != nil {
		return storage.ArchiveObjectStats{}, err
	}
	defer rows.Close()
	var st storage.ArchiveObjectStats
	for rows.Next() {
		var state string
		var n int64
		if err := rows.Scan(&state, &n); err != nil {
			return storage.ArchiveObjectStats{}, err
		}
		switch storage.ArchiveObjectState(state) {
		case storage.ArchiveObjectStaging:
			st.Staging = n
		case storage.ArchiveObjectActive:
			st.Active = n
		case storage.ArchiveObjectObsolete:
			st.Obsolete = n
		}
	}
	return st, rows.Err()
}

func scanArchiveObjects(rows pgx.Rows) ([]storage.ArchiveObject, error) {
	defer rows.Close()
	var out []storage.ArchiveObject
	for rows.Next() {
		var obj storage.ArchiveObject
		var state string
		if err := rows.Scan(&obj.BlobKey, &obj.SessionID, &state, &obj.ExpiresAt, &obj.CreatedAt, &obj.UpdatedAt); err != nil {
			return nil, err
		}
		obj.State = storage.ArchiveObjectState(state)
		out = append(out, obj)
	}
	return out, rows.Err()
}

func (l *Log) DeleteSession(ctx context.Context, sessionID string) error {
	ctx, tx, err := pg.BeginLockedSessionTx(ctx, l.pool, sessionID)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `DELETE FROM session_archives WHERE session_id = $1`, sessionID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM session_archive_objects WHERE session_id = $1 AND state <> 'obsolete'`, sessionID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (l *Log) HasSession(ctx context.Context, sessionID string) (bool, error) {
	q, err := l.querier(ctx)
	if err != nil {
		return false, err
	}
	var exists bool
	err = q.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM session_archives WHERE session_id = $1) OR EXISTS (SELECT 1 FROM session_archive_objects WHERE session_id = $1)`, sessionID).Scan(&exists)
	return exists, err
}
