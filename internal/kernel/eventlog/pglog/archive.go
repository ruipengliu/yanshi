package pglog

import (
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

var (
	_ storage.ArchiveStore        = (*Log)(nil)
	_ storage.ArchiveObjectLedger = (*Log)(nil)
)

func sessionDeletedTx(ctx context.Context, tx pgx.Tx, sessionID string) (bool, error) {
	var deleted bool
	err := tx.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM session_tombstones WHERE session_id = $1)
		    OR EXISTS (
		        SELECT 1 FROM sessions s
		        JOIN end_user_tombstones t ON t.business_line = s.business_line AND t.end_user = s.end_user
		        WHERE s.session_id = $1
		    )`, sessionID).Scan(&deleted)
	return deleted, err
}

func (l *Log) GetManifest(ctx context.Context, sessionID string) (storage.ArchiveManifest, bool, error) {
	var m storage.ArchiveManifest
	var through int64
	tx, joined, err := pg.Tx(ctx, l.pool)
	if err != nil {
		return m, false, err
	}
	query := l.pool.QueryRow
	if joined {
		query = tx.QueryRow
	}
	err = query(ctx, `
		SELECT session_id, archived_through_seq, blob_key, sha256, size_bytes, sealed_at
		FROM session_archives
		WHERE session_id = $1`, sessionID).Scan(
		&m.SessionID, &through, &m.BlobKey, &m.SHA256, &m.SizeBytes, &m.SealedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return storage.ArchiveManifest{}, false, nil
	}
	if err != nil {
		return storage.ArchiveManifest{}, false, err
	}
	if through <= 0 {
		return storage.ArchiveManifest{}, false, fmt.Errorf("pglog: corrupt archived_through_seq %d", through)
	}
	m.ArchivedThroughSeq = uint64(through)
	return m, true, nil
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

	deleted, err := sessionDeletedTx(ctx, tx, sessionID)
	if err != nil {
		return err
	}
	if deleted {
		return storage.ErrGone
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO session_archive_objects (blob_key, session_id, state, expires_at, created_at, updated_at)
		VALUES ($1, $2, 'staging', $3, $4, $4)`,
		blobKey, sessionID, expiresAt.UTC(), now.UTC())
	if err != nil {
		if pg.IsUniqueViolation(err) {
			return storage.ErrConflict
		}
		return err
	}
	return tx.Commit(ctx)
}

// CommitArchiveAndPrune 在单会话咨询锁事务内原子检查墓碑与对象围栏、写入锚点快照、
// 提交归档清单、将旧冷段标记为 obsolete 并将新冷段标记为 active，最后裁剪热事件前缀（保留 seq == ArchivedThroughSeq 单条锚点）。
func (l *Log) CommitArchiveAndPrune(ctx context.Context, manifest storage.ArchiveManifest, sealedSnapshot *v1.SessionSnapshot) error {
	return l.commitArchiveAndPrune(ctx, manifest, sealedSnapshot, false)
}

// CommitStagedArchiveAndPrune 除执行 CommitArchiveAndPrune 的全部原子步骤外，还严格要求
// manifest.BlobKey 当前在 session_archive_objects 中处于 staging 状态，彻底杜绝租约过期并已回收后的 ABA 竞态。
func (l *Log) CommitStagedArchiveAndPrune(ctx context.Context, manifest storage.ArchiveManifest, sealedSnapshot *v1.SessionSnapshot) error {
	return l.commitArchiveAndPrune(ctx, manifest, sealedSnapshot, true)
}

func (l *Log) commitArchiveAndPrune(ctx context.Context, manifest storage.ArchiveManifest, sealedSnapshot *v1.SessionSnapshot, requireStaged bool) error {
	if manifest.SessionID == "" || manifest.ArchivedThroughSeq == 0 || manifest.ArchivedThroughSeq > math.MaxInt64 ||
		manifest.BlobKey == "" || manifest.SHA256 == "" || manifest.SizeBytes <= 0 {
		return fmt.Errorf("%w: invalid archive manifest", storage.ErrInvalid)
	}
	if sealedSnapshot.GetSessionId() != manifest.SessionID || sealedSnapshot.GetSeq() != manifest.ArchivedThroughSeq {
		return fmt.Errorf("%w: sealed snapshot does not match manifest", storage.ErrInvalid)
	}
	snapBytes, err := snapshotcodec.Encode(sealedSnapshot)
	if err != nil {
		return err
	}
	ctx, tx, err := pg.BeginLockedSessionTx(ctx, l.pool, manifest.SessionID)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	deleted, err := sessionDeletedTx(ctx, tx, manifest.SessionID)
	if err != nil {
		return err
	}
	if deleted {
		return storage.ErrGone
	}
	var existingSession, existingState string
	err = tx.QueryRow(ctx, `
		SELECT session_id, state
		FROM session_archive_objects
		WHERE blob_key = $1
		FOR UPDATE`, manifest.BlobKey).Scan(&existingSession, &existingState)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if errors.Is(err, pgx.ErrNoRows) {
		if requireStaged {
			return fmt.Errorf("%w: staged archive object missing or already reclaimed", storage.ErrConflict)
		}
	} else if existingSession != manifest.SessionID || existingState == string(storage.ArchiveObjectObsolete) ||
		(requireStaged && existingState != string(storage.ArchiveObjectStaging)) {
		return fmt.Errorf("%w: archive object fenced or mismatched", storage.ErrConflict)
	}

	var hasAnchor bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM events WHERE session_id = $1 AND seq = $2)`,
		manifest.SessionID, int64(manifest.ArchivedThroughSeq)).Scan(&hasAnchor); err != nil {
		return err
	}
	if !hasAnchor {
		return fmt.Errorf("%w: anchor event %d missing", storage.ErrConflict, manifest.ArchivedThroughSeq)
	}
	var prevBlobKey string
	var prevSealedAt time.Time
	err = tx.QueryRow(ctx, `
		SELECT blob_key, sealed_at
		FROM session_archives
		WHERE session_id = $1
		FOR UPDATE`, manifest.SessionID).Scan(&prevBlobKey, &prevSealedAt)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO session_snapshots (session_id, seq, data)
		VALUES ($1, $2, $3)
		ON CONFLICT (session_id) DO UPDATE
		SET seq = EXCLUDED.seq, data = EXCLUDED.data
		WHERE session_snapshots.seq <= EXCLUDED.seq`,
		manifest.SessionID, int64(manifest.ArchivedThroughSeq), snapBytes); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO session_archives (session_id, archived_through_seq, blob_key, sha256, size_bytes, sealed_at)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (session_id) DO UPDATE
		SET archived_through_seq = EXCLUDED.archived_through_seq,
		    blob_key = EXCLUDED.blob_key,
		    sha256 = EXCLUDED.sha256,
		    size_bytes = EXCLUDED.size_bytes,
		    sealed_at = EXCLUDED.sealed_at
		WHERE session_archives.archived_through_seq < EXCLUDED.archived_through_seq`,
		manifest.SessionID, int64(manifest.ArchivedThroughSeq), manifest.BlobKey, manifest.SHA256, manifest.SizeBytes, manifest.SealedAt)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return storage.ErrConflict
	}

	now := manifest.SealedAt.UTC()
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if prevBlobKey != "" && prevBlobKey != manifest.BlobKey {
		prevCreated := prevSealedAt.UTC()
		if prevCreated.IsZero() {
			prevCreated = now
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO session_archive_objects (blob_key, session_id, state, expires_at, created_at, updated_at)
			VALUES ($1, $2, 'obsolete', $3, $4, $3)
			ON CONFLICT (blob_key) DO UPDATE
			SET state = 'obsolete',
			    expires_at = $3,
			    updated_at = $3`,
			prevBlobKey, manifest.SessionID, now, prevCreated); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO session_archive_objects (blob_key, session_id, state, expires_at, created_at, updated_at)
		VALUES ($1, $2, 'active', $3, $3, $3)
		ON CONFLICT (blob_key) DO UPDATE
		SET state = 'active',
		    expires_at = EXCLUDED.expires_at,
		    updated_at = EXCLUDED.updated_at`,
		manifest.BlobKey, manifest.SessionID, now); err != nil {
		return err
	}

	if _, err := tx.Exec(ctx, `DELETE FROM events WHERE session_id = $1 AND seq < $2`,
		manifest.SessionID, int64(manifest.ArchivedThroughSeq)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// FenceSessionArchiveObjects 在单会话咨询锁内将该会话全部已追踪冷对象（含遗留清单行）围栏为 obsolete 并返回。
func (l *Log) FenceSessionArchiveObjects(ctx context.Context, sessionID string, now time.Time) ([]storage.ArchiveObject, error) {
	if sessionID == "" {
		return nil, fmt.Errorf("%w: empty session id", storage.ErrInvalid)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	ctx, tx, err := pg.BeginLockedSessionTx(ctx, l.pool, sessionID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `
		INSERT INTO session_archive_objects (blob_key, session_id, state, expires_at, created_at, updated_at)
		SELECT blob_key, session_id, 'obsolete', $2, sealed_at, $2
		FROM session_archives
		WHERE session_id = $1
		ON CONFLICT (blob_key) DO NOTHING`, sessionID, now); err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, `
		UPDATE session_archive_objects
		SET expires_at = CASE WHEN state = 'active' THEN $2 ELSE expires_at END,
		    state = 'obsolete',
		    updated_at = $2
		WHERE session_id = $1
		RETURNING blob_key, session_id, state, expires_at, created_at, updated_at`,
		sessionID, now)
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
	slices.SortFunc(objs, func(a, b storage.ArchiveObject) int {
		if a.BlobKey < b.BlobKey {
			return -1
		}
		if a.BlobKey > b.BlobKey {
			return 1
		}
		return 0
	})
	return objs, nil
}

// ReclaimableArchiveObjects 先按会话锁将已过期的 staging 对象安全围栏为 obsolete（同时自愈已生效行），
// 再返回至多 limit 条到期可物理删除的 obsolete 对象。
func (l *Log) ReclaimableArchiveObjects(ctx context.Context, now time.Time, limit int) ([]storage.ArchiveObject, error) {
	if limit <= 0 {
		limit = 100
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}

	// 1. 检索已过期 staging 候选并按 session_id 排序逐个加会话锁围栏。
	candRows, err := l.pool.Query(ctx, `
		SELECT blob_key, session_id
		FROM session_archive_objects
		WHERE state = 'staging' AND expires_at <= $1
		ORDER BY expires_at ASC, blob_key ASC
		LIMIT $2`, now, limit)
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

	// 2. 查询已到期可安全执行 Blobs.Delete 的 obsolete 对象。
	rows, err := l.pool.Query(ctx, `
		SELECT blob_key, session_id, state, expires_at, created_at, updated_at
		FROM session_archive_objects
		WHERE state = 'obsolete' AND expires_at <= $1
		ORDER BY expires_at ASC, blob_key ASC
		LIMIT $2`, now, limit)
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

	var activeKey string
	err = tx.QueryRow(ctx, `SELECT blob_key FROM session_archives WHERE session_id = $1`, sid).Scan(&activeKey)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	for _, key := range keys {
		if activeKey != "" && key == activeKey {
			if _, err := tx.Exec(ctx, `
				UPDATE session_archive_objects
				SET state = 'active', updated_at = $2
				WHERE blob_key = $1 AND state = 'staging'`, key, now); err != nil {
				return err
			}
			continue
		}
		if _, err := tx.Exec(ctx, `
			UPDATE session_archive_objects
			SET state = 'obsolete', updated_at = $2
			WHERE blob_key = $1 AND state = 'staging' AND expires_at <= $2`, key, now); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

// CompleteArchiveObjectDelete 在物理对象确认删除后移除非 active 账本记录，绝不删除当前活跃清单引用的对象。
func (l *Log) CompleteArchiveObjectDelete(ctx context.Context, blobKey string) error {
	if blobKey == "" {
		return nil
	}
	_, err := l.pool.Exec(ctx, `
		DELETE FROM session_archive_objects
		WHERE blob_key = $1
		  AND state <> 'active'
		  AND NOT EXISTS (SELECT 1 FROM session_archives WHERE blob_key = $1)`, blobKey)
	return err
}

func (l *Log) ArchiveObjectStats(ctx context.Context) (storage.ArchiveObjectStats, error) {
	rows, err := l.pool.Query(ctx, `
		SELECT state, count(*)
		FROM session_archive_objects
		GROUP BY state`)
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
	var exists bool
	tx, joined, err := pg.Tx(ctx, l.pool)
	if err != nil {
		return false, err
	}
	query := l.pool.QueryRow
	if joined {
		query = tx.QueryRow
	}
	err = query(ctx, `
		SELECT EXISTS (SELECT 1 FROM session_archives WHERE session_id = $1)
		    OR EXISTS (SELECT 1 FROM session_archive_objects WHERE session_id = $1)`, sessionID).Scan(&exists)
	return exists, err
}
