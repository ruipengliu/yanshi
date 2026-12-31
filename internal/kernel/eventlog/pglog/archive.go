package pglog

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/jackc/pgx/v5"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/session/snapshotcodec"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/spi/storage"
)

var _ storage.ArchiveStore = (*Log)(nil)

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

// CommitArchiveAndPrune 在单会话咨询锁事务内原子检查墓碑、写入锚点快照、提交归档清单并裁剪热事件前缀（保留 seq == ArchivedThroughSeq 单条锚点）。
func (l *Log) CommitArchiveAndPrune(ctx context.Context, manifest storage.ArchiveManifest, sealedSnapshot *v1.SessionSnapshot) error {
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

	var deleted bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM session_tombstones WHERE session_id = $1)
		    OR EXISTS (
		        SELECT 1 FROM sessions s
		        JOIN end_user_tombstones t ON t.business_line = s.business_line AND t.end_user = s.end_user
		        WHERE s.session_id = $1
		    )`, manifest.SessionID).Scan(&deleted); err != nil {
		return err
	}
	if deleted {
		return storage.ErrGone
	}
	var hasAnchor bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM events WHERE session_id = $1 AND seq = $2)`,
		manifest.SessionID, int64(manifest.ArchivedThroughSeq)).Scan(&hasAnchor); err != nil {
		return err
	}
	if !hasAnchor {
		return fmt.Errorf("%w: anchor event %d missing", storage.ErrConflict, manifest.ArchivedThroughSeq)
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
	if _, err := tx.Exec(ctx, `DELETE FROM events WHERE session_id = $1 AND seq < $2`,
		manifest.SessionID, int64(manifest.ArchivedThroughSeq)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (l *Log) DeleteSession(ctx context.Context, sessionID string) error {
	_, err := l.pool.Exec(ctx, `DELETE FROM session_archives WHERE session_id = $1`, sessionID)
	return err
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
	err = query(ctx, `SELECT EXISTS (SELECT 1 FROM session_archives WHERE session_id = $1)`, sessionID).Scan(&exists)
	return exists, err
}
