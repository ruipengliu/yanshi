// Package pgartifact 是 artifact.MetaStore 的 PostgreSQL 实现。
package pgartifact

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

type Meta struct {
	Pool     *pgxpool.Pool
	Select   pg.PoolSelector
	Notifier *pg.Notifier
}

var _ artifact.MetaStore = Meta{}

// CoversDeletions 报告 artifacts 与 session_tombstones 是否共用同一物理连接池，
// 允许 GetLive/LookupLive 在单次查询内合并墓碑核验（SelectPool 仍继续执行分片槽位校验）。
func (s Meta) CoversDeletions(deletions lifecycle.Deletions) bool {
	if s.Pool == nil {
		return false
	}
	d, ok := deletions.(pglifecycle.Deletions)
	return ok && d.Pool == s.Pool
}

func (s Meta) Create(ctx context.Context, m *artifact.Meta) error {
	pool, err := pg.SelectPool(s.Select, s.Pool, shard.Target{Kind: shard.SessionData, Key: m.SessionID})
	if err != nil {
		return err
	}
	var blockedAt *time.Time
	if !m.BlockedAt.IsZero() {
		blockedAt = &m.BlockedAt
	}
	state := m.PurgeState
	if state == "" {
		state = artifact.PurgeActive
	}
	_, err = pg.Exec(ctx, pool, `INSERT INTO artifacts (id, session_id, name, mime_type, size, sha256, created_at, blocked_at, purge_state)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`, m.ID, m.SessionID, m.Name, m.MimeType, m.Size, m.SHA256, m.CreatedAt, blockedAt, state)
	return err
}

func (s Meta) BlockSession(ctx context.Context, sid string, at time.Time) error {
	pool, err := pg.SelectPool(s.Select, s.Pool, shard.Target{Kind: shard.SessionData, Key: sid})
	if err != nil {
		return err
	}
	key := "ses:" + sid
	_, err = pg.Exec(ctx, pool, `WITH upd AS (
		UPDATE artifacts SET blocked_at = coalesce(blocked_at, $2), purge_state = $3
		WHERE session_id = $1 AND purge_state <> $4 AND (blocked_at IS NULL OR purge_state <> $3)
		RETURNING 1)
		SELECT CASE WHEN count(*) > 0 THEN pg_notify($5, $6) END FROM upd`,
		sid, at, artifact.PurgeBlocked, artifact.PurgePurged, s.Notifier.Channel(pg.TopicAuthority, key), key)
	return err
}

const cols = `id, session_id, name, mime_type, size, sha256, created_at, blocked_at, purge_state`

// query 校验选定的连接池，并在执行事务内沿用已有连接。
func query(ctx context.Context, pool *pgxpool.Pool, sql string, args ...any) (pgx.Rows, error) {
	tx, joined, err := pg.Tx(ctx, pool)
	if err != nil {
		return nil, err
	}
	if joined {
		return tx.Query(ctx, sql, args...)
	}
	return pool.Query(ctx, sql, args...)
}

func scan(r pgx.CollectableRow) (*artifact.Meta, error) {
	m := &artifact.Meta{}
	var at *time.Time
	err := r.Scan(&m.ID, &m.SessionID, &m.Name, &m.MimeType, &m.Size, &m.SHA256, &m.CreatedAt, &at, &m.PurgeState)
	if at != nil {
		m.BlockedAt = at.UTC()
	}
	return m, err
}

func (s Meta) Lookup(ctx context.Context, id string) (*artifact.Meta, error) {
	pool, err := pg.SelectPool(s.Select, s.Pool, shard.Target{Kind: shard.Object, Key: id})
	if err != nil {
		return nil, err
	}
	rows, err := query(ctx, pool, `SELECT `+cols+` FROM artifacts WHERE id = $1`, id)
	if err != nil {
		return nil, err
	}
	m, err := pgx.CollectExactlyOneRow(rows, scan)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, artifact.ErrNotFound
	}
	return m, err
}

func (s Meta) LookupLive(ctx context.Context, id string) (*artifact.Meta, error) {
	pool, err := pg.SelectPool(s.Select, s.Pool, shard.Target{Kind: shard.Object, Key: id})
	if err != nil {
		return nil, err
	}
	rows, err := query(ctx, pool, `SELECT `+cols+` FROM artifacts a
		WHERE a.id = $1 AND NOT EXISTS (SELECT 1 FROM session_tombstones t WHERE t.session_id = a.session_id)`, id)
	if err != nil {
		return nil, err
	}
	m, err := pgx.CollectExactlyOneRow(rows, scan)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, artifact.ErrNotFound
	}
	return m, err
}

func (s Meta) List(ctx context.Context, sessionID string) ([]*artifact.Meta, error) {
	pool, err := pg.SelectPool(s.Select, s.Pool, shard.Target{Kind: shard.SessionData, Key: sessionID})
	if err != nil {
		return nil, err
	}
	rows, err := query(ctx, pool, `SELECT `+cols+` FROM artifacts WHERE session_id = $1 ORDER BY created_at, id`, sessionID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scan)
}

func (s Meta) Delete(ctx context.Context, sessionID, id string) error {
	pool, err := pg.SelectPool(s.Select, s.Pool, shard.Target{Kind: shard.SessionData, Key: sessionID})
	if err != nil {
		return err
	}
	key := "ses:" + sessionID
	_, err = pg.Exec(ctx, pool, `WITH del AS (
		DELETE FROM artifacts WHERE id = $1 AND session_id = $2 RETURNING 1)
		SELECT pg_notify($3, $4) FROM del`,
		id, sessionID, s.Notifier.Channel(pg.TopicAuthority, key), key)
	return err
}

func (s Meta) Get(ctx context.Context, sessionID, id string) (*artifact.Meta, error) {
	pool, err := pg.SelectPool(s.Select, s.Pool, shard.Target{Kind: shard.SessionData, Key: sessionID})
	if err != nil {
		return nil, err
	}
	rows, err := query(ctx, pool, `SELECT `+cols+` FROM artifacts WHERE id = $1 AND session_id = $2`, id, sessionID)
	if err != nil {
		return nil, err
	}
	m, err := pgx.CollectExactlyOneRow(rows, scan)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, artifact.ErrNotFound
	}
	return m, err
}

func (s Meta) GetLive(ctx context.Context, sessionID, id string) (*artifact.Meta, error) {
	pool, err := pg.SelectPool(s.Select, s.Pool, shard.Target{Kind: shard.SessionData, Key: sessionID})
	if err != nil {
		return nil, err
	}
	rows, err := query(ctx, pool, `SELECT `+cols+` FROM artifacts
		WHERE id = $1 AND session_id = $2
		  AND NOT EXISTS (SELECT 1 FROM session_tombstones WHERE session_id = $2)`, id, sessionID)
	if err != nil {
		return nil, err
	}
	m, err := pgx.CollectExactlyOneRow(rows, scan)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, artifact.ErrNotFound
	}
	return m, err
}
