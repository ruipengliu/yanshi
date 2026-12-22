// Package pggrant 提供领域中立跨业务线授权（data_grants）的 PostgreSQL 存储实现。
package pggrant

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"yanshi/internal/grant"
	"yanshi/internal/pg"
)

var _ grant.Store = (*Store)(nil)

type Store struct {
	Pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Store { return &Store{Pool: pool} }

func (s *Store) Create(ctx context.Context, g *grant.Grant) error {
	if err := pg.CheckPool(ctx, s.Pool); err != nil {
		return err
	}
	var expires sql.NullTime
	if !g.ExpiresAt.IsZero() {
		expires = sql.NullTime{Time: g.ExpiresAt.UTC(), Valid: true}
	}
	var revoked sql.NullTime
	if !g.RevokedAt.IsZero() {
		revoked = sql.NullTime{Time: g.RevokedAt.UTC(), Valid: true}
	}
	scopes := make([]string, len(g.Scopes))
	for i, sc := range g.Scopes {
		scopes[i] = string(sc)
	}
	_, err := s.Pool.Exec(ctx, `
INSERT INTO data_grants (id, end_user, from_line, to_line, scopes, created_at, expires_at, revoked_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		g.ID, g.EndUser, g.From, g.To, scopes, g.CreatedAt.UTC(), expires, revoked)
	return err
}

func (s *Store) Get(ctx context.Context, endUser, id string) (*grant.Grant, error) {
	if err := pg.CheckPool(ctx, s.Pool); err != nil {
		return nil, err
	}
	var g grant.Grant
	var scopes []string
	var expires, revoked sql.NullTime
	err := s.Pool.QueryRow(ctx, `
SELECT id, end_user, from_line, to_line, scopes, created_at, expires_at, revoked_at
FROM data_grants
WHERE end_user = $1 AND id = $2`, endUser, id).Scan(
		&g.ID, &g.EndUser, &g.From, &g.To, &scopes, &g.CreatedAt, &expires, &revoked)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, grant.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	g.Scopes = toScopes(scopes)
	if expires.Valid {
		g.ExpiresAt = expires.Time
	}
	if revoked.Valid {
		g.RevokedAt = revoked.Time
	}
	return &g, nil
}

func (s *Store) List(ctx context.Context, endUser, businessLine string) ([]*grant.Grant, error) {
	if err := pg.CheckPool(ctx, s.Pool); err != nil {
		return nil, err
	}
	rows, err := s.Pool.Query(ctx, `
SELECT id, end_user, from_line, to_line, scopes, created_at, expires_at, revoked_at
FROM data_grants
WHERE end_user = $1 AND (from_line = $2 OR to_line = $2)
ORDER BY created_at ASC, id ASC`, endUser, businessLine)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanGrants(rows)
}

func (s *Store) ToReader(ctx context.Context, endUser, to string) ([]*grant.Grant, error) {
	if err := pg.CheckPool(ctx, s.Pool); err != nil {
		return nil, err
	}
	rows, err := s.Pool.Query(ctx, `
SELECT id, end_user, from_line, to_line, scopes, created_at, expires_at, revoked_at
FROM data_grants
WHERE end_user = $1 AND to_line = $2
ORDER BY created_at ASC, id ASC`, endUser, to)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanGrants(rows)
}

func (s *Store) Revoke(ctx context.Context, endUser, id string, at time.Time) error {
	if err := pg.CheckPool(ctx, s.Pool); err != nil {
		return err
	}
	tag, err := s.Pool.Exec(ctx, `
UPDATE data_grants
SET revoked_at = COALESCE(revoked_at, $3)
WHERE end_user = $1 AND id = $2`, endUser, id, at.UTC())
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return grant.ErrNotFound
	}
	return nil
}

func (s *Store) DeleteBusinessLine(ctx context.Context, endUser, businessLine string) error {
	if err := pg.CheckPool(ctx, s.Pool); err != nil {
		return err
	}
	_, err := s.Pool.Exec(ctx, `
DELETE FROM data_grants
WHERE end_user = $1 AND (from_line = $2 OR to_line = $2)`, endUser, businessLine)
	return err
}

func toScopes(raw []string) []grant.Scope {
	out := make([]grant.Scope, len(raw))
	for i, s := range raw {
		out[i] = grant.Scope(s)
	}
	return out
}

func scanGrants(rows interface {
	Next() bool
	Scan(...any) error
	Err() error
}) ([]*grant.Grant, error) {
	var out []*grant.Grant
	for rows.Next() {
		var g grant.Grant
		var scopes []string
		var expires, revoked sql.NullTime
		if err := rows.Scan(&g.ID, &g.EndUser, &g.From, &g.To, &scopes, &g.CreatedAt, &expires, &revoked); err != nil {
			return nil, err
		}
		g.Scopes = toScopes(scopes)
		if expires.Valid {
			g.ExpiresAt = expires.Time
		}
		if revoked.Valid {
			g.RevokedAt = revoked.Time
		}
		out = append(out, &g)
	}
	return out, rows.Err()
}
