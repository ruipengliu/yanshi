// Package pgrevocation 保存按 EndUser 分片的撤回屏障。
package pgrevocation

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
)

type Store struct {
	Pool     *pgxpool.Pool
	Notifier *pg.Notifier
}

var _ revocation.Store = Store{}

const fields = "session_id, min_valid_epoch, revoked_at, reason, updated_at"

func scan(k revocation.Key, row pgx.Row) (revocation.Record, error) {
	r := revocation.Record{Key: k}
	var epoch int64
	err := row.Scan(&r.SessionID, &epoch, &r.RevokedAt, &r.Reason, &r.UpdatedAt)
	if err != nil {
		return r, err
	}
	if epoch < 0 {
		return r, revocation.ErrInvalid
	}
	r.MinValidEpoch = uint64(epoch)
	r.RevokedAt, r.UpdatedAt = r.RevokedAt.UTC(), r.UpdatedAt.UTC()
	return r, nil
}

func (s Store) Revoke(ctx context.Context, r revocation.Record) (revocation.Record, error) {
	if !r.Valid() || r.MinValidEpoch > math.MaxInt64 {
		return revocation.Record{}, revocation.ErrInvalid
	}
	if err := pg.CheckPool(ctx, nil); err != nil {
		return revocation.Record{}, err
	}
	key := "eu:" + r.EndUser
	out, err := scan(r.Key, s.Pool.QueryRow(ctx, `
		WITH up AS (
			INSERT INTO source_revocations (end_user,business_line,source_kind,source_id,`+fields+`)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
			ON CONFLICT (end_user,business_line,source_kind,source_id) DO UPDATE SET
				session_id = COALESCE(NULLIF(source_revocations.session_id,''), excluded.session_id),
				min_valid_epoch = GREATEST(source_revocations.min_valid_epoch, excluded.min_valid_epoch),
				revoked_at = CASE WHEN excluded.min_valid_epoch > source_revocations.min_valid_epoch THEN excluded.revoked_at ELSE source_revocations.revoked_at END,
				reason = CASE WHEN excluded.min_valid_epoch > source_revocations.min_valid_epoch THEN excluded.reason ELSE source_revocations.reason END,
				updated_at = CASE WHEN excluded.min_valid_epoch > source_revocations.min_valid_epoch THEN excluded.updated_at ELSE source_revocations.updated_at END
			WHERE source_revocations.session_id IN ('', excluded.session_id) OR excluded.session_id = ''
			RETURNING `+fields+`),
		note AS (SELECT pg_notify($10, $11) FROM up)
		SELECT up.session_id, up.min_valid_epoch, up.revoked_at, up.reason, up.updated_at FROM up LEFT JOIN note ON true`,
		r.EndUser, r.BusinessLine, r.Kind, r.ID, r.SessionID, int64(r.MinValidEpoch),
		r.RevokedAt.Truncate(time.Microsecond), r.Reason, r.UpdatedAt.Truncate(time.Microsecond),
		s.Notifier.Channel(pg.TopicAuthority, key), key))
	if errors.Is(err, pgx.ErrNoRows) {
		err = revocation.ErrInvalid
	}
	return out, pg.SlotError(err)
}

func (s Store) Get(ctx context.Context, k revocation.Key) (revocation.Record, bool, error) {
	if err := pg.CheckPool(ctx, nil); err != nil {
		return revocation.Record{}, false, err
	}
	r, err := pg.UserRow(ctx, s.Pool, k.EndUser, func(row pgx.Row) (revocation.Record, error) {
		return scan(k, row)
	}, `SELECT `+fields+` FROM source_revocations
        WHERE end_user=$1 AND business_line=$2 AND source_kind=$3 AND source_id=$4`, k.EndUser, k.BusinessLine, k.Kind, k.ID)
	if errors.Is(err, pgx.ErrNoRows) {
		return revocation.Record{}, false, nil
	}
	return r, err == nil, err
}

func (s Store) DeleteSessionForEndUser(ctx context.Context, eu, sid string) error {
	if err := pg.CheckPool(ctx, nil); err != nil {
		return err
	}
	_, err := pg.Exec(ctx, s.Pool, `DELETE FROM source_revocations WHERE end_user=$1 AND session_id=$2 AND session_id <> ''`, eu, sid)
	return err
}

func (s Store) DeleteEndUser(ctx context.Context, bl, eu string) error {
	// 注销屏障到期时由 Janitor 在同一个 EndUser 事务中清理。
	_, err := pg.Exec(ctx, s.Pool, `DELETE FROM source_revocations WHERE end_user=$1 AND business_line=$2`, eu, bl)
	return err
}

func (s Store) HasEndUser(ctx context.Context, bl, eu string) (bool, error) {
	return s.exists(ctx, `SELECT EXISTS(SELECT 1 FROM source_revocations WHERE end_user=$1 AND business_line=$2)`, eu, bl)
}

func (s Store) HasSessionForEndUser(ctx context.Context, eu, sid string) (bool, error) {
	return s.exists(ctx, `SELECT EXISTS(SELECT 1 FROM source_revocations WHERE end_user=$1 AND session_id=$2 AND session_id <> '')`, eu, sid)
}

func (s Store) exists(ctx context.Context, query, eu, key string) (bool, error) {
	if err := pg.CheckPool(ctx, nil); err != nil {
		return false, err
	}
	var found bool
	err := s.Pool.QueryRow(ctx, query, eu, key).Scan(&found)
	return found, err
}
