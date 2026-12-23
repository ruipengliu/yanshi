// Package pgsnapshot 是 session.Snapshots 的 PostgreSQL 实现。
package pgsnapshot

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

type Store struct{ Pool *pgxpool.Pool }

var _ session.Snapshots = Store{}

func (s Store) Get(ctx context.Context, id string) (*v2.SessionSnapshot, error) {
	var b []byte
	err := s.Pool.QueryRow(ctx, `SELECT data FROM session_snapshots WHERE session_id = $1`, id).Scan(&b)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	snap := &v2.SessionSnapshot{}
	if err := proto.Unmarshal(b, snap); err != nil {
		return nil, fmt.Errorf("%w: %w", session.ErrSnapshotCorrupt, err)
	}
	return snap, nil
}

// Put 与 Delete 按 Session 串行化。先写入的快照由 Delete 清除，后拿锁的 Put
// 在 READ COMMITTED 下用下一条语句看到已提交的墓碑，即使写入方来不及复查也不会残留。
func (s Store) write(ctx context.Context, id string, fn func(pgx.Tx) error) error {
	return pgx.BeginTxFunc(ctx, s.Pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, "snapshot:"+id); err != nil {
			return err
		}
		return fn(tx)
	})
}

func (s Store) Put(ctx context.Context, snap *v2.SessionSnapshot) error {
	b, err := proto.Marshal(snap)
	if err != nil {
		return err
	}
	id := snap.GetSessionId()
	return s.write(ctx, id, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO session_snapshots (session_id, seq, data)
			SELECT $1, $2, $3
			WHERE NOT EXISTS (SELECT 1 FROM session_tombstones WHERE session_id = $1)
			ON CONFLICT (session_id) DO UPDATE
			SET seq = EXCLUDED.seq, data = EXCLUDED.data, updated_at = now()
			WHERE session_snapshots.seq < EXCLUDED.seq
			  AND NOT EXISTS (SELECT 1 FROM session_tombstones WHERE session_id = $1)`,
			id, int64(snap.GetSeq()), b)
		return err
	})
}

func (s Store) Delete(ctx context.Context, id string) error {
	return s.write(ctx, id, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `DELETE FROM session_snapshots WHERE session_id = $1`, id)
		return err
	})
}
