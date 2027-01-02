// Package pgsnapshot 是 session.Snapshots 的 PostgreSQL 实现。
package pgsnapshot

import (
	"bytes"
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/session/snapshotcodec"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/txscope"
)

type Store struct{ Pool *pgxpool.Pool }

var _ session.Snapshots = Store{}

func (s Store) Get(ctx context.Context, id string) (*v1.SessionSnapshot, error) {
	tx, joined, err := pg.Tx(ctx, s.Pool)
	if err != nil {
		return nil, err
	}
	const query = `SELECT seq, data FROM session_snapshots WHERE session_id = $1`
	var seq int64
	var b []byte
	if joined {
		// 沿用外层事务连接，不再为只读查询创建保存点；SQL 错误直接上抛交由外层回滚。
		err = tx.QueryRow(ctx, query, id).Scan(&seq, &b)
	} else {
		err = s.Pool.QueryRow(ctx, query, id).Scan(&seq, &b)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if seq <= 0 {
		return nil, session.ErrSnapshotCorrupt
	}
	return snapshotcodec.Decode(b, id, uint64(seq))
}

// Put 与 Delete 按 Session 串行化。先写入的快照由 Delete 清除，后拿锁的 Put
// 在 READ COMMITTED 下用下一条语句看到已提交的墓碑，即使写入方来不及复查也不会残留。
// 注意：此处保持独立于统一会话锁，避免持有执行锁的事务外 Delete 阻塞。
func (s Store) write(ctx context.Context, id string, fn func(pgx.Tx) error) error {
	if err := txscope.RequireOutside(ctx); err != nil {
		return err
	}
	return pgx.BeginTxFunc(ctx, s.Pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || ':snapshot:' || $1, 0))`, id); err != nil {
			return err
		}
		return fn(tx)
	})
}

func (s Store) Put(ctx context.Context, snap *v1.SessionSnapshot) error {
	b, err := snapshotcodec.Encode(snap)
	if err != nil {
		return err
	}
	seqArg := snap.GetSeq()
	id := snap.GetSessionId()
	bl := snap.GetCreated().GetBusinessLine()
	eu := snap.GetCreated().GetEndUser()
	const endUserNotTombstoned = `AND NOT EXISTS (
		SELECT 1 FROM end_user_tombstones
		WHERE ($4 <> '' AND $5 <> '')
		  AND business_line = $4 AND end_user = $5
		  AND (completed_at IS NULL OR expires_at IS NULL OR expires_at > statement_timestamp())
	)`
	return s.write(ctx, id, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			INSERT INTO session_snapshots (session_id, seq, data)
			SELECT $1, $2, $3
			WHERE NOT EXISTS (SELECT 1 FROM session_tombstones WHERE session_id = $1)
			  `+endUserNotTombstoned+`
			ON CONFLICT (session_id) DO UPDATE
			SET seq = EXCLUDED.seq, data = EXCLUDED.data, updated_at = now()
			WHERE session_snapshots.seq < EXCLUDED.seq
			  AND NOT EXISTS (SELECT 1 FROM session_tombstones WHERE session_id = $1)
			  `+endUserNotTombstoned,
			id, seqArg, b, bl, eu)
		if err != nil || tag.RowsAffected() != 0 {
			return err
		}
		// 只有写入未推进时才回读。仍在该会话的快照锁内，且写回必须再次检查会话与用户双墓碑。
		var old []byte
		err = tx.QueryRow(ctx, `
			SELECT data FROM session_snapshots WHERE session_id = $1 AND seq = $2
			AND NOT EXISTS (SELECT 1 FROM session_tombstones WHERE session_id = $1)
			AND NOT EXISTS (
				SELECT 1 FROM end_user_tombstones
				WHERE ($3 <> '' AND $4 <> '')
				  AND business_line = $3 AND end_user = $4
				  AND (completed_at IS NULL OR expires_at IS NULL OR expires_at > statement_timestamp())
			)`, id, seqArg, bl, eu).Scan(&old)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil || bytes.Equal(old, b) || !session.CanRepairSnapshot(old, snap) {
			return err
		}
		_, err = tx.Exec(ctx, `
			UPDATE session_snapshots SET data = $3, updated_at = now()
			WHERE session_id = $1 AND seq = $2
			AND NOT EXISTS (SELECT 1 FROM session_tombstones WHERE session_id = $1)
			`+endUserNotTombstoned, id, seqArg, b, bl, eu)
		return err
	})
}

func (s Store) Delete(ctx context.Context, id string) error {
	return s.write(ctx, id, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `DELETE FROM session_snapshots WHERE session_id = $1`, id)
		return err
	})
}
