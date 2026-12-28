// Package pgmodelstream 实现按 Session 分片的模型流控制记录。
package pgmodelstream

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
)

type Store struct {
	Pool     *pgxpool.Pool
	Notifier *pg.Notifier
	// 测试可以用虚拟时钟。生产以数据库时钟裁决存活期，避免网关间时钟偏差改变换主时间。
	Clock clock.Clock
}

var _ modelstream.Store = Store{}

const columns = `session_id, stream_key, exec_id, exec_epoch::text, generation::text,
	owner, owner_epoch, lease_until, cancel_id, cancel_at, cancel_reason, status, terminal_evidence, pending_usage, stream_kind`
const match = `session_id=$1 AND stream_key=$2 AND exec_id=$3 AND exec_epoch=$4::text::numeric AND generation=$5::text::numeric`

func keyArgs(k modelstream.Key) []any {
	return []any{k.SessionID, k.Key, k.ExecID, strconv.FormatUint(k.Epoch, 10), strconv.FormatUint(k.Generation, 10)}
}

func scan(row pgx.Row) (modelstream.Record, error) {
	var r modelstream.Record
	var epoch, generation string
	var cancelled *time.Time
	var pending []byte
	err := row.Scan(&r.SessionID, &r.Key.Key, &r.ExecID, &epoch, &generation,
		&r.Owner, &r.OwnerEpoch, &r.LeaseUntil, &r.Cancel.ID, &cancelled, &r.Cancel.Reason, &r.Status, &r.Evidence, &pending, &r.Kind)
	if err != nil {
		return r, err
	}
	if cancelled != nil {
		r.Cancel.At = *cancelled
	}
	r.Epoch, err = strconv.ParseUint(epoch, 10, 64)
	if err != nil {
		return r, err
	}
	r.Generation, err = strconv.ParseUint(generation, 10, 64)
	if err == nil && pending != nil {
		err = json.Unmarshal(pending, &r.Usage)
	}
	return r, err
}

func (s Store) Get(ctx context.Context, key modelstream.Key) (modelstream.Record, error) {
	r, err := scan(s.Pool.QueryRow(ctx, `SELECT `+columns+` FROM model_streams WHERE `+match, keyArgs(key)...))
	if errors.Is(err, pgx.ErrNoRows) {
		return r, modelstream.ErrMissing
	}
	return r, err
}

func (s Store) Update(ctx context.Context, key modelstream.Key, change modelstream.Change) (r modelstream.Record, err error) {
	err = pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		// 与删除清扫串行。拿锁后用新语句复查墓碑，即使进程在准入后复查前崩溃也不会留下迟到行。
		if err := pg.LockSession(ctx, s.Pool, tx, key.SessionID); err != nil {
			return err
		}
		args := keyArgs(key)
		old, err := scan(tx.QueryRow(ctx, `SELECT `+columns+` FROM model_streams WHERE `+match, args...))
		missing := errors.Is(err, pgx.ErrNoRows)
		if err != nil && !missing {
			return err
		}
		var now time.Time
		if s.Clock != nil {
			now = s.Clock.Now()
		} else if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
			return err
		}
		next, changed, err := change(old, now)
		r = next
		if err != nil || !changed {
			return err
		}
		var cancelAt *time.Time
		if !r.Cancel.At.IsZero() {
			cancelAt = &r.Cancel.At
		}
		var pending []byte
		if r.Usage != nil {
			pending, err = json.Marshal(r.Usage)
			if err != nil {
				return err
			}
		}
		args = append(args, r.Owner, r.OwnerEpoch, r.LeaseUntil, r.Cancel.ID, cancelAt, r.Cancel.Reason, r.Status, r.Evidence, pending)
		if missing {
			tag, err := tx.Exec(ctx, `INSERT INTO model_streams
				(session_id, stream_key, exec_id, exec_epoch, generation, owner, owner_epoch, lease_until, cancel_id,
				 cancel_at, cancel_reason, status, terminal_evidence, pending_usage, stream_kind)
				SELECT $1, $2, $3, $4::text::numeric, $5::text::numeric, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15
				WHERE NOT EXISTS (SELECT 1 FROM session_tombstones WHERE session_id=$1)`, append(args, r.Kind)...)
			if err == nil && tag.RowsAffected() == 0 {
				return modelstream.ErrDeleted
			}
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE model_streams SET owner=$6, owner_epoch=$7, lease_until=$8, cancel_id=$9,
			cancel_at=$10, cancel_reason=$11, status=$12, terminal_evidence=$13, pending_usage=$14 WHERE `+match, args...)
		if err == nil && (old.Cancel.ID != r.Cancel.ID || old.OwnerEpoch != r.OwnerEpoch) {
			return s.notify(ctx, tx, key.SessionID)
		}
		return err
	})
	return r, err
}

func (s Store) Due(ctx context.Context, limit int) ([]modelstream.Record, error) {
	if limit <= 0 {
		return nil, nil
	}
	var now *time.Time
	if s.Clock != nil {
		t := s.Clock.Now()
		now = &t
	}
	const order = ` AND NOT EXISTS (SELECT FROM slot_fences f WHERE f.slot=yanshi_session_slot(session_id) AND f.state='fenced')
        ORDER BY lease_until, session_id COLLATE "C", stream_key COLLATE "C", exec_id COLLATE "C", exec_epoch, generation LIMIT $2`
	// 两类候选分别限批，持续失败的计量回执不能挤占到期封代。
	rows, err := s.Pool.Query(ctx, `SELECT `+columns+` FROM (
		(SELECT * FROM model_streams WHERE status='active' AND lease_until<=COALESCE($1, statement_timestamp())`+order+`)
		UNION ALL
		(SELECT * FROM model_streams WHERE pending_usage IS NOT NULL`+order+`)
	) AS due`, now, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (modelstream.Record, error) { return scan(row) })
}

func (s Store) DeleteSession(ctx context.Context, sid string) error {
	return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		if err := pg.LockSession(ctx, s.Pool, tx, sid); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `DELETE FROM model_streams WHERE session_id=$1`, sid)
		if err == nil && tag.RowsAffected() > 0 {
			return s.notify(ctx, tx, sid)
		}
		return err
	})
}

func (s Store) HasSession(ctx context.Context, sid string) (bool, error) {
	var found bool
	err := s.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM model_streams WHERE session_id=$1)`, sid).Scan(&found)
	return found, err
}

func (s Store) Subscribe(_ context.Context, sid string) (<-chan struct{}, func()) {
	if s.Notifier == nil {
		return nil, func() {}
	}
	return s.Notifier.Subscribe(pg.TopicModelStreams, sid)
}

func (s Store) notify(ctx context.Context, tx pgx.Tx, sid string) error {
	if s.Notifier == nil {
		return nil
	}
	// 提交后才投递，订阅者醒来即可读取取消记录。
	_, err := tx.Exec(ctx, `SELECT pg_notify($1, $2)`, s.Notifier.Channel(pg.TopicModelStreams, sid), sid)
	return err
}

func (s Store) PruneSettled(ctx context.Context, ephemeralBefore, generationBefore time.Time, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	tag, err := s.Pool.Exec(ctx, `DELETE FROM model_streams WHERE ctid IN (
		SELECT ctid FROM model_streams
		WHERE status <> 'active' AND pending_usage IS NULL
		  AND ((generation = 0 AND lease_until < $1) OR lease_until < $2)
		  AND NOT EXISTS (SELECT 1 FROM slot_fences f WHERE f.slot = yanshi_session_slot(session_id) AND f.state = 'fenced')
		LIMIT $3
	)`, ephemeralBefore, generationBefore, limit)
	if err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}
