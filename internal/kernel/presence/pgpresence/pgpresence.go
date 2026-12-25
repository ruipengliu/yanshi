// Package pgpresence 是 presence.Store 的 PostgreSQL 实现：多进程共享在场记录，
// 变化时以 NOTIFY 唤醒各进程的等待者（变化频率按用户操作计，远低于 token 增量）。
package pgpresence

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/kernel/presence"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
)

type Store struct {
	Pool     *pgxpool.Pool
	Notifier *pg.Notifier
}

var _ presence.Store = Store{}

func (s Store) notify(ctx context.Context, tx pgx.Tx, sid string) error {
	_, err := tx.Exec(ctx, `SELECT pg_notify($1, $2)`, s.Notifier.Channel(pg.TopicPresence, sid), sid)
	return err
}

func nullTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t
}

func (s Store) Put(ctx context.Context, e *presence.Entry) error {
	return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		// 写入前读出旧行（加锁），比较显示内容决定是否递增版本。
		var old presence.Entry
		var typing *time.Time
		err := tx.QueryRow(ctx, `
			SELECT device_id, label, kind, focused, typing_until FROM presence
			WHERE session_id = $1 AND conn_id = $2 FOR UPDATE`, e.SessionID, e.ConnID).
			Scan(&old.DeviceID, &old.Label, &old.Kind, &old.Focused, &typing)
		existed := err == nil
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if typing != nil {
			old.TypingUntil = *typing
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO presence (session_id, conn_id, device_id, label, kind, focused, typing_until, expires_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
			ON CONFLICT (session_id, conn_id) DO UPDATE SET device_id = $3, label = $4, kind = $5, focused = $6,
				typing_until = $7, expires_at = $8`,
			e.SessionID, e.ConnID, e.DeviceID, e.Label, e.Kind, e.Focused, nullTime(e.TypingUntil), e.Expires); err != nil {
			return err
		}
		oldVisible := existed && old.Kind != presence.KindCall
		newVisible := e.Kind != presence.KindCall
		if oldVisible != newVisible || oldVisible && !sameVisible(&old, e) {
			if _, err := tx.Exec(ctx, `
				INSERT INTO presence_versions (session_id, version) VALUES ($1, 1)
				ON CONFLICT (session_id) DO UPDATE SET version = presence_versions.version + 1`, e.SessionID); err != nil {
				return err
			}
			return s.notify(ctx, tx, e.SessionID)
		}
		return nil
	})
}

func sameVisible(a, b *presence.Entry) bool {
	// 数据库时间精度为微秒，比较前对齐。
	return a.DeviceID == b.DeviceID && a.Label == b.Label && a.Kind == b.Kind && a.Focused == b.Focused &&
		a.TypingUntil.Truncate(time.Microsecond).Equal(b.TypingUntil.Truncate(time.Microsecond))
}

func (s Store) Touch(ctx context.Context, sessionID, connID string, expires time.Time) error {
	_, err := s.Pool.Exec(ctx, `UPDATE presence SET expires_at = $3 WHERE session_id = $1 AND conn_id = $2 AND kind <> $4`, sessionID, connID, expires, presence.KindCall)
	return err
}

func (s Store) Remove(ctx context.Context, sessionID, connID string) error {
	return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		var kind string
		err := tx.QueryRow(ctx, `DELETE FROM presence WHERE session_id = $1 AND conn_id = $2 RETURNING kind`, sessionID, connID).Scan(&kind)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil || kind == presence.KindCall {
			return err
		}
		// 清扫可能已经删掉版本；迟到断线只能更新仍存在的版本。
		if _, err := tx.Exec(ctx, `UPDATE presence_versions SET version = version + 1 WHERE session_id = $1`, sessionID); err != nil {
			return err
		}
		return s.notify(ctx, tx, sessionID)
	})
}

func version(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, sid string) (uint64, error) {
	var v int64
	err := q.QueryRow(ctx, `SELECT coalesce((SELECT version FROM presence_versions WHERE session_id = $1), 0)`, sid).Scan(&v)
	if err != nil {
		return 0, err
	}
	if v < 0 {
		return 0, fmt.Errorf("pgpresence: negative version")
	}
	return uint64(v), nil
}

func (s Store) List(ctx context.Context, sessionID string, now time.Time) ([]*presence.Entry, uint64, error) {
	var out []*presence.Entry
	var v uint64
	// 可重复读事务保证记录与版本号来自同一快照。
	err := pgx.BeginTxFunc(ctx, s.Pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		var err error
		if v, err = version(ctx, tx, sessionID); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `
			SELECT conn_id, device_id, label, kind, focused, typing_until, expires_at FROM presence
			WHERE session_id = $1 AND expires_at > $2 ORDER BY conn_id`, sessionID, now)
		if err != nil {
			return err
		}
		out, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (*presence.Entry, error) {
			e := &presence.Entry{SessionID: sessionID}
			var typing *time.Time
			if err := r.Scan(&e.ConnID, &e.DeviceID, &e.Label, &e.Kind, &e.Focused, &typing, &e.Expires); err != nil {
				return nil, err
			}
			if typing != nil {
				e.TypingUntil = *typing
			}
			return e, nil
		})
		return err
	})
	return out, v, err
}

func (s Store) Wait(ctx context.Context, sessionID string, v uint64) error {
	return s.Notifier.WaitForNotification(ctx, pg.TopicPresence, sessionID, func(ctx context.Context) (bool, error) {
		cur, err := version(ctx, s.Pool, sessionID)
		return cur != v, err
	})
}

func (s Store) DeleteSession(ctx context.Context, sessionID string) error {
	return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `DELETE FROM presence WHERE session_id = $1`, sessionID); err != nil {
			return err
		}
		// 先通知等待者，再删除版本号：Session 已删除，不会再有新的记录。
		if err := s.notify(ctx, tx, sessionID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `DELETE FROM presence_versions WHERE session_id = $1`, sessionID)
		return err
	})
}

func (s Store) Prune(ctx context.Context, before time.Time) error {
	rows, err := s.Pool.Query(ctx, `SELECT DISTINCT session_id FROM presence WHERE expires_at <= $1 AND kind <> $2 ORDER BY session_id`, before, presence.KindCall)
	if err != nil {
		return err
	}
	sessions, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	// 离线扫描只取键，删除逐 Session；并发续期的记录不被旧候选误删。
	for _, sid := range sessions {
		if _, err := s.Pool.Exec(ctx, `DELETE FROM presence WHERE session_id = $1 AND expires_at <= $2 AND kind <> $3`, sid, before, presence.KindCall); err != nil {
			return err
		}
	}
	return nil
}

// HasSession 报告是否还有连接记录，含已过期但尚未清理的记录。
func (s Store) HasSession(ctx context.Context, sessionID string) (bool, error) {
	var has bool
	err := s.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM presence WHERE session_id = $1)`, sessionID).Scan(&has)
	return has, err
}

// HasSessionData 检查实际库中的在场正文与版本，供删除不变量检查。
func (s Store) HasSessionData(ctx context.Context, sessionID string) (bool, error) {
	var has bool
	err := s.Pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM presence WHERE session_id = $1)
		    OR EXISTS (SELECT 1 FROM presence_versions WHERE session_id = $1)`, sessionID).Scan(&has)
	return has, err
}

func (s Store) RenewCall(ctx context.Context, sid, stream string, now time.Time) (bool, error) {
	tag, err := s.Pool.Exec(ctx, `UPDATE presence SET expires_at = $5
		WHERE session_id = $1 AND conn_id = $2 AND kind = $3 AND expires_at > $4 AND expires_at <> $6`,
		sid, stream, presence.KindCall, now, now.Add(presence.TTL), time.Unix(0, 0))
	return tag.RowsAffected() != 0, err
}

func (s Store) ExpiredCalls(ctx context.Context, now time.Time) ([]*presence.Entry, error) {
	rows, err := s.Pool.Query(ctx, `SELECT session_id, conn_id, device_id, expires_at FROM presence
		WHERE expires_at <= $1 AND kind = $2 ORDER BY session_id COLLATE "C", conn_id COLLATE "C"`, now, presence.KindCall)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (*presence.Entry, error) {
		e := &presence.Entry{Kind: presence.KindCall}
		err := r.Scan(&e.SessionID, &e.ConnID, &e.DeviceID, &e.Expires)
		return e, err
	})
}

func (s Store) LockExpiredCall(ctx context.Context, sid, stream string, now time.Time) (bool, error) {
	tag, err := s.Pool.Exec(ctx, `UPDATE presence SET expires_at = $5
		WHERE session_id = $1 AND conn_id = $2 AND kind = $3 AND expires_at <= $4`,
		sid, stream, presence.KindCall, now, time.Unix(0, 0))
	return tag.RowsAffected() != 0, err
}
