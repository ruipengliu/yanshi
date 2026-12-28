// Package pglifecycle 是 lifecycle.Index 与 lifecycle.Deletions 的 PostgreSQL 实现。
package pglifecycle

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/pgoutbox"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

type Index struct {
	Pool   *pgxpool.Pool
	Select pg.PoolSelector
}

var _ lifecycle.Index = Index{}

func (x Index) Put(ctx context.Context, s *lifecycle.Session) (bool, error) {
	var deadline *time.Time
	if !s.DeleteAt.IsZero() {
		deadline = &s.DeleteAt
	}
	var nextDue *time.Time
	if !s.NextDue.IsZero() {
		nextDue = &s.NextDue
	}
	tag, err := x.Pool.Exec(ctx, `
		INSERT INTO sessions (session_id, business_line, end_user, target_id, created_at, last_input_at, delete_at, next_due, hidden_from_list)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) ON CONFLICT (session_id) DO NOTHING`,
		s.ID, s.BusinessLine, s.EndUser, s.TargetID, s.CreatedAt, s.LastInputAt, deadline, nextDue, s.HiddenFromList)
	return tag.RowsAffected() == 1, err
}

func (x Index) Touch(ctx context.Context, endUser, id string, at time.Time) error {
	_, err := x.Pool.Exec(ctx, `UPDATE sessions SET last_input_at = $2 WHERE end_user = $3 AND session_id = $1 AND last_input_at < $2`, id, at, endUser)
	return err
}

func (x Index) SetNextDue(ctx context.Context, endUser, id string, at time.Time) error {
	var due *time.Time
	if !at.IsZero() {
		due = &at
	}
	_, err := x.Pool.Exec(ctx, `UPDATE sessions SET next_due = $2 WHERE end_user = $3 AND session_id = $1`, id, due, endUser)
	return err
}

func (x Index) ScheduledAfter(ctx context.Context, businessLine, afterID string, limit int) ([]string, error) {
	return x.ids(ctx, `SELECT session_id FROM sessions WHERE business_line = $1 AND session_id > $2
		AND closed_at IS NULL AND next_due IS NOT NULL
		AND NOT EXISTS (SELECT 1 FROM slot_fences f WHERE f.slot = yanshi_user_slot(end_user) AND f.state = 'fenced')
		ORDER BY session_id LIMIT $3`, businessLine, afterID, limit)
}

func (x Index) MarkClosed(ctx context.Context, endUser, id string, at time.Time) error {
	_, err := x.Pool.Exec(ctx, `UPDATE sessions SET closed_at = $2 WHERE end_user = $3 AND session_id = $1 AND closed_at IS NULL`, id, at, endUser)
	return err
}

const columns = `session_id, business_line, end_user, target_id, created_at, last_input_at, closed_at, delete_at, next_due, hidden_from_list`

func scan(row pgx.CollectableRow) (*lifecycle.Session, error) {
	s := &lifecycle.Session{}
	var closed, deadline, nextDue *time.Time
	if err := row.Scan(&s.ID, &s.BusinessLine, &s.EndUser, &s.TargetID, &s.CreatedAt, &s.LastInputAt, &closed, &deadline, &nextDue, &s.HiddenFromList); err != nil {
		return nil, err
	}
	s.CreatedAt, s.LastInputAt = s.CreatedAt.UTC(), s.LastInputAt.UTC()
	if closed != nil {
		s.ClosedAt = closed.UTC()
	}
	if deadline != nil {
		s.DeleteAt = deadline.UTC()
	}
	if nextDue != nil {
		s.NextDue = nextDue.UTC()
	}
	return s, nil
}

func (x Index) Get(ctx context.Context, endUser, id string) (*lifecycle.Session, error) {
	slot := pg.UserSlotArg(endUser)
	if slot < 0 {
		rows, err := x.Pool.Query(ctx, `SELECT `+columns+` FROM sessions WHERE end_user = $2 AND session_id = $1`, id, endUser)
		if err != nil {
			return nil, err
		}
		s, err := pgx.CollectExactlyOneRow(rows, scan)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, lifecycle.ErrNotFound
		}
		return s, err
	}
	var batch pgx.Batch
	var fenced bool
	var s *lifecycle.Session
	var scanErr error
	batch.Queue(`SELECT NOT EXISTS (SELECT 1 FROM slot_fences WHERE slot = $1 AND state <> 'fenced')`, slot).QueryRow(func(row pgx.Row) error {
		return row.Scan(&fenced)
	})
	batch.Queue(`SELECT `+columns+` FROM sessions WHERE end_user = $2 AND session_id = $1`, id, endUser).Query(func(rows pgx.Rows) error {
		s, scanErr = pgx.CollectExactlyOneRow(rows, scan)
		if errors.Is(scanErr, pgx.ErrNoRows) {
			scanErr = lifecycle.ErrNotFound
			return nil
		}
		return scanErr
	})
	if err := x.Pool.SendBatch(ctx, &batch).Close(); err != nil {
		return nil, err
	}
	if fenced {
		return nil, shard.ErrSlotFenced
	}
	return s, scanErr
}

func (x Index) List(ctx context.Context, businessLine, endUser, cursor string, limit int) ([]*lifecycle.Session, string, error) {
	q := `SELECT ` + columns + ` FROM sessions WHERE business_line = $1 AND ($2 = '' OR end_user = $2) AND NOT hidden_from_list
		AND NOT EXISTS (SELECT 1 FROM slot_fences f WHERE f.slot = yanshi_user_slot(end_user) AND f.state = 'fenced')`
	args := []any{businessLine, endUser, limit + 1}
	if cursor != "" {
		t, id, err := lifecycle.DecodeCursor(cursor)
		if err != nil {
			return nil, "", err
		}
		q += ` AND (last_input_at, session_id) < ($4, $5)`
		args = append(args, t, id)
	}
	rows, err := x.Pool.Query(ctx, q+` ORDER BY last_input_at DESC, session_id DESC LIMIT $3`, args...)
	if err != nil {
		return nil, "", err
	}
	page, err := pgx.CollectRows(rows, scan)
	if err != nil {
		return nil, "", err
	}
	if len(page) == 0 && endUser != "" {
		if err := pg.CheckUserSlotFence(ctx, x.Pool, endUser); err != nil {
			return nil, "", err
		}
	}
	if len(page) <= limit {
		return page, "", nil
	}
	return page[:limit], lifecycle.EncodeCursor(page[limit-1]), nil
}

func (x Index) ListStable(ctx context.Context, businessLine, endUser, cursor string, limit int) ([]*lifecycle.Session, string, error) {
	return x.listStableFiltered(ctx, businessLine, endUser, cursor, limit, false)
}

func (x Index) ListStableVisible(ctx context.Context, businessLine, endUser, cursor string, limit int) ([]*lifecycle.Session, string, error) {
	return x.listStableFiltered(ctx, businessLine, endUser, cursor, limit, true)
}

func (x Index) listStableFiltered(ctx context.Context, businessLine, endUser, cursor string, limit int, excludeHidden bool) ([]*lifecycle.Session, string, error) {
	if businessLine == "" || endUser == "" || limit < 1 || limit > 200 {
		return nil, "", errors.New("lifecycle: invalid stable list scope or limit")
	}
	q := `SELECT ` + columns + ` FROM sessions WHERE business_line=$1 AND end_user=$2 AND session_id COLLATE "C">$3
		AND NOT EXISTS (SELECT 1 FROM slot_fences f WHERE f.slot = yanshi_user_slot(end_user) AND f.state = 'fenced')`
	if excludeHidden {
		q += ` AND NOT hidden_from_list`
	}
	q += ` ORDER BY session_id COLLATE "C" LIMIT $4`
	rows, err := x.Pool.Query(ctx, q, businessLine, endUser, cursor, limit+1)
	if err != nil {
		return nil, "", err
	}
	page, err := pgx.CollectRows(rows, scan)
	if err != nil {
		return nil, "", err
	}
	if len(page) == 0 {
		if err := pg.CheckUserSlotFence(ctx, x.Pool, endUser); err != nil {
			return nil, "", err
		}
	}
	if len(page) <= limit {
		return page, "", nil
	}
	return page[:limit], page[limit-1].ID, nil
}

func (x Index) ids(ctx context.Context, q string, args ...any) ([]string, error) {
	rows, err := x.Pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func (x Index) IDsOf(ctx context.Context, businessLine, endUser string) ([]string, error) {
	// 与内存实现同序：调用方按此顺序逐个删除，顺序不定会让同一输入产生不同的日志（模拟测试的差分）。
	ids, err := x.ids(ctx, `SELECT session_id FROM sessions WHERE business_line = $1 AND end_user = $2
		AND NOT EXISTS (SELECT 1 FROM slot_fences f WHERE f.slot = yanshi_user_slot(end_user) AND f.state = 'fenced')
		ORDER BY last_input_at DESC, session_id DESC`, businessLine, endUser)
	if err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		if err := pg.CheckUserSlotFence(ctx, x.Pool, endUser); err != nil {
			return nil, err
		}
	}
	return ids, nil
}

// 按执行目标筛选：只含某个名称时走 (business_line, target_id, …) 的索引，排除若干名称时走业务线的索引。
const agentMatch = `($3 = '' AND NOT (target_id = ANY($4)) OR target_id = $3)`

func (x Index) IdleBefore(ctx context.Context, businessLine string, agents lifecycle.AgentFilter, t time.Time, limit int) ([]string, error) {
	return x.ids(ctx, `SELECT session_id FROM sessions WHERE business_line = $1 AND `+agentMatch+` AND closed_at IS NULL AND next_due IS NULL
		AND last_input_at < $2 AND session_id > $6
		AND NOT EXISTS (SELECT 1 FROM slot_fences f WHERE f.slot = yanshi_user_slot(end_user) AND f.state = 'fenced')
		ORDER BY session_id LIMIT $5`, businessLine, t, agents.Only, except(agents), limit, lifecycle.ScanAfter(ctx))
}

func (x Index) ClosedBefore(ctx context.Context, businessLine string, agents lifecycle.AgentFilter, t time.Time, limit int) ([]string, error) {
	return x.ids(ctx, `SELECT session_id FROM sessions WHERE business_line = $1 AND `+agentMatch+` AND closed_at < $2 AND session_id > $6
		AND NOT EXISTS (SELECT 1 FROM slot_fences f WHERE f.slot = yanshi_user_slot(end_user) AND f.state = 'fenced')
		ORDER BY session_id LIMIT $5`, businessLine, t, agents.Only, except(agents), limit, lifecycle.ScanAfter(ctx))
}

// except 返回要排除的名称；不能是 nil：ANY(NULL) 为 NULL，NOT 之后仍为 NULL，会排除全部。
func except(f lifecycle.AgentFilter) []string {
	if f.Except == nil {
		return []string{}
	}
	return f.Except
}

func (x Index) Delete(ctx context.Context, endUser, id string) error {
	_, err := x.Pool.Exec(ctx, `DELETE FROM sessions WHERE end_user = $2 AND session_id = $1`, id, endUser)
	return err
}

func (x Index) LookupSession(ctx context.Context, id string) (*lifecycle.Session, error) {
	pool, err := pg.SelectPool(x.Select, x.Pool, shard.Target{Kind: shard.SessionIndex, Key: id})
	if err != nil {
		return nil, err
	}
	slot := pg.SessionSlotArg(id)
	if slot < 0 {
		rows, err := pool.Query(ctx, `SELECT `+columns+` FROM sessions WHERE session_id = $1`, id)
		if err != nil {
			return nil, err
		}
		s, err := pgx.CollectExactlyOneRow(rows, scan)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, lifecycle.ErrNotFound
		}
		return s, err
	}
	var batch pgx.Batch
	var fenced bool
	var s *lifecycle.Session
	var scanErr error
	batch.Queue(`SELECT NOT EXISTS (SELECT 1 FROM slot_fences WHERE slot = $1 AND state <> 'fenced')`, slot).QueryRow(func(row pgx.Row) error {
		return row.Scan(&fenced)
	})
	batch.Queue(`SELECT `+columns+` FROM sessions WHERE session_id = $1`, id).Query(func(rows pgx.Rows) error {
		s, scanErr = pgx.CollectExactlyOneRow(rows, scan)
		if errors.Is(scanErr, pgx.ErrNoRows) {
			scanErr = lifecycle.ErrNotFound
			return nil
		}
		return scanErr
	})
	if err := pool.SendBatch(ctx, &batch).Close(); err != nil {
		return nil, err
	}
	if fenced {
		return nil, shard.ErrSlotFenced
	}
	return s, scanErr
}

type Deletions struct {
	Pool *pgxpool.Pool
	// Notifier 非 nil 时，WaitDeleted 等删除记录写入时的通知，只以很长的间隔查询兜底。
	Notifier *pg.Notifier
}

var (
	_ lifecycle.Deletions = Deletions{}
	_ lifecycle.Watcher   = Deletions{}
)

func (d Deletions) ConfirmCreationReplay(ctx context.Context, id string) error {
	return pg.BeginSessionTx(ctx, d.Pool, id, func(ctx context.Context, tx pgx.Tx) error {
		var gone bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM session_tombstones WHERE session_id=$1)`, id).Scan(&gone); err != nil {
			return err
		}
		if gone {
			return lifecycle.ErrGone
		}
		_, err := tx.Exec(ctx, `INSERT INTO session_creation_replays(session_id) VALUES($1) ON CONFLICT DO NOTHING`, id)
		return err
	})
}

func (d Deletions) WithdrawCreation(ctx context.Context, t *lifecycle.Tombstone) (bool, error) {
	return d.mark(ctx, t, true)
}

func (d Deletions) Mark(ctx context.Context, t *lifecycle.Tombstone) (bool, error) {
	return d.mark(ctx, t, false)
}

func (d Deletions) mark(ctx context.Context, t *lifecycle.Tombstone, creationOnly bool) (bool, error) {
	var marked bool
	err := pg.BeginSessionTx(ctx, d.Pool, t.SessionID, func(ctx context.Context, tx pgx.Tx) error {
		// 加锁后的新快照才能看见等待期间完成的重放或新写入。
		if creationOnly {
			var confirmed bool
			err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM session_creation_replays WHERE session_id=$1)
				OR EXISTS(SELECT FROM events WHERE session_id=$1 AND seq>1)`, t.SessionID).Scan(&confirmed)
			if err != nil || confirmed {
				return err
			}
		}
		var req *string
		if t.RequestID != "" {
			req = &t.RequestID
		}
		// 删除信封只在首次 Mark 产生，与删除记录、通知一起提交或回滚。
		err := tx.QueryRow(ctx, `
			WITH ins AS (
				INSERT INTO session_tombstones (session_id, business_line, reason, request_id, requested_at)
				VALUES ($1, $2, $3, $4, $5) ON CONFLICT (session_id) DO NOTHING
				RETURNING 1)
			SELECT pg_notify($6, $1) FROM ins`,
			t.SessionID, t.BusinessLine, t.Reason, req, t.RequestedAt, d.Notifier.Channel(pg.TopicDeletions, t.SessionID)).Scan(nil)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM session_creation_replays WHERE session_id=$1`, t.SessionID); err != nil {
			return err
		}
		marked = true
		return pgoutbox.Insert(ctx, tx, []outbox.Envelope{outbox.Deleted(t.BusinessLine, t.SessionID, t.Reason, t.RequestID)}, d.Notifier)
	})
	return marked && err == nil, err
}

// noNotifierPoll 是没有 Notifier 时等待删除的轮询间隔。有 Notifier 时靠通知，兜底由 Notifier 的校准统一限速。
const noNotifierPoll = 15 * time.Second

func (d Deletions) WaitDeleted(ctx context.Context, sessionID string) error {
	check := func(ctx context.Context) (bool, error) { return lifecycle.Deleted(ctx, d, sessionID) }
	if d.Notifier != nil {
		return d.Notifier.WaitFor(ctx, pg.TopicDeletions, sessionID, check)
	}
	t := time.NewTicker(noNotifierPoll)
	defer t.Stop()
	for {
		if done, err := check(ctx); err != nil || done {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
}

func (d Deletions) Get(ctx context.Context, id string) (*lifecycle.Tombstone, error) {
	tx, joined, err := pg.Tx(ctx, d.Pool)
	if err != nil {
		return nil, err
	}
	query := d.Pool.QueryRow
	sendBatch := d.Pool.SendBatch
	if joined {
		query = tx.QueryRow
		sendBatch = tx.SendBatch
	}
	slot := pg.SessionSlotArg(id)
	t := &lifecycle.Tombstone{SessionID: id}
	var req *string
	var done *time.Time
	if slot < 0 {
		err = query(ctx, `SELECT business_line, reason, request_id, requested_at, completed_at
			FROM session_tombstones WHERE session_id = $1`, id).Scan(&t.BusinessLine, &t.Reason, &req, &t.RequestedAt, &done)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, lifecycle.ErrNotFound
		}
		if err != nil {
			return nil, err
		}
	} else {
		var batch pgx.Batch
		var fenced bool
		var scanErr error
		batch.Queue(`SELECT NOT EXISTS (SELECT 1 FROM slot_fences WHERE slot = $1 AND state <> 'fenced')`, slot).QueryRow(func(row pgx.Row) error {
			return row.Scan(&fenced)
		})
		batch.Queue(`SELECT business_line, reason, request_id, requested_at, completed_at
			FROM session_tombstones WHERE session_id = $1`, id).QueryRow(func(row pgx.Row) error {
			err := row.Scan(&t.BusinessLine, &t.Reason, &req, &t.RequestedAt, &done)
			if errors.Is(err, pgx.ErrNoRows) {
				scanErr = lifecycle.ErrNotFound
				return nil
			}
			scanErr = err
			return err
		})
		if err := sendBatch(ctx, &batch).Close(); err != nil {
			return nil, err
		}
		if fenced {
			return nil, shard.ErrSlotFenced
		}
		if scanErr != nil {
			return nil, scanErr
		}
	}
	t.RequestedAt = t.RequestedAt.UTC()
	if req != nil {
		t.RequestID = *req
	}
	if done != nil {
		t.CompletedAt = done.UTC()
	}
	return t, nil
}

func (d Deletions) Complete(ctx context.Context, id string, at time.Time) error {
	_, err := d.Pool.Exec(ctx, `UPDATE session_tombstones SET completed_at = $2 WHERE session_id = $1 AND completed_at IS NULL`, id, at)
	return err
}

func (d Deletions) Pending(ctx context.Context, limit int) ([]string, error) {
	rows, err := d.Pool.Query(ctx, `SELECT session_id FROM session_tombstones
		WHERE completed_at IS NULL AND session_id > $2
		AND NOT EXISTS (SELECT 1 FROM slot_fences f WHERE f.slot = yanshi_session_slot(session_id) AND f.state = 'fenced')
		ORDER BY session_id LIMIT $1`, limit, lifecycle.ScanAfter(ctx))
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func (d Deletions) CreateRequest(ctx context.Context, r *lifecycle.Request) error {
	_, err := d.Pool.Exec(ctx, `INSERT INTO deletion_requests (request_id, business_line, created_at) VALUES ($1, $2, $3)
		ON CONFLICT (request_id) DO NOTHING`, r.ID, r.BusinessLine, r.CreatedAt)
	return err
}

func (d Deletions) Request(ctx context.Context, id string) (*lifecycle.Request, error) {
	r, err := d.RequestInfo(ctx, id)
	if err != nil {
		return nil, err
	}
	r.Sessions, r.Completed, err = d.CountRequest(ctx, id)
	return r, err
}

func (d Deletions) RequestInfo(ctx context.Context, id string) (*lifecycle.Request, error) {
	r := &lifecycle.Request{ID: id}
	err := d.Pool.QueryRow(ctx, `SELECT business_line, created_at FROM deletion_requests WHERE request_id = $1`, id).Scan(&r.BusinessLine, &r.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, lifecycle.ErrNotFound
	}
	r.CreatedAt = r.CreatedAt.UTC()
	return r, err
}

func (d Deletions) CountRequest(ctx context.Context, id string) (int, int, error) {
	var total, completed int
	err := d.Pool.QueryRow(ctx, `SELECT count(*), count(completed_at) FROM session_tombstones WHERE request_id = $1`, id).Scan(&total, &completed)
	return total, completed, err
}

func (x Index) DueBefore(ctx context.Context, businessLine string, t time.Time, limit int) ([]string, error) {
	return x.ids(ctx, `SELECT session_id FROM sessions WHERE ($1 = '' OR business_line = $1) AND delete_at < $2 AND session_id > $4
		AND NOT EXISTS (SELECT 1 FROM slot_fences f WHERE f.slot = yanshi_user_slot(end_user) AND f.state = 'fenced')
		ORDER BY session_id LIMIT $3`, businessLine, t, limit, lifecycle.ScanAfter(ctx))
}
