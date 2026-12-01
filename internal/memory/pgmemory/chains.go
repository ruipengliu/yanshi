package pgmemory

import (
	"context"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"yanshi/internal/memory"
	"yanshi/internal/pg"
)

// withUserLock 让同一 EndUser 的换链与清除串行。先加锁，再用下一条 SQL 取得当前已提交的链。
func (s Store) withUserLock(ctx context.Context, user string, fn func(pgx.Tx) error) error {
	return pg.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		if err := lockUsers(ctx, tx, user); err != nil {
			return err
		}
		if _, joined, err := pg.Tx(ctx, s.Pool); err != nil {
			return err
		} else if joined {
			// 替换失败时只回滚该操作，外层事务仍可继续。
			return pgx.BeginFunc(ctx, tx, fn)
		}
		return fn(tx)
	})
}

// lockUsers 按 EndUser 取事务级咨询锁。锁键只取 EndUser，不随搜索路径变化；多个用户按字典序加锁，避免相互等待成环。
func lockUsers(ctx context.Context, tx pgx.Tx, users ...string) error {
	users = slices.Clone(users)
	slices.Sort(users)
	users = slices.Compact(users)
	for _, user := range users {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('memory:' || $1, 0))`, user); err != nil {
			return err
		}
	}
	return nil
}

func (s Store) ForgetChain(ctx context.Context, line, user, id string) error {
	n, err := s.deleteRelated(ctx, line, user, true, `id = $3`, id)
	if err == nil && n == 0 {
		return memory.ErrNotFound
	}
	return err
}

func (s Store) EraseCategory(ctx context.Context, line, user string, category memory.Category) (int, error) {
	return s.deleteRelated(ctx, line, user, true, `category = $3`, string(category))
}

func (s Store) Purge(ctx context.Context, line, user string, supersededBefore, expiredBefore time.Time) error {
	_, err := s.deleteRelated(ctx, line, user, false,
		`((superseded_by <> '' AND superseded_at < $3) OR valid_until < $4)`, supersededBefore, expiredBefore)
	return err
}

// deleteRelated 用 UNION 去重，遇到分叉或旧数据成环仍能遍历。保留期清扫只沿失效前驱扩展。
func (s Store) deleteRelated(ctx context.Context, line, user string, successors bool, root string, args ...any) (int, error) {
	link := `m.superseded_by <> '' AND m.superseded_by = d.id`
	if successors {
		link += ` OR (d.superseded_by <> '' AND m.id = d.superseded_by)`
	}
	var n int
	err := s.withUserLock(ctx, user, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `WITH RECURSIVE doomed AS (
			SELECT id, superseded_by FROM memories WHERE business_line = $1 AND end_user = $2 AND `+root+`
			UNION
			SELECT m.id, m.superseded_by FROM memories m JOIN doomed d ON (`+link+`)
			WHERE m.business_line = $1 AND m.end_user = $2
		)
		DELETE FROM memories m USING doomed d WHERE m.business_line = $1 AND m.end_user = $2 AND m.id = d.id`,
			append([]any{line, user}, args...)...)
		n = int(tag.RowsAffected())
		return err
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}
