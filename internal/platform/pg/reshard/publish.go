package reshard

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/platform/pg"
)

func (t tableMeta) filter() string { return t.slotFilter(t.key.Column) }

func (t tableMeta) slotFilter(column string) string {
	fn := "session_slot"
	if t.key.Class == pg.ByEndUser {
		fn = "end_user_slot"
	}
	return fn + "(" + column + ")=ANY($1::int[])"
}

// 二进制 COPY 原样传输 numeric、bytea、jsonb 和生成列，客户端不保存主键集合。
// COPY 不接受参数，只拼接校验过的整数和 pg.Tables 登记的表名。
func stage(ctx context.Context, src *pgxpool.Pool, dst pgx.Tx, t tableMeta, slots []int) (int64, error) {
	if _, err := dst.Exec(ctx, "CREATE TEMP TABLE staged_"+t.name+" ON COMMIT DROP AS SELECT * FROM "+t.name+" WITH NO DATA"); err != nil {
		return 0, err
	}
	ids := make([]string, len(slots))
	for i, k := range slots {
		ids[i] = strconv.Itoa(k)
	}
	filter := strings.Replace(t.filter(), "$1", "ARRAY["+strings.Join(ids, ",")+"]", 1)
	conn, err := src.Acquire(ctx)
	if err != nil {
		return 0, err
	}
	defer conn.Release()
	r, w := io.Pipe()
	done := make(chan error, 1)
	go func() {
		_, err := conn.Conn().PgConn().CopyTo(ctx, w, "COPY (SELECT * FROM "+t.name+" WHERE "+filter+") TO STDOUT (FORMAT binary)")
		_ = w.CloseWithError(err)
		done <- err
	}()
	tag, err := dst.Conn().PgConn().CopyFrom(ctx, r, "COPY staged_"+t.name+" FROM STDIN (FORMAT binary)")
	_ = r.CloseWithError(err)
	readErr := <-done
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), readErr
}

func publish(ctx context.Context, src *pgxpool.Pool, tx pgx.Tx, tables []tableMeta, rep *Report, requireEmpty bool) error {
	if requireEmpty {
		if err := checkEmpty(ctx, tx, tables, rep.Slots); err != nil {
			return err
		}
	}
	for _, t := range tables {
		n, err := stage(ctx, src, tx, t, rep.Slots)
		if err != nil {
			return fmt.Errorf("stage %s: %w", t.name, err)
		}
		rep.DeltaRows[t.name] = n
	}
	// 逆拓扑删除残留，随后正拓扑写入；禁止更新属于其他槽位的冲突主键。
	for i := len(tables) - 1; i >= 0; i-- {
		t := tables[i]
		var keys []string
		for _, k := range t.pk {
			keys = append(keys, "s."+k+"=d."+k)
		}
		tag, err := tx.Exec(ctx, "DELETE FROM "+t.name+" d WHERE "+t.filter()+" AND NOT EXISTS (SELECT FROM staged_"+t.name+" s WHERE "+strings.Join(keys, " AND ")+")", rep.Slots)
		if err != nil {
			return fmt.Errorf("delete %s: %w", t.name, err)
		}
		rep.DeletedRows[t.name] = tag.RowsAffected()
	}
	for _, t := range tables {
		cols := strings.Join(t.columns, ",")
		sql := "INSERT INTO " + t.name + " (" + cols + ") SELECT " + cols + " FROM staged_" + t.name + " ON CONFLICT (" + strings.Join(t.pk, ",") + ") DO UPDATE SET (" + cols + ")=ROW(EXCLUDED." + strings.Join(t.columns, ",EXCLUDED.") + ") WHERE " + t.slotFilter(t.name+"."+t.key.Column)
		if _, err := tx.Exec(ctx, sql, rep.Slots); err != nil {
			return fmt.Errorf("merge %s: %w", t.name, err)
		}
	}
	// 逐表比较全部列（包括生成列），同主键同数量但内容不同也必须回滚。
	for _, t := range tables {
		var equal bool
		sql := "WITH actual AS (SELECT * FROM " + t.name + " WHERE " + t.filter() + ") SELECT NOT EXISTS ((TABLE actual EXCEPT ALL TABLE staged_" + t.name + ") UNION ALL (TABLE staged_" + t.name + " EXCEPT ALL TABLE actual))"
		if err := tx.QueryRow(ctx, sql, rep.Slots).Scan(&equal); err != nil {
			return fmt.Errorf("verify %s: %w", t.name, err)
		}
		if !equal {
			return fmt.Errorf("reshard: content mismatch in %s", t.name)
		}
	}
	return tx.QueryRow(ctx, "SELECT count(DISTINCT session_id) FROM staged_events").Scan(&rep.SessionsSeen)
}

func checkEmpty(ctx context.Context, db interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, tables []tableMeta, slots []int) error {
	for _, t := range tables {
		var present bool
		if err := db.QueryRow(ctx, "SELECT EXISTS(SELECT FROM "+t.name+" WHERE "+t.filter()+")", slots).Scan(&present); err != nil {
			return err
		}
		if present {
			return fmt.Errorf("destination table %s contains data for selected slots", t.name)
		}
	}
	return nil
}
