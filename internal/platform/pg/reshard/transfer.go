package reshard

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

// 表名与列名均来自内核登记表和迁移元数据。只传输命中本次槽位的记录。
func (tm tableMeta) filter() string {
	switch tm.name {
	case "usage_entries":
		return "end_user <> '~' AND yanshi_user_slot(end_user) = ANY($1::int[])"
	case "usage_hourly":
		return "end_user <> '' AND yanshi_user_slot(end_user) = ANY($1::int[])"
	}
	if tm.key.Class == pg.ByEndUser {
		return "yanshi_user_slot(" + tm.key.Column + ") = ANY($1::int[])"
	}
	return "yanshi_session_slot(" + tm.key.Column + ") = ANY($1::int[])"
}

func (tm tableMeta) stage() string { return "stage_" + tm.name }

// 流式写入仅本事务可见的临时表。保留生成列用于主键匹配，避免在 Go 堆里保留整表主键。
func (tm tableMeta) copy(ctx context.Context, src, dst pgx.Tx, slots []int) (int64, error) {
	if _, err := dst.Exec(ctx, "CREATE TEMP TABLE "+tm.stage()+" (LIKE "+tm.name+" INCLUDING GENERATED) ON COMMIT DROP"); err != nil {
		return 0, err
	}
	rows, err := src.Query(ctx, "SELECT "+strings.Join(tm.projection, ",")+" FROM "+tm.name+" WHERE "+tm.filter(), slots)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	return dst.CopyFrom(ctx, pgx.Identifier{tm.stage()}, tm.columns, pgx.CopyFromFunc(func() ([]any, error) {
		if !rows.Next() {
			return nil, rows.Err()
		}
		values, err := rows.Values()
		// pgx 把无穷时间解码成独立标记。二进制 COPY 需要带类型的值。
		for i, v := range values {
			if inf, ok := v.(pgtype.InfinityModifier); ok && rows.FieldDescriptions()[i].DataTypeOID == pgtype.TimestamptzOID {
				values[i] = pgtype.Timestamptz{InfinityModifier: inf, Valid: true}
			}
		}
		return values, err
	}))
}

func (tm tableMeta) match() string {
	keys := make([]string, len(tm.pk))
	for i, k := range tm.pk {
		keys[i] = "d." + k + " = s." + k
	}
	return strings.Join(keys, " AND ")
}

func (tm tableMeta) applySQL() string {
	cols := strings.Join(tm.columns, ",")
	stmt := "INSERT INTO " + tm.name + " AS d (" + cols + ") SELECT " + cols + " FROM " + tm.stage() + " ON CONFLICT (" + strings.Join(tm.pk, ",") + ") "
	var values []string
	for _, col := range tm.columns {
		if !slices.Contains(tm.pk, col) {
			values = append(values, col+"=excluded."+col)
		}
	}
	if len(values) == 0 {
		return stmt + "DO NOTHING"
	}
	// 相同主键但分片键不同的行不可覆盖，随后的完整核对会拒绝切换。
	return stmt + "DO UPDATE SET " + strings.Join(values, ",") + " WHERE d." + tm.key.Column + "=excluded." + tm.key.Column
}

func transfer(ctx context.Context, src, dst pgx.Tx, tables []tableMeta, rep *Report) error {
	for _, tm := range tables {
		n, err := tm.copy(ctx, src, dst, rep.Slots)
		if err != nil {
			return fmt.Errorf("stage %s: %w", tm.name, err)
		}
		rep.DeltaRows[tm.name] = n
	}
	for _, tm := range slices.Backward(tables) {
		tag, err := dst.Exec(ctx, "DELETE FROM "+tm.name+" d WHERE "+tm.filter()+
			" AND NOT EXISTS (SELECT 1 FROM "+tm.stage()+" s WHERE "+tm.match()+")", rep.Slots)
		if err != nil {
			return fmt.Errorf("delete-sync %s: %w", tm.name, err)
		}
		rep.DeletedRows[tm.name] = tag.RowsAffected()
	}
	for _, tm := range tables {
		if rep.DeltaRows[tm.name] == 0 {
			continue
		}
		if _, err := dst.Exec(ctx, tm.applySQL()); err != nil {
			return fmt.Errorf("apply %s: %w", tm.name, err)
		}
	}
	for _, tm := range tables {
		var mismatch bool
		err := dst.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM (SELECT * FROM "+tm.name+" WHERE "+tm.filter()+
			") d FULL JOIN "+tm.stage()+" s ON "+tm.match()+" WHERE ROW(d.*) IS DISTINCT FROM ROW(s.*))", rep.Slots).Scan(&mismatch)
		if err != nil {
			return fmt.Errorf("verify %s: %w", tm.name, err)
		}
		if mismatch {
			return fmt.Errorf("reshard: content mismatch in %s", tm.name)
		}
	}
	if err := dst.QueryRow(ctx, "SELECT count(DISTINCT session_id) FROM stage_events").Scan(&rep.SessionsSeen); err != nil {
		return err
	}
	if err := syncSequences(ctx, src, dst); err != nil {
		return err
	}
	tag, err := dst.Exec(ctx, `UPDATE outbox_stream SET stream_epoch=gen_random_uuid()::text WHERE singleton`)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("reshard: missing outbox stream")
	}
	return nil
}

// 用事务型 RESTART，在确认序列位置前锁住目标序列，不能并发回退或在回滚时部分切换。
func syncSequences(ctx context.Context, src, dst pgx.Tx) error {
	for _, seq := range []string{"work_seq", "inbox_seq"} {
		var source, target int64
		var called bool
		if err := src.QueryRow(ctx, "SELECT last_value,is_called FROM "+seq).Scan(&source, &called); err != nil {
			return err
		}
		if !called {
			continue
		}
		if _, err := dst.Exec(ctx, "ALTER SEQUENCE "+seq+" CACHE 1"); err != nil {
			return err
		}
		if err := dst.QueryRow(ctx, "SELECT last_value,is_called FROM "+seq).Scan(&target, &called); err != nil {
			return err
		}
		if target < source || target == source && !called {
			if _, err := dst.Exec(ctx, fmt.Sprintf("ALTER SEQUENCE %s RESTART WITH %d", seq, source+1)); err != nil {
				return err
			}
		}
	}
	return nil
}

func purge(ctx context.Context, tx pgx.Tx, tables []tableMeta, peers []owner, opts Options, rep *Report) error {
	// 独占源槽位行。临时开放只对本事务可见，提交前必须恢复封写。
	if err := transition(ctx, tx, peers, opts, shard.SlotActive); err != nil {
		return err
	}
	for _, tm := range slices.Backward(tables) {
		tag, err := tx.Exec(ctx, "DELETE FROM "+tm.name+" WHERE "+tm.filter(), rep.Slots)
		if err != nil {
			return fmt.Errorf("purge %s: %w", tm.name, err)
		}
		rep.PurgedRows[tm.name] = tag.RowsAffected()
	}
	return transition(ctx, tx, peers, opts, shard.SlotFenced)
}
