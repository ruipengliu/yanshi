// Package reshard 实现基于固定槽位与围栏排空的在线分片迁槽引擎。
package reshard

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

// Options 控制迁槽排空超时、目标分片编号、预检模式与源分片清理。
type Options struct {
	TargetShard int
	moveID      string
	// RequireEmpty 在首次发布前拒绝覆盖目标中的已有数据。
	RequireEmpty bool
	// Generation 是本批槽位预期的源世代，初次迁移为零。
	Generation   int64
	DrainTimeout time.Duration
	PollInterval time.Duration
	// AbortOnDrainTimeout 为 true 且排空超时时自动调用 AbortDrain，回滚 draining 状态并释放目标库预留。
	AbortOnDrainTimeout bool
	DryRun              bool
	// PurgeSource 在一致性校验通过、序列推进与世代轮换后，按外键逆序清理源分片已迁出槽位。
	PurgeSource bool
	// PreCopy 为 true 时在进入 draining 之前，先通过源库 REPEATABLE READ READ ONLY 快照将历史数据在线预拷贝到仍处于 fenced 状态的目标库，再进入排空与增量切换，将写入停顿窗口压缩到仅覆盖增量提交。
	PreCopy bool
	// AfterPreCopy 在线 Pre-Copy 完成且目标库提交后、进入 draining 之前的可选钩子；返回错误将中止迁移并保持源槽位 active。
	AfterPreCopy func(ctx context.Context) error
}

// Report 汇总迁槽过程中各阶段搬运与清理的行数及校验结果。
type Report struct {
	Slots          []int
	PreCopyRows    map[string]int64
	DeltaRows      map[string]int64
	DeletedRows    map[string]int64
	PurgedRows     map[string]int64
	Generation     int64
	AlreadyMoved   bool
	MoveID         string
	AlreadyApplied bool
	SessionsSeen   int
	EventsMatch    bool
	DryRun         bool
}

type tableMeta struct {
	name    string
	key     pg.TableKey
	columns []string
	pk      []string

	layout []string
}

// ParseSlotSpec 解析逗号分隔的槽位或闭区间列表（例如 "0-127,256"）。
func ParseSlotSpec(raw string) ([]int, error) {
	seen := make(map[int]bool)
	var out []int
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if loStr, hiStr, ok := strings.Cut(part, "-"); ok {
			lo, err1 := strconv.Atoi(strings.TrimSpace(loStr))
			hi, err2 := strconv.Atoi(strings.TrimSpace(hiStr))
			if err1 != nil || err2 != nil || lo < 0 || hi >= shard.SlotCount || lo > hi {
				return nil, fmt.Errorf("reshard: invalid slot range %q", part)
			}
			for s := lo; s <= hi; s++ {
				if !seen[s] {
					seen[s] = true
					out = append(out, s)
				}
			}
			continue
		}
		s, err := strconv.Atoi(part)
		if err != nil || s < 0 || s >= shard.SlotCount {
			return nil, fmt.Errorf("reshard: invalid slot %q", part)
		}
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	if len(out) == 0 {
		return nil, errors.New("reshard: at least one slot is required")
	}
	sort.Ints(out)
	return out, nil
}

func loadTableMetas(ctx context.Context, pool *pgxpool.Pool) ([]tableMeta, error) {
	names := make([]string, 0, len(pg.Tables))
	nameSet := make(map[string]bool, len(pg.Tables))
	for name, key := range pg.Tables {
		// outbox 是按库局部 xid8 推进的 WAL 流；迁槽后由目标库 events/sessions 提供恢复视图。
		if key.Class == pg.Global || name == "outbox" {
			continue
		}
		names = append(names, name)
		nameSet[name] = true
	}
	ordered, err := topoSortTables(ctx, pool, names, nameSet)
	if err != nil {
		return nil, err
	}
	// 一次读取所有表的列与主键。生成列不写入，仍参与主键匹配和完整核对。
	rows, err := pool.Query(ctx, `
		SELECT c.relname, quote_ident(a.attname), a.attgenerated='',
		       a.attnum=ANY(i.indkey[0:i.indnkeyatts-1]),
               concat_ws(':',a.attname,a.atttypid,a.atttypmod,a.attgenerated)
		FROM pg_class c
		JOIN pg_namespace n ON n.oid=c.relnamespace AND n.nspname=current_schema()
		JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
		JOIN pg_index i ON i.indrelid=c.oid AND i.indisprimary
		WHERE c.relname=ANY($1::text[]) ORDER BY c.relname,a.attnum`, names)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	byName := make(map[string]*tableMeta, len(names))
	for rows.Next() {
		var name, col, layout string
		var writable, primary bool
		if err := rows.Scan(&name, &col, &writable, &primary, &layout); err != nil {
			return nil, err
		}
		tm := byName[name]
		if tm == nil {
			tm = &tableMeta{name: name, key: pg.Tables[name]}
			byName[name] = tm
		}
		tm.layout = append(tm.layout, layout)
		if primary {
			tm.pk = append(tm.pk, col)
		}
		if writable {
			tm.columns = append(tm.columns, col)

		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	metas := make([]tableMeta, 0, len(ordered))
	for _, name := range ordered {
		tm := byName[name]
		if tm == nil || len(tm.pk) == 0 || !slices.Contains(tm.columns, tm.key.Column) {
			return nil, fmt.Errorf("reshard: missing table, primary key or shard column for %s", name)
		}
		metas = append(metas, *tm)
	}
	return metas, nil
}

// 在交接事务内阻止并发 DDL 修改触发器，普通读写仍可并行。缺失、禁用、挂错列都拒绝迁移。
func checkGuards(ctx context.Context, tx pgx.Tx, tables []tableMeta) error {
	names, cols := make([]string, len(tables)), make([]string, len(tables))
	for i, tm := range tables {
		names[i], cols[i] = tm.name, tm.key.Column
	}
	if _, err := tx.Exec(ctx, "LOCK TABLE "+strings.Join(names, ",")+" IN ROW EXCLUSIVE MODE"); err != nil {
		return err
	}
	var missing string
	err := tx.QueryRow(ctx, `SELECT expected.tbl FROM unnest($1::text[], $2::text[]) expected(tbl, col)
		WHERE NOT EXISTS (
			SELECT 1 FROM pg_trigger
			WHERE tgrelid=to_regclass(expected.tbl) AND tgname='slot_guard'
			  AND tgfoid='guard_slot_write()'::regprocedure
			  AND tgenabled IN ('O','A') AND tgtype=31 AND tgqual IS NULL AND tgattr=''::int2vector
			  AND tgnargs=1 AND tgargs=convert_to(expected.col,'UTF8') || decode('00','hex')
			  AND current_setting('session_replication_role') <> 'replica'
		) LIMIT 1`, names, cols).Scan(&missing)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("reshard: invalid slot guard on %s", missing)
}

// topoSortTables 根据 pg_constraint 中的外键依赖执行 Kahn 拓扑排序（父表在子表之前），并按字典序打破并列。
func topoSortTables(ctx context.Context, pool *pgxpool.Pool, names []string, nameSet map[string]bool) ([]string, error) {
	sort.Strings(names)
	rows, err := pool.Query(ctx, `
		SELECT src.relname AS child, ref.relname AS parent
		FROM pg_constraint c
		JOIN pg_class src ON src.oid = c.conrelid
		JOIN pg_namespace sn ON sn.oid = src.relnamespace AND sn.nspname = current_schema()
		JOIN pg_class ref ON ref.oid = c.confrelid
		JOIN pg_namespace rn ON rn.oid = ref.relnamespace AND rn.nspname = current_schema()
		WHERE c.contype = 'f' AND src.relname <> ref.relname`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	children := make(map[string]map[string]bool)
	inDegree := make(map[string]int, len(names))
	for _, n := range names {
		inDegree[n] = 0
	}
	for rows.Next() {
		var child, parent string
		if err := rows.Scan(&child, &parent); err != nil {
			return nil, err
		}
		if !nameSet[child] || !nameSet[parent] {
			continue
		}
		if children[parent] == nil {
			children[parent] = make(map[string]bool)
		}
		if !children[parent][child] {
			children[parent][child] = true
			inDegree[child]++
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	var ready []string
	for _, n := range names {
		if inDegree[n] == 0 {
			ready = append(ready, n)
		}
	}
	ordered := make([]string, 0, len(names))
	for len(ready) > 0 {
		cur := ready[0]
		ready = ready[1:]
		ordered = append(ordered, cur)
		for child := range children[cur] {
			inDegree[child]--
			if inDegree[child] == 0 {
				ready = append(ready, child)
			}
		}
		sort.Strings(ready)
	}
	if len(ordered) != len(names) {
		return nil, errors.New("reshard: cyclic foreign key dependency among sharded tables")
	}
	return ordered, nil
}

func waitLeasesDrained(ctx context.Context, src *pgxpool.Pool, slots []int, timeout, interval time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		active, err := countActiveLeases(ctx, src, slots)
		if err != nil {
			return err
		}
		if active == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("reshard: %d active lease(s) did not drain within %s", active, timeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(min(interval, time.Until(deadline))):
		}
	}
}

// 只返回命中槽位的租约总数，避免每轮排空把所有分片内的会话 ID 拉回客户端。
func countActiveLeases(ctx context.Context, src interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, slots []int) (int, error) {
	var active int
	err := src.QueryRow(ctx, `SELECT count(*) FROM (
		SELECT session_id FROM work_items WHERE leased AND lease_expires > statement_timestamp()
		UNION ALL SELECT session_id FROM sandbox_items WHERE leased AND lease_expires > statement_timestamp()
		UNION ALL SELECT session_id FROM janitor_items WHERE leased AND lease_expires > statement_timestamp()
		UNION ALL SELECT session_id FROM effects WHERE reconcile_lease_until > statement_timestamp()
		UNION ALL SELECT session_id FROM model_streams WHERE status='active' AND lease_until > statement_timestamp()
	) leases WHERE yanshi_session_slot(session_id)=ANY($1::int[])`, slots).Scan(&active)
	return active, err
}
