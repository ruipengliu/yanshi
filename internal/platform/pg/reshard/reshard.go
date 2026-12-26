// Package reshard 实现基于固定槽位与围栏排空的分片迁槽引擎。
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
	// RequireEmpty 拒绝覆盖目标中来源不明的数据。
	RequireEmpty bool
	TargetShard  int
	DrainTimeout time.Duration
	PollInterval time.Duration
	DryRun       bool
	// PurgeSource 在一致性校验通过、序列推进与世代轮换后，按外键逆序清理源分片已迁出槽位。
	PurgeSource bool
}

// Report 汇总迁槽过程中各阶段搬运与清理的行数及校验结果。
type Report struct {
	MoveID         string
	AlreadyApplied bool
	Slots          []int
	PreCopyRows    map[string]int64
	DeltaRows      map[string]int64
	DeletedRows    map[string]int64
	PurgedRows     map[string]int64
	SessionsSeen   int
	EventsMatch    bool
	DryRun         bool
}

type tableMeta struct {
	name    string
	key     pg.TableKey
	layout  []string
	columns []string
	pk      []string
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

// MoveSlots 持久化双方身份，封存源端，在单一目标事务中复制、校验并发布。
// 中断后保留围栏，使用原参数重试。目标已提交时绝不重新覆盖业务数据。
func MoveSlots(ctx context.Context, src, dst *pgxpool.Pool, slots []int, opts Options) (Report, error) {
	slots = slices.Clone(slots)
	slices.Sort(slots)
	slots = slices.Compact(slots)
	rep := Report{Slots: slots, DryRun: opts.DryRun, PreCopyRows: map[string]int64{}, DeltaRows: map[string]int64{}, DeletedRows: map[string]int64{}, PurgedRows: map[string]int64{}}
	if src == nil || dst == nil || len(slots) == 0 || slots[0] < 0 || slots[len(slots)-1] >= shard.SlotCount || opts.TargetShard < 0 {
		return rep, errors.New("reshard: invalid endpoints, slots or target")
	}
	if opts.DrainTimeout <= 0 {
		opts.DrainTimeout = 15 * time.Second
	}
	if opts.PollInterval <= 0 {
		opts.PollInterval = 100 * time.Millisecond
	}
	from, err := storeID(ctx, src)
	if err != nil {
		return rep, err
	}
	to, err := storeID(ctx, dst)
	if err != nil {
		return rep, err
	}
	if from == to {
		return rep, errors.New("reshard: identical source and destination")
	}
	tables, err := loadTableMetas(ctx, src)
	if err != nil {
		return rep, err
	}
	targetTables, err := loadTableMetas(ctx, dst)
	if err != nil {
		return rep, err
	}
	if !slices.EqualFunc(tables, targetTables, func(a, b tableMeta) bool {
		return a.name == b.name && slices.Equal(a.layout, b.layout) && slices.Equal(a.pk, b.pk)
	}) {
		return rep, errors.New("reshard: incompatible schema")
	}
	// 已提交的重试允许目标持有新数据。全新批次在冻结源端之前先检查目标。
	var fresh bool
	if err := src.QueryRow(ctx, "SELECT bool_and(phase IN ('open','owned')) FROM slot_guards WHERE slot=ANY($1)", slots).Scan(&fresh); err != nil {
		return rep, err
	}
	if fresh {
		var available bool
		if err := dst.QueryRow(ctx, "SELECT count(*)=$2 AND bool_and(phase='open') FROM slot_guards WHERE slot=ANY($1)", slots, len(slots)).Scan(&available); err != nil {
			return rep, err
		}
		if !available {
			return rep, errors.New("reshard: destination already reserved")
		}
		if opts.RequireEmpty {
			if err := checkEmpty(ctx, dst, tables, slots); err != nil {
				return rep, err
			}
		}
	}
	if opts.DryRun {
		for _, tm := range tables {
			var n int64
			if err := src.QueryRow(ctx, "SELECT count(*) FROM "+tm.name+" WHERE "+tm.filter(), slots).Scan(&n); err != nil {
				return rep, err
			}
			rep.PreCopyRows[tm.name] = n
		}
		return rep, nil
	}
	m := transfer{slots: slots, Target: opts.TargetShard, from: from, to: to}
	if err := m.reserve(ctx, src, true); err != nil {
		return rep, fmt.Errorf("reserve source: %w", err)
	}
	rep.MoveID = m.id
	if err := m.reserve(ctx, dst, false); err != nil {
		return rep, fmt.Errorf("reserve target: %w", err)
	}
	if err := m.seal(ctx, src, opts); err != nil {
		return rep, err
	}
	err = pgx.BeginFunc(ctx, dst, func(tx pgx.Tx) error {
		g, err := m.lock(ctx, tx)
		if err != nil {
			return err
		}
		if g.Move != m.id {
			return errors.New("reshard: destination transfer changed")
		}
		if g.Phase == "owned" {
			rep.AlreadyApplied = true
			return nil
		}
		if g.Phase != "receiving" {
			return errors.New("reshard: destination not reserved")
		}
		// 此处切换仅在事务内可见，业务写者必须等提交后才可获得共享锁。
		if _, err := tx.Exec(ctx, "UPDATE slot_guards SET phase='owned' WHERE slot=ANY($1)", slots); err != nil {
			return err
		}
		if err := publish(ctx, src, tx, tables, &rep, opts.RequireEmpty); err != nil {
			return err
		}
		if err := syncSequences(ctx, src, tx); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, "UPDATE outbox_stream SET stream_epoch=gen_random_uuid()::text WHERE singleton")
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errors.New("reshard: missing outbox stream")
		}
		_, err = tx.Exec(ctx, "DELETE FROM slot_fences WHERE slot=ANY($1)", slots)
		return err
	})
	if err != nil {
		return rep, fmt.Errorf("publish target: %w", err)
	}
	rep.EventsMatch = true
	if opts.PurgeSource {
		return rep, m.purge(ctx, src, tables, &rep)
	}
	return rep, nil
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
	// 一次读取整个目录，比较二进制 COPY 使用的物理列序、类型、生成列和主键。
	rows, err := pool.Query(ctx, `SELECT c.relname,
      array_agg(a.attname::text ORDER BY a.attnum) FILTER (WHERE a.attgenerated=''),
      array_agg(a.attname::text ORDER BY array_position(i.indkey,a.attnum)) FILTER (WHERE a.attnum=ANY(i.indkey)),
      array_agg(concat_ws(':',a.attname,a.atttypid,a.atttypmod,a.attgenerated) ORDER BY a.attnum)
    FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
    JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
    JOIN pg_index i ON i.indrelid=c.oid AND i.indisprimary
    JOIN pg_trigger t ON t.tgrelid=c.oid AND t.tgname='slot_guard' AND t.tgenabled='O'
    WHERE n.nspname=current_schema() AND c.relname=ANY($1::text[]) GROUP BY c.relname`, names)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	byName := make(map[string]tableMeta, len(names))
	for rows.Next() {
		var t tableMeta
		if err := rows.Scan(&t.name, &t.columns, &t.pk, &t.layout); err != nil {
			return nil, err
		}
		t.key = pg.Tables[t.name]
		byName[t.name] = t
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	metas := make([]tableMeta, 0, len(names))
	for _, name := range ordered {
		t, ok := byName[name]
		if !ok || len(t.pk) == 0 || !slices.Contains(t.columns, t.key.Column) {
			return nil, fmt.Errorf("reshard: missing table, primary key, shard column or guard on %s", name)
		}
		metas = append(metas, t)
	}
	return metas, nil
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

func syncSequences(ctx context.Context, src *pgxpool.Pool, dst pgx.Tx) error {
	for _, seq := range []string{"work_seq", "inbox_seq"} {
		var srcVal int64
		var srcCalled bool
		if err := src.QueryRow(ctx, `SELECT last_value, is_called FROM `+seq).Scan(&srcVal, &srcCalled); err != nil {
			return fmt.Errorf("reshard: read %s on src: %w", seq, err)
		}
		if !srcCalled {
			continue
		}
		// ALTER 取得事务级序列锁，防止检查和 setval 之间穿插 nextval。
		if _, err := dst.Exec(ctx, "ALTER SEQUENCE "+seq+" NO CYCLE"); err != nil {
			return err
		}
		// 仅在目标序列落后于源序列时推进，防止并发迁槽或目标已有写入时回退序列。
		if _, err := dst.Exec(ctx,
			`SELECT CASE WHEN (SELECT NOT is_called OR last_value < $1 FROM `+seq+`) THEN setval($2::regclass, $1, true) ELSE NULL END`,
			srcVal, seq); err != nil {
			return fmt.Errorf("reshard: advance %s on dst: %w", seq, err)
		}
	}
	return nil
}
