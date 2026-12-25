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

// Options 控制迁槽排空超时、目标分片编号与预检模式。
type Options struct {
	TargetShard  int
	DrainTimeout time.Duration
	PollInterval time.Duration
	DryRun       bool
}

// Report 汇总迁槽过程中各阶段搬运的行数与校验结果。
type Report struct {
	Slots        []int
	PreCopyRows  map[string]int64
	DeltaRows    map[string]int64
	SessionsSeen int
	EventsMatch  bool
	DryRun       bool
}

type tableMeta struct {
	name    string
	key     pg.TableKey
	columns []string
	pk      []string
	keyIdx  int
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

// MoveSlots 执行三阶段在线迁槽：预拷贝 → 写围栏与排空在途租约 → 增量追平与一致性校验。
func MoveSlots(ctx context.Context, src, dst *pgxpool.Pool, slots []int, opts Options) (Report, error) {
	rep := Report{
		Slots:       slices.Clone(slots),
		PreCopyRows: make(map[string]int64),
		DeltaRows:   make(map[string]int64),
		DryRun:      opts.DryRun,
	}
	if src == nil || dst == nil || len(slots) == 0 {
		return rep, errors.New("reshard: src, dst, and slots are required")
	}
	slotSet := make(map[int]bool, len(slots))
	for _, s := range slots {
		if s < 0 || s >= shard.SlotCount {
			return rep, fmt.Errorf("reshard: invalid slot %d", s)
		}
		slotSet[s] = true
	}
	if opts.DrainTimeout <= 0 {
		opts.DrainTimeout = 15 * time.Second
	}
	if opts.PollInterval <= 0 {
		opts.PollInterval = 100 * time.Millisecond
	}

	tables, err := loadTableMetas(ctx, src)
	if err != nil {
		return rep, err
	}
	if opts.DryRun {
		for _, tm := range tables {
			n, err := copyTable(ctx, src, dst, tm, slotSet, true)
			if err != nil {
				return rep, fmt.Errorf("dry-run %s: %w", tm.name, err)
			}
			rep.PreCopyRows[tm.name] = n
		}
		return rep, nil
	}

	// 1. 预拷贝：不阻塞源分片写入，提前搬运历史数据。
	for _, tm := range tables {
		n, err := copyTable(ctx, src, dst, tm, slotSet, false)
		if err != nil {
			return rep, fmt.Errorf("pre-copy %s: %w", tm.name, err)
		}
		rep.PreCopyRows[tm.name] = n
	}

	// 2. 在源分片写入围栏并等待迁出槽位的活跃租约排空。
	if err := pg.SetSlotFences(ctx, src, slots, shard.SlotFenced, opts.TargetShard); err != nil {
		return rep, fmt.Errorf("set source fences: %w", err)
	}
	if err := waitLeasesDrained(ctx, src, slotSet, opts.DrainTimeout, opts.PollInterval); err != nil {
		return rep, err
	}

	// 3. 增量追平与 events max(seq)/count 核对。
	for _, tm := range tables {
		n, err := copyTable(ctx, src, dst, tm, slotSet, false)
		if err != nil {
			return rep, fmt.Errorf("delta-copy %s: %w", tm.name, err)
		}
		rep.DeltaRows[tm.name] = n
	}
	sessions, err := verifyEvents(ctx, src, dst, slotSet)
	if err != nil {
		return rep, err
	}
	rep.SessionsSeen = sessions
	rep.EventsMatch = true

	if err := pg.ClearSlotFences(ctx, dst, slots); err != nil {
		return rep, fmt.Errorf("clear target fences: %w", err)
	}
	return rep, nil
}

func loadTableMetas(ctx context.Context, pool *pgxpool.Pool) ([]tableMeta, error) {
	names := make([]string, 0, len(pg.Tables))
	for name, key := range pg.Tables {
		// outbox 是按库局部 xid8 推进的 WAL 流；迁槽后由目标库 events/sessions 提供恢复视图。
		if key.Class == pg.Global || name == "outbox" {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)
	var metas []tableMeta
	for _, name := range names {
		key := pg.Tables[name]
		rows, err := pool.Query(ctx, `SELECT column_name FROM information_schema.columns
			WHERE table_schema = current_schema() AND table_name = $1 AND is_generated <> 'ALWAYS'
			ORDER BY ordinal_position`, name)
		if err != nil {
			return nil, err
		}
		cols, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return nil, err
		}
		if len(cols) == 0 {
			continue
		}
		pkRows, err := pool.Query(ctx, `SELECT a.attname FROM pg_index i
			JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
			WHERE i.indrelid = to_regclass($1) AND i.indisprimary`, name)
		if err != nil {
			return nil, err
		}
		pk, err := pgx.CollectRows(pkRows, pgx.RowTo[string])
		if err != nil {
			return nil, err
		}
		if len(pk) == 0 {
			return nil, fmt.Errorf("reshard: table %s lacks primary key", name)
		}
		keyIdx := slices.Index(cols, key.Column)
		if keyIdx < 0 {
			return nil, fmt.Errorf("reshard: table %s missing shard column %q", name, key.Column)
		}
		metas = append(metas, tableMeta{name: name, key: key, columns: cols, pk: pk, keyIdx: keyIdx})
	}
	return metas, nil
}

func rowSlot(key pg.TableKey, raw any) (int, bool) {
	val, ok := raw.(string)
	if !ok || val == "" {
		return 0, false
	}
	switch key.Class {
	case pg.BySession:
		val = strings.TrimPrefix(val, "sbx_")
		slot, err := shard.SessionSlotOf(val)
		return slot, err == nil
	case pg.ByEndUser:
		if val == "~" {
			return 0, false
		}
		return shard.Hash(val), true
	default:
		return 0, false
	}
}

func copyTable(ctx context.Context, src, dst *pgxpool.Pool, tm tableMeta, slotSet map[int]bool, dryRun bool) (int64, error) {
	colList := strings.Join(tm.columns, ", ")
	rows, err := src.Query(ctx, `SELECT `+colList+` FROM `+tm.name)
	if err != nil {
		return 0, err
	}
	defer rows.Close()

	var upsertSQL string
	if !dryRun {
		upsertSQL = buildUpsertSQL(tm)
	}
	var count int64
	var batch pgx.Batch
	flush := func() error {
		if batch.Len() == 0 {
			return nil
		}
		br := dst.SendBatch(ctx, &batch)
		defer func() { _ = br.Close() }()
		for range batch.Len() {
			if _, err := br.Exec(); err != nil {
				return err
			}
		}
		batch = pgx.Batch{}
		return nil
	}
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			return count, err
		}
		slot, ok := rowSlot(tm.key, vals[tm.keyIdx])
		if !ok || !slotSet[slot] {
			continue
		}
		count++
		if dryRun {
			continue
		}
		batch.Queue(upsertSQL, vals...)
		if batch.Len() >= 256 {
			if err := flush(); err != nil {
				return count, err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return count, err
	}
	if !dryRun {
		if err := flush(); err != nil {
			return count, err
		}
	}
	return count, nil
}

func buildUpsertSQL(tm tableMeta) string {
	placeholders := make([]string, len(tm.columns))
	for i := range tm.columns {
		placeholders[i] = fmt.Sprintf("$%d", i+1)
	}
	pkSet := make(map[string]bool, len(tm.pk))
	for _, k := range tm.pk {
		pkSet[k] = true
	}
	var sets []string
	for _, col := range tm.columns {
		if !pkSet[col] {
			sets = append(sets, col+" = EXCLUDED."+col)
		}
	}
	sql := fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s) ON CONFLICT (%s) ",
		tm.name, strings.Join(tm.columns, ", "), strings.Join(placeholders, ", "), strings.Join(tm.pk, ", "))
	if len(sets) == 0 {
		return sql + "DO NOTHING"
	}
	return sql + "DO UPDATE SET " + strings.Join(sets, ", ")
}

func waitLeasesDrained(ctx context.Context, src *pgxpool.Pool, slotSet map[int]bool, timeout, interval time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		active, err := countActiveLeases(ctx, src, slotSet)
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
		case <-time.After(interval):
		}
	}
}

func countActiveLeases(ctx context.Context, src *pgxpool.Pool, slotSet map[int]bool) (int, error) {
	queries := []string{
		`SELECT session_id FROM work_items WHERE leased AND lease_expires > now()`,
		`SELECT session_id FROM sandbox_items WHERE leased AND lease_expires > now()`,
		`SELECT session_id FROM janitor_items WHERE leased AND lease_expires > now()`,
		`SELECT session_id FROM effects WHERE reconcile_lease_until > now()`,
	}
	active := 0
	for _, q := range queries {
		rows, err := src.Query(ctx, q)
		if err != nil {
			return 0, err
		}
		sids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return 0, err
		}
		for _, sid := range sids {
			if slot, err := shard.SessionSlotOf(sid); err == nil && slotSet[slot] {
				active++
			}
		}
	}
	return active, nil
}

func verifyEvents(ctx context.Context, src, dst *pgxpool.Pool, slotSet map[int]bool) (int, error) {
	type stat struct {
		count int64
		max   int64
	}
	load := func(pool *pgxpool.Pool) (map[string]stat, error) {
		rows, err := pool.Query(ctx, `SELECT session_id, count(*), coalesce(max(seq), 0) FROM events GROUP BY session_id`)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		out := make(map[string]stat)
		for rows.Next() {
			var sid string
			var st stat
			if err := rows.Scan(&sid, &st.count, &st.max); err != nil {
				return nil, err
			}
			if slot, err := shard.SessionSlotOf(sid); err == nil && slotSet[slot] {
				out[sid] = st
			}
		}
		return out, rows.Err()
	}
	srcStats, err := load(src)
	if err != nil {
		return 0, err
	}
	dstStats, err := load(dst)
	if err != nil {
		return 0, err
	}
	for sid, want := range srcStats {
		if got, ok := dstStats[sid]; !ok || got.count < want.count || got.max != want.max {
			return len(srcStats), fmt.Errorf("reshard: events verification mismatch for session %s: src=%+v dst=%+v", sid, want, got)
		}
	}
	return len(srcStats), nil
}
