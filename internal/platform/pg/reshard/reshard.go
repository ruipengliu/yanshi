// Package reshard 实现基于固定槽位与围栏排空的在线分片迁槽引擎。
package reshard

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

// Options 控制迁槽排空超时、目标分片编号、预检模式与源分片清理。
type Options struct {
	TargetShard  int
	DrainTimeout time.Duration
	PollInterval time.Duration
	DryRun       bool
	// PurgeSource 在一致性校验通过、序列推进与世代轮换后，按外键逆序清理源分片已迁出槽位。
	PurgeSource bool
}

// Report 汇总迁槽过程中各阶段搬运与清理的行数及校验结果。
type Report struct {
	Slots        []int
	PreCopyRows  map[string]int64
	DeltaRows    map[string]int64
	DeletedRows  map[string]int64
	PurgedRows   map[string]int64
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

// MoveSlots 执行三阶段在线迁槽：预拷贝 → 写围栏与排空在途租约 → 增量追平、删除同步、一致性校验、序列与世代推进。
func MoveSlots(ctx context.Context, src, dst *pgxpool.Pool, slots []int, opts Options) (Report, error) {
	rep := Report{
		Slots:       slices.Clone(slots),
		PreCopyRows: make(map[string]int64),
		DeltaRows:   make(map[string]int64),
		DeletedRows: make(map[string]int64),
		PurgedRows:  make(map[string]int64),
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

	// 1. 预拷贝：按外键拓扑顺序（父表先于子表）搬运历史数据。
	for _, tm := range tables {
		n, err := copyTable(ctx, src, dst, tm, slotSet, false)
		if err != nil {
			return rep, fmt.Errorf("pre-copy %s: %w", tm.name, err)
		}
		rep.PreCopyRows[tm.name] = n
	}

	// 2. 在源分片写入围栏并等待迁出槽位的活跃租约（含沙箱与活跃模型流）排空。
	if err := pg.SetSlotFences(ctx, src, slots, shard.SlotFenced, opts.TargetShard); err != nil {
		return rep, fmt.Errorf("set source fences: %w", err)
	}
	if err := waitLeasesDrained(ctx, src, slotSet, opts.DrainTimeout, opts.PollInterval); err != nil {
		return rep, err
	}

	// 3. 增量追平、按外键逆序同步删除（防复活）与 events 核对。
	for _, tm := range tables {
		n, err := copyTable(ctx, src, dst, tm, slotSet, false)
		if err != nil {
			return rep, fmt.Errorf("delta-copy %s: %w", tm.name, err)
		}
		rep.DeltaRows[tm.name] = n
	}
	for i := len(tables) - 1; i >= 0; i-- {
		tm := tables[i]
		n, err := reconcileTableDeletes(ctx, src, dst, tm, slotSet)
		if err != nil {
			return rep, fmt.Errorf("delete-sync %s: %w", tm.name, err)
		}
		rep.DeletedRows[tm.name] = n
	}
	sessions, err := verifyEvents(ctx, src, dst, slotSet)
	if err != nil {
		return rep, err
	}
	rep.SessionsSeen = sessions
	rep.EventsMatch = true

	// 4. 推进目标库序列并轮换 outbox_stream 世代，避免切流后 ord/version 冲突或旧游标误读。
	if err := syncSequences(ctx, src, dst); err != nil {
		return rep, err
	}
	if _, err := dst.Exec(ctx, `UPDATE outbox_stream SET stream_epoch = gen_random_uuid()::text WHERE singleton`); err != nil {
		return rep, fmt.Errorf("reshard: rotate dst outbox_stream epoch: %w", err)
	}

	// 5. 按需在外键逆序下清理源分片已迁出槽位（源库围栏保持 fenced 状态以防回写）。
	if opts.PurgeSource {
		for i := len(tables) - 1; i >= 0; i-- {
			tm := tables[i]
			n, err := purgeTableSlots(ctx, src, tm, slotSet)
			if err != nil {
				return rep, fmt.Errorf("purge-source %s: %w", tm.name, err)
			}
			rep.PurgedRows[tm.name] = n
		}
	}

	if err := pg.ClearSlotFences(ctx, dst, slots); err != nil {
		return rep, fmt.Errorf("clear target fences: %w", err)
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
	var metas []tableMeta
	for _, name := range ordered {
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
			WHERE i.indrelid = to_regclass($1) AND i.indisprimary
			ORDER BY array_position(i.indkey, a.attnum)`, name)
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

func pkSelectCols(tm tableMeta) ([]string, int) {
	selectCols := slices.Clone(tm.pk)
	keyIdx := slices.Index(tm.pk, tm.key.Column)
	if keyIdx < 0 {
		keyIdx = len(selectCols)
		selectCols = append(selectCols, tm.key.Column)
	}
	return selectCols, keyIdx
}

func buildDeleteSQL(tm tableMeta) string {
	preds := make([]string, len(tm.pk))
	for i, col := range tm.pk {
		preds[i] = fmt.Sprintf("%s = $%d", col, i+1)
	}
	return fmt.Sprintf("DELETE FROM %s WHERE %s", tm.name, strings.Join(preds, " AND "))
}

func formatPKKey(vals []any) (string, error) {
	var b strings.Builder
	for _, v := range vals {
		var part string
		switch x := v.(type) {
		case nil:
			part = "n:null"
		case string:
			part = "s:" + x
		case []byte:
			part = "b:" + hex.EncodeToString(x)
		case int16:
			part = "i2:" + strconv.FormatInt(int64(x), 10)
		case int32:
			part = "i4:" + strconv.FormatInt(int64(x), 10)
		case int64:
			part = "i8:" + strconv.FormatInt(x, 10)
		case uint64:
			part = "u8:" + strconv.FormatUint(x, 10)
		case bool:
			if x {
				part = "t:1"
			} else {
				part = "t:0"
			}
		case time.Time:
			part = "ts:" + x.UTC().Format(time.RFC3339Nano)
		case pgtype.Numeric:
			if !x.Valid {
				part = "num:null"
			} else if x.NaN {
				part = "num:nan"
			} else if x.InfinityModifier != pgtype.Finite {
				part = fmt.Sprintf("num:inf:%d", x.InfinityModifier)
			} else {
				num := new(big.Int)
				if x.Int != nil {
					num.Set(x.Int)
				}
				exp := x.Exp
				if num.Sign() == 0 {
					exp = 0
				} else {
					ten := big.NewInt(10)
					rem := new(big.Int)
					for {
						q, r := new(big.Int).QuoRem(num, ten, rem)
						if r.Sign() != 0 {
							break
						}
						num = q
						exp++
					}
				}
				part = "num:" + num.String() + "e" + strconv.FormatInt(int64(exp), 10)
			}
		default:
			return "", fmt.Errorf("reshard: unsupported primary key type %T", v)
		}
		b.WriteString(strconv.Itoa(len(part)))
		b.WriteByte(':')
		b.WriteString(part)
		b.WriteByte(';')
	}
	return b.String(), nil
}

// reconcileTableDeletes 对比源库与目标库在 slotSet 内的主键集合，删除预拷贝后已在源库删除的残留行。
func reconcileTableDeletes(ctx context.Context, src, dst *pgxpool.Pool, tm tableMeta, slotSet map[int]bool) (int64, error) {
	selectCols, keyIdx := pkSelectCols(tm)
	query := `SELECT ` + strings.Join(selectCols, ", ") + ` FROM ` + tm.name

	srcKeys := make(map[string]struct{})
	srcRows, err := src.Query(ctx, query)
	if err != nil {
		return 0, err
	}
	for srcRows.Next() {
		vals, err := srcRows.Values()
		if err != nil {
			srcRows.Close()
			return 0, err
		}
		slot, ok := rowSlot(tm.key, vals[keyIdx])
		if !ok || !slotSet[slot] {
			continue
		}
		k, err := formatPKKey(vals[:len(tm.pk)])
		if err != nil {
			srcRows.Close()
			return 0, err
		}
		srcKeys[k] = struct{}{}
	}
	if err := srcRows.Err(); err != nil {
		srcRows.Close()
		return 0, err
	}
	srcRows.Close()

	dstRows, err := dst.Query(ctx, query)
	if err != nil {
		return 0, err
	}
	var toDelete [][]any
	for dstRows.Next() {
		vals, err := dstRows.Values()
		if err != nil {
			dstRows.Close()
			return 0, err
		}
		slot, ok := rowSlot(tm.key, vals[keyIdx])
		if !ok || !slotSet[slot] {
			continue
		}
		pkVals := vals[:len(tm.pk)]
		k, err := formatPKKey(pkVals)
		if err != nil {
			dstRows.Close()
			return 0, err
		}
		if _, exists := srcKeys[k]; exists {
			continue
		}
		cp := make([]any, len(pkVals))
		copy(cp, pkVals)
		toDelete = append(toDelete, cp)
	}
	if err := dstRows.Err(); err != nil {
		dstRows.Close()
		return 0, err
	}
	// 必须在 SendBatch 之前释放查询连接，避免 MaxConns=1 或连接池打满时自死锁。
	dstRows.Close()

	delSQL := buildDeleteSQL(tm)
	var deleted int64
	for i := 0; i < len(toDelete); i += 256 {
		end := min(i+256, len(toDelete))
		var batch pgx.Batch
		for _, pkVals := range toDelete[i:end] {
			batch.Queue(delSQL, pkVals...)
		}
		br := dst.SendBatch(ctx, &batch)
		for range batch.Len() {
			tag, err := br.Exec()
			if err != nil {
				_ = br.Close()
				return deleted, err
			}
			deleted += tag.RowsAffected()
		}
		if err := br.Close(); err != nil {
			return deleted, err
		}
	}
	return deleted, nil
}

// purgeTableSlots 删除源分片指定表中属于 slotSet 的行。
func purgeTableSlots(ctx context.Context, src *pgxpool.Pool, tm tableMeta, slotSet map[int]bool) (int64, error) {
	selectCols, keyIdx := pkSelectCols(tm)
	query := `SELECT ` + strings.Join(selectCols, ", ") + ` FROM ` + tm.name
	rows, err := src.Query(ctx, query)
	if err != nil {
		return 0, err
	}
	var toDelete [][]any
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			rows.Close()
			return 0, err
		}
		slot, ok := rowSlot(tm.key, vals[keyIdx])
		if !ok || !slotSet[slot] {
			continue
		}
		pkVals := make([]any, len(tm.pk))
		copy(pkVals, vals[:len(tm.pk)])
		toDelete = append(toDelete, pkVals)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, err
	}
	rows.Close()

	delSQL := buildDeleteSQL(tm)
	var purged int64
	for i := 0; i < len(toDelete); i += 256 {
		end := min(i+256, len(toDelete))
		var batch pgx.Batch
		for _, pkVals := range toDelete[i:end] {
			batch.Queue(delSQL, pkVals...)
		}
		br := src.SendBatch(ctx, &batch)
		for range batch.Len() {
			tag, err := br.Exec()
			if err != nil {
				_ = br.Close()
				return purged, err
			}
			purged += tag.RowsAffected()
		}
		if err := br.Close(); err != nil {
			return purged, err
		}
	}
	return purged, nil
}

func syncSequences(ctx context.Context, src, dst *pgxpool.Pool) error {
	for _, seq := range []string{"work_seq", "inbox_seq"} {
		var srcVal int64
		var srcCalled bool
		if err := src.QueryRow(ctx, `SELECT last_value, is_called FROM `+seq).Scan(&srcVal, &srcCalled); err != nil {
			return fmt.Errorf("reshard: read %s on src: %w", seq, err)
		}
		if !srcCalled {
			continue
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
		`SELECT session_id FROM model_streams WHERE status = 'active' AND lease_until > now()`,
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
			sid = strings.TrimPrefix(sid, "sbx_")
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
		if got, ok := dstStats[sid]; !ok || got.count != want.count || got.max != want.max {
			return len(srcStats), fmt.Errorf("reshard: events verification mismatch for session %s: src=%+v dst=%+v", sid, want, got)
		}
	}
	for sid, got := range dstStats {
		if _, ok := srcStats[sid]; !ok {
			return len(srcStats), fmt.Errorf("reshard: unexpected residual session %s on dst after delete sync: dst=%+v", sid, got)
		}
	}
	return len(srcStats), nil
}
