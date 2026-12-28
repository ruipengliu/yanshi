package reshard

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"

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
	if _, err := dst.Exec(ctx, "CREATE TEMP TABLE "+tm.stage()+" ON COMMIT DROP AS SELECT * FROM "+tm.name+" WITH NO DATA"); err != nil {
		return 0, err
	}
	ids := make([]string, len(slots))
	for i, k := range slots {
		ids[i] = strconv.Itoa(k)
	}
	filter := strings.Replace(tm.filter(), "$1", "ARRAY["+strings.Join(ids, ",")+"]", 1)
	r, w := io.Pipe()
	done := make(chan error, 1)
	go func() {
		_, err := src.Conn().PgConn().CopyTo(ctx, w, "COPY (SELECT * FROM "+tm.name+" WHERE "+filter+") TO STDOUT (FORMAT binary)")
		_ = w.CloseWithError(err)
		done <- err
	}()
	tag, err := dst.Conn().PgConn().CopyFrom(ctx, r, "COPY "+tm.stage()+" FROM STDIN (FORMAT binary)")
	_ = r.CloseWithError(err)
	readErr := <-done
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), readErr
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
	var values, dstCols, excCols []string
	for _, col := range tm.columns {
		if !slices.Contains(tm.pk, col) {
			values = append(values, col+"=excluded."+col)
			dstCols = append(dstCols, "d."+col)
			excCols = append(excCols, "excluded."+col)
		}
	}
	if len(values) == 0 {
		return stmt + "DO NOTHING"
	}
	// 相同主键但分片键不同的行不可覆盖，随后的完整核对会拒绝切换；
	// 已由 Pre-Copy 预拷贝且内容未变的行通过 IS DISTINCT FROM 跳过无效更新与 WAL 放大。
	return stmt + "DO UPDATE SET " + strings.Join(values, ",") +
		" WHERE d." + tm.key.Column + "=excluded." + tm.key.Column +
		" AND ROW(" + strings.Join(dstCols, ",") + ") IS DISTINCT FROM ROW(" + strings.Join(excCols, ",") + ")"
}

type eventSessionSummary struct {
	maxSeq int64
	count  int64
}

type preCopyState struct {
	eventSummary map[string]eventSessionSummary
}

func (tm tableMeta) verifyFull(ctx context.Context, dst pgx.Tx, slots []int) error {
	var mismatch bool
	err := dst.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM (SELECT * FROM "+tm.name+" WHERE "+tm.filter()+
		") d FULL JOIN "+tm.stage()+" s ON "+tm.match()+" WHERE ROW(d.*) IS DISTINCT FROM ROW(s.*))", slots).Scan(&mismatch)
	if err != nil {
		return fmt.Errorf("verify %s: %w", tm.name, err)
	}
	if mismatch {
		return fmt.Errorf("reshard: content mismatch in %s", tm.name)
	}
	return nil
}

// preCopyTransfer 在源库只读快照事务上将全部槽位数据预拷贝至仍处于 fenced 的目标库事务，
// 并记录 events 各会话的 (max_seq, count) 水位，供最终切换阶段的增量拷贝使用。
func preCopyTransfer(ctx context.Context, snap, dst pgx.Tx, tables []tableMeta, slots []int, requireEmpty bool, rep *Report) (*preCopyState, error) {
	for _, tm := range tables {
		n, err := tm.copy(ctx, snap, dst, slots)
		if err != nil {
			return nil, fmt.Errorf("precopy stage %s: %w", tm.name, err)
		}
		rep.PreCopyRows[tm.name] = n
	}
	if !requireEmpty {
		for _, tm := range slices.Backward(tables) {
			if _, err := dst.Exec(ctx, "DELETE FROM "+tm.name+" d WHERE "+tm.filter()+
				" AND NOT EXISTS (SELECT 1 FROM "+tm.stage()+" s WHERE "+tm.match()+")", slots); err != nil {
				return nil, fmt.Errorf("precopy delete-sync %s: %w", tm.name, err)
			}
		}
	}
	for _, tm := range tables {
		if rep.PreCopyRows[tm.name] == 0 {
			continue
		}
		if _, err := dst.Exec(ctx, tm.applySQL()); err != nil {
			return nil, fmt.Errorf("precopy apply %s: %w", tm.name, err)
		}
	}
	for _, tm := range tables {
		if err := tm.verifyFull(ctx, dst, slots); err != nil {
			return nil, err
		}
	}
	summary := make(map[string]eventSessionSummary)
	rows, err := dst.Query(ctx, "SELECT session_id, max(seq), count(*) FROM stage_events GROUP BY session_id")
	if err != nil {
		return nil, fmt.Errorf("precopy event watermarks: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var sid string
		var s eventSessionSummary
		if err := rows.Scan(&sid, &s.maxSeq, &s.count); err != nil {
			return nil, err
		}
		summary[sid] = s
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return &preCopyState{eventSummary: summary}, nil
}

type eventsFingerprint struct {
	rows     int64
	sessions int
	seqSum   string
	xor0     int64
	xor1     int64
}

func queryEventsFingerprint(ctx context.Context, tx pgx.Tx, tm tableMeta, slots []int) (eventsFingerprint, error) {
	var fp eventsFingerprint
	err := tx.QueryRow(ctx, `SELECT count(*), count(DISTINCT session_id), coalesce(sum(seq), 0)::text,
		coalesce(bit_xor(hashtextextended(ROW(events.*)::text, 0)), 0),
		coalesce(bit_xor(hashtextextended(ROW(events.*)::text, 1)), 0)
		FROM events WHERE `+tm.filter(), slots).Scan(&fp.rows, &fp.sessions, &fp.seqSum, &fp.xor0, &fp.xor1)
	return fp, err
}

func transferEventsDelta(ctx context.Context, src, dst pgx.Tx, tm tableMeta, rep *Report, pre *preCopyState) error {
	srcRows, err := src.Query(ctx, "SELECT session_id, max(seq), count(*) FROM events WHERE "+tm.filter()+" GROUP BY session_id", rep.Slots)
	if err != nil {
		return fmt.Errorf("events summary: %w", err)
	}
	srcSummary := make(map[string]eventSessionSummary, len(pre.eventSummary))
	for srcRows.Next() {
		var sid string
		var s eventSessionSummary
		if err := srcRows.Scan(&sid, &s.maxSeq, &s.count); err != nil {
			srcRows.Close()
			return err
		}
		srcSummary[sid] = s
	}
	if err := srcRows.Err(); err != nil {
		srcRows.Close()
		return err
	}
	srcRows.Close()

	type wmRow struct {
		sid      string
		afterSeq int64
	}
	var wmRows []wmRow
	var deletedSessions []string
	var mutatedSessions []string
	for sid, cur := range srcSummary {
		prev, ok := pre.eventSummary[sid]
		if !ok {
			wmRows = append(wmRows, wmRow{sid: sid, afterSeq: -1})
			continue
		}
		if cur == prev {
			continue
		}
		if cur.maxSeq > prev.maxSeq && cur.count > prev.count && (cur.count-prev.count) == (cur.maxSeq-prev.maxSeq) {
			wmRows = append(wmRows, wmRow{sid: sid, afterSeq: prev.maxSeq})
			continue
		}
		// 发生历史删改或截断的会话回退到按会话全量同步。
		wmRows = append(wmRows, wmRow{sid: sid, afterSeq: -1})
		mutatedSessions = append(mutatedSessions, sid)
	}
	for sid := range pre.eventSummary {
		if _, ok := srcSummary[sid]; !ok {
			deletedSessions = append(deletedSessions, sid)
		}
	}

	if _, err := dst.Exec(ctx, "CREATE TEMP TABLE "+tm.stage()+" ON COMMIT DROP AS SELECT * FROM "+tm.name+" WITH NO DATA"); err != nil {
		return fmt.Errorf("stage events delta: %w", err)
	}
	var deltaN int64
	if len(wmRows) > 0 {
		if _, err := src.Exec(ctx, "CREATE TEMP TABLE stage_events_wm (session_id text PRIMARY KEY, after_seq bigint NOT NULL) ON COMMIT DROP"); err != nil {
			return fmt.Errorf("create stage_events_wm: %w", err)
		}
		if _, err := src.CopyFrom(ctx, pgx.Identifier{"stage_events_wm"}, []string{"session_id", "after_seq"},
			pgx.CopyFromSlice(len(wmRows), func(i int) ([]any, error) {
				return []any{wmRows[i].sid, wmRows[i].afterSeq}, nil
			})); err != nil {
			return fmt.Errorf("load stage_events_wm: %w", err)
		}
		ids := make([]string, len(rep.Slots))
		for i, k := range rep.Slots {
			ids[i] = strconv.Itoa(k)
		}
		filter := strings.Replace(tm.filter(), "$1", "ARRAY["+strings.Join(ids, ",")+"]", 1)
		filter = strings.ReplaceAll(filter, "session_id", "e.session_id")
		r, w := io.Pipe()
		done := make(chan error, 1)
		go func() {
			_, copyErr := src.Conn().PgConn().CopyTo(ctx, w,
				"COPY (SELECT e.* FROM events e JOIN stage_events_wm w ON e.session_id = w.session_id AND e.seq > w.after_seq WHERE "+filter+") TO STDOUT (FORMAT binary)")
			_ = w.CloseWithError(copyErr)
			done <- copyErr
		}()
		tag, copyErr := dst.Conn().PgConn().CopyFrom(ctx, r, "COPY "+tm.stage()+" FROM STDIN (FORMAT binary)")
		_ = r.CloseWithError(copyErr)
		readErr := <-done
		if copyErr != nil {
			return fmt.Errorf("stage events delta: %w", copyErr)
		}
		if readErr != nil {
			return fmt.Errorf("stage events delta: %w", readErr)
		}
		deltaN = tag.RowsAffected()
	}
	rep.DeltaRows[tm.name] = deltaN

	var deletedN int64
	if len(deletedSessions) > 0 {
		tag, err := dst.Exec(ctx, "DELETE FROM events WHERE session_id = ANY($1::text[])", deletedSessions)
		if err != nil {
			return fmt.Errorf("delete-sync events: %w", err)
		}
		deletedN += tag.RowsAffected()
	}
	if len(mutatedSessions) > 0 {
		tag, err := dst.Exec(ctx, "DELETE FROM events d WHERE d.session_id = ANY($1::text[]) AND NOT EXISTS (SELECT 1 FROM "+tm.stage()+" s WHERE "+tm.match()+")", mutatedSessions)
		if err != nil {
			return fmt.Errorf("delete-sync mutated events: %w", err)
		}
		deletedN += tag.RowsAffected()
	}
	rep.DeletedRows[tm.name] = deletedN

	if deltaN > 0 {
		if _, err := dst.Exec(ctx, tm.applySQL()); err != nil {
			return fmt.Errorf("apply events delta: %w", err)
		}
	}

	srcFP, err := queryEventsFingerprint(ctx, src, tm, rep.Slots)
	if err != nil {
		return fmt.Errorf("fingerprint source events: %w", err)
	}
	dstFP, err := queryEventsFingerprint(ctx, dst, tm, rep.Slots)
	if err != nil {
		return fmt.Errorf("fingerprint destination events: %w", err)
	}
	if srcFP == dstFP {
		rep.SessionsSeen = srcFP.sessions
		return nil
	}

	// 指纹不一致（如 Pre-Copy 后发生带外原地更新或目标端篡改）：回退全量拷贝并执行逐行 FULL JOIN 核对。
	if _, err := dst.Exec(ctx, "DROP TABLE "+tm.stage()); err != nil {
		return err
	}
	n, err := tm.copy(ctx, src, dst, rep.Slots)
	if err != nil {
		return fmt.Errorf("stage events fallback: %w", err)
	}
	rep.DeltaRows[tm.name] = n
	tag, err := dst.Exec(ctx, "DELETE FROM "+tm.name+" d WHERE "+tm.filter()+
		" AND NOT EXISTS (SELECT 1 FROM "+tm.stage()+" s WHERE "+tm.match()+")", rep.Slots)
	if err != nil {
		return fmt.Errorf("delete-sync events fallback: %w", err)
	}
	rep.DeletedRows[tm.name] += tag.RowsAffected()
	if n > 0 {
		if _, err := dst.Exec(ctx, tm.applySQL()); err != nil {
			return fmt.Errorf("apply events fallback: %w", err)
		}
	}
	if err := tm.verifyFull(ctx, dst, rep.Slots); err != nil {
		return err
	}
	return dst.QueryRow(ctx, "SELECT count(DISTINCT session_id) FROM "+tm.stage()).Scan(&rep.SessionsSeen)
}

func transfer(ctx context.Context, src, dst pgx.Tx, tables []tableMeta, rep *Report, pre *preCopyState) error {
	var eventsTM *tableMeta
	var regular []tableMeta
	for i := range tables {
		if pre != nil && tables[i].name == "events" {
			eventsTM = &tables[i]
			continue
		}
		regular = append(regular, tables[i])
	}
	for _, tm := range regular {
		n, err := tm.copy(ctx, src, dst, rep.Slots)
		if err != nil {
			return fmt.Errorf("stage %s: %w", tm.name, err)
		}
		rep.DeltaRows[tm.name] = n
	}
	for _, tm := range slices.Backward(regular) {
		tag, err := dst.Exec(ctx, "DELETE FROM "+tm.name+" d WHERE "+tm.filter()+
			" AND NOT EXISTS (SELECT 1 FROM "+tm.stage()+" s WHERE "+tm.match()+")", rep.Slots)
		if err != nil {
			return fmt.Errorf("delete-sync %s: %w", tm.name, err)
		}
		rep.DeletedRows[tm.name] = tag.RowsAffected()
	}
	for _, tm := range regular {
		if rep.DeltaRows[tm.name] == 0 {
			continue
		}
		if _, err := dst.Exec(ctx, tm.applySQL()); err != nil {
			return fmt.Errorf("apply %s: %w", tm.name, err)
		}
	}
	for _, tm := range regular {
		if err := tm.verifyFull(ctx, dst, rep.Slots); err != nil {
			return err
		}
	}
	if eventsTM != nil {
		if err := transferEventsDelta(ctx, src, dst, *eventsTM, rep, pre); err != nil {
			return err
		}
	} else {
		if err := dst.QueryRow(ctx, "SELECT count(DISTINCT session_id) FROM stage_events").Scan(&rep.SessionsSeen); err != nil {
			return err
		}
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

// purgeSlotsLocked 在已独占 slot_fences 行锁的事务中按外键逆序清理已封写槽位的业务数据，
// 仅在事务内部临时打开槽位写入并在提交前恢复为 fenced，完整保留 generation/peer_id/move_id 等元数据。
func purgeSlotsLocked(ctx context.Context, tx pgx.Tx, tables []tableMeta, slots []int, purged map[string]int64) error {
	tag, err := tx.Exec(ctx, `UPDATE slot_fences SET state='' WHERE slot=ANY($1::int[]) AND state='fenced'`, slots)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != int64(len(slots)) {
		return ErrOwnership
	}
	for _, tm := range slices.Backward(tables) {
		delTag, err := tx.Exec(ctx, "DELETE FROM "+tm.name+" WHERE "+tm.filter(), slots)
		if err != nil {
			return fmt.Errorf("purge %s: %w", tm.name, err)
		}
		if purged != nil {
			purged[tm.name] = delTag.RowsAffected()
		}
	}
	tag, err = tx.Exec(ctx, `UPDATE slot_fences SET state='fenced', updated_at=clock_timestamp() WHERE slot=ANY($1::int[])`, slots)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != int64(len(slots)) {
		return ErrOwnership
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
