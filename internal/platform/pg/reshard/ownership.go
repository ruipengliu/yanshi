package reshard

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

var ErrOwnership = errors.New("reshard: slot owner or generation mismatch")

type owner struct {
	slot           int
	state          shard.SlotState
	gen            int64
	id, peer       string
	target         int
	move, incoming string
	size           int
}

// readOwners 以无锁只读方式查询槽位围栏元数据，供在线 Pre-Copy 预检与 PurgeFenced 目标核对使用。
func readOwners(ctx context.Context, q interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}, slots []int) ([]owner, error) {
	rows, err := q.Query(ctx, `SELECT slot,state,generation,slot_id::text,coalesce(peer_id::text,''),target_shard,
        coalesce(move_id::text,''),coalesce(incoming_id::text,''),coalesce(move_size,0)
        FROM slot_fences WHERE slot=ANY($1::int[]) ORDER BY slot`, slots)
	if err != nil {
		return nil, err
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (owner, error) {
		var r owner
		err := row.Scan(&r.slot, &r.state, &r.gen, &r.id, &r.peer, &r.target, &r.move, &r.incoming, &r.size)
		return r, err
	})
	if err != nil {
		return nil, err
	}
	if len(out) != len(slots) {
		return nil, ErrOwnership
	}
	return out, nil
}

// 两边都按槽号递增锁定。每个库只占用一条连接，跨库反向争用由锁超时安全中止。
func lockOwners(ctx context.Context, tx pgx.Tx, slots []int, timeout time.Duration) ([]owner, error) {
	if _, err := tx.Exec(ctx, `SELECT set_config('lock_timeout',$1,true)`, fmt.Sprintf("%dms", max(timeout.Milliseconds(), 1))); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, "SELECT yanshi_require_slot_guard()"); err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, `SELECT slot,state,generation,slot_id::text,coalesce(peer_id::text,''),target_shard,
        coalesce(move_id::text,''),coalesce(incoming_id::text,''),coalesce(move_size,0)
        FROM slot_fences WHERE slot=ANY($1::int[]) ORDER BY slot FOR UPDATE`, slots)
	if err != nil {
		return nil, err
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (owner, error) {
		var r owner
		err := row.Scan(&r.slot, &r.state, &r.gen, &r.id, &r.peer, &r.target, &r.move, &r.incoming, &r.size)
		return r, err
	})
	if err != nil {
		return nil, err
	}
	if len(out) != len(slots) {
		return nil, ErrOwnership
	}
	// 先锁行，再排空已获准的独立权威读。保持相同顺序，交接检查到提交期间
	// 不允许新读进入。普通写者只持行锁，独立读不再请求行锁。
	if _, err := tx.Exec(ctx, `SELECT yanshi_lock_slot(slot, true)
        FROM unnest($1::int[]) AS slots(slot) ORDER BY slot`, slots); err != nil {
		return nil, err
	}
	return out, nil
}

type phase uint8

const (
	start phase = iota
	draining
	resume
	complete
)

// 恢复时必须是同一对槽位。只有源已封写、目标尚未开放时才允许重新复制。
func handoff(src, dst []owner, opts Options) (phase, error) {
	var result phase
	for i, s := range src {
		d := dst[i]
		if s.slot != d.slot || s.id == d.id {
			return 0, ErrOwnership
		}
		sealed := s.state == shard.SlotFenced && s.gen == opts.Generation+1 && s.peer == d.id && s.target == opts.TargetShard
		standby := d.state == shard.SlotFenced && d.gen <= opts.Generation
		var p phase
		switch {
		case sealed && d.state == shard.SlotActive && d.gen == s.gen && d.peer == s.id && d.move == s.move && d.size == s.size && d.target == opts.TargetShard:
			p = complete
		case sealed && standby && d.incoming == s.move:
			p = resume
		case s.state == shard.SlotDraining && s.gen == opts.Generation && s.peer == d.id && s.target == opts.TargetShard && standby && (d.incoming == "" || d.incoming == s.move):
			p = draining
		case s.state == shard.SlotActive && s.gen == opts.Generation && standby && d.incoming == "":
			p = start
		default:
			return 0, ErrOwnership
		}
		if p != start && (s.move == "" || s.size != len(src) || s.move != src[0].move) {
			return 0, ErrOwnership
		}
		if i > 0 && result != p {
			return 0, ErrOwnership
		}
		result = p
	}
	return result, nil
}

func transition(ctx context.Context, tx pgx.Tx, peers []owner, opts Options, state shard.SlotState) error {
	slots := make([]int, len(peers))
	ids := make([]string, len(peers))
	for i, p := range peers {
		slots[i] = p.slot
		ids[i] = p.id
	}
	gen := opts.Generation + 1
	if state == shard.SlotDraining {
		gen = opts.Generation
	}
	tag, err := tx.Exec(ctx, `UPDATE slot_fences f SET state=$3, generation=$4, peer_id=p.id::uuid,
        target_shard=$5,bound=true,move_id=$6::uuid,move_size=$7,incoming_id=NULL,updated_at=clock_timestamp()
        FROM unnest($1::int[], $2::text[]) AS p(slot,id) WHERE f.slot=p.slot`,
		slots, ids, string(state), gen, opts.TargetShard, opts.moveID, len(slots))
	if err != nil {
		return err
	}
	if tag.RowsAffected() != int64(len(slots)) {
		return ErrOwnership
	}
	return nil
}

// AbortDrain 在源库仍处于 draining（尚未进入 fenced）时安全回滚排空状态并清除目标库预留。
// 若任一槽位已进入 fenced 或世代/批次不匹配则返回 ErrOwnership。
func AbortDrain(ctx context.Context, src, dst *pgxpool.Pool, slots []int, opts Options) error {
	if src == nil || dst == nil || src == dst || len(slots) == 0 || opts.TargetShard < 0 || opts.Generation < 0 {
		return fmt.Errorf("reshard: invalid source, target, slots or generation")
	}
	sorted := slices.Clone(slots)
	slices.Sort(sorted)
	for i := 1; i < len(sorted); i++ {
		if sorted[i] == sorted[i-1] || sorted[i] < 0 || sorted[i] >= shard.SlotCount {
			return fmt.Errorf("reshard: invalid or duplicate slot %d", sorted[i])
		}
	}
	if opts.DrainTimeout <= 0 {
		opts.DrainTimeout = 15 * time.Second
	}
	var tables []tableMeta
	if opts.PreCopy && opts.RequireEmpty {
		var err error
		tables, err = loadTableMetas(ctx, dst)
		if err != nil {
			return err
		}
	}
	from, err := src.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = from.Rollback(context.Background()) }()
	a, err := lockOwners(ctx, from, sorted, opts.DrainTimeout)
	if err != nil {
		return fmt.Errorf("lock source: %w", err)
	}
	to, err := dst.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = to.Rollback(context.Background()) }()
	b, err := lockOwners(ctx, to, sorted, opts.DrainTimeout)
	if err != nil {
		return fmt.Errorf("lock destination: %w", err)
	}
	p, err := handoff(a, b, opts)
	if err != nil || p != draining {
		return ErrOwnership
	}
	moveID := a[0].move
	for _, d := range b {
		if d.incoming != "" && d.incoming != moveID {
			return ErrOwnership
		}
	}
	if opts.moveID != "" && opts.moveID != moveID {
		return ErrOwnership
	}
	if opts.PreCopy && opts.RequireEmpty {
		if err := checkGuards(ctx, to, tables); err != nil {
			return fmt.Errorf("destination: %w", err)
		}
		if err := purgeSlotsLocked(ctx, to, tables, sorted, nil); err != nil {
			return fmt.Errorf("cleanup destination precopy: %w", err)
		}
	}
	if _, err := to.Exec(ctx, `UPDATE slot_fences SET incoming_id=NULL, updated_at=clock_timestamp()
		WHERE slot=ANY($1::int[]) AND (incoming_id IS NULL OR incoming_id=$2::uuid)`, sorted, moveID); err != nil {
		return err
	}
	tag, err := from.Exec(ctx, `UPDATE slot_fences SET state='', peer_id=NULL, move_id=NULL, move_size=NULL, updated_at=clock_timestamp()
		WHERE slot=ANY($1::int[]) AND state='draining' AND generation=$2 AND move_id=$3::uuid`,
		sorted, opts.Generation, moveID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != int64(len(sorted)) {
		return ErrOwnership
	}
	if err := to.Commit(ctx); err != nil {
		return fmt.Errorf("clear destination reservation: %w", err)
	}
	if err := from.Commit(ctx); err != nil {
		return fmt.Errorf("reopen source slots: %w", err)
	}
	return nil
}

// preCopyOnline 在不阻塞源库任何读写的前提下，通过 REPEATABLE READ READ ONLY 快照
// 将历史数据在线预拷贝到仍处于 fenced 状态的目标库。非 start 阶段直接跳过，交由 moveLocked 处理重试或报错。
func preCopyOnline(ctx context.Context, src, dst *pgxpool.Pool, tables []tableMeta, opts Options, rep *Report) (*preCopyState, error) {
	slots := rep.Slots
	to, err := dst.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = to.Rollback(context.Background()) }()
	b, err := lockOwners(ctx, to, slots, opts.DrainTimeout)
	if err != nil {
		return nil, fmt.Errorf("lock destination: %w", err)
	}
	a, err := readOwners(ctx, src, slots)
	if err != nil {
		return nil, nil
	}
	p, ownershipErr := handoff(a, b, opts)
	if ownershipErr != nil || p != start {
		return nil, nil
	}
	if opts.RequireEmpty {
		if err := checkEmpty(ctx, to, tables, slots); err != nil {
			return nil, err
		}
	}
	if err := checkGuards(ctx, to, tables); err != nil {
		return nil, fmt.Errorf("destination: %w", err)
	}
	snap, err := src.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, fmt.Errorf("begin source snapshot: %w", err)
	}
	defer func() { _ = snap.Rollback(context.Background()) }()
	snapOwners, err := readOwners(ctx, snap, slots)
	if err != nil {
		return nil, fmt.Errorf("read source snapshot owners: %w", err)
	}
	if pSnap, err := handoff(snapOwners, b, opts); err != nil || pSnap != start {
		return nil, nil
	}
	// 目标槽位仅在本事务内临时放开写入，提交前必须恢复为 fenced，确保对外始终不可见、不可写。
	tag, err := to.Exec(ctx, `UPDATE slot_fences SET state='' WHERE slot=ANY($1::int[]) AND state='fenced'`, slots)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != int64(len(slots)) {
		return nil, ErrOwnership
	}
	state, err := preCopyTransfer(ctx, snap, to, tables, slots, opts.RequireEmpty, rep)
	if err != nil {
		return nil, err
	}
	tag, err = to.Exec(ctx, `UPDATE slot_fences SET state='fenced', bound=true, updated_at=clock_timestamp() WHERE slot=ANY($1::int[])`, slots)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != int64(len(slots)) {
		return nil, ErrOwnership
	}
	if err := to.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit destination precopy: %w", err)
	}
	return state, nil
}

// MoveSlots 在目标库事务中完成复制、删除同步、逐行核对和开放写入。
// 源库先持久封写，两次提交之间失败时两边均不可写，以同一预期世代重试即可。
func MoveSlots(ctx context.Context, src, dst *pgxpool.Pool, slots []int, opts Options) (Report, error) {
	rep := Report{Slots: slices.Clone(slots), DryRun: opts.DryRun, PreCopyRows: map[string]int64{},
		DeltaRows: map[string]int64{}, DeletedRows: map[string]int64{}, PurgedRows: map[string]int64{}}
	if src == nil || dst == nil || src == dst || len(slots) == 0 || opts.TargetShard < 0 || opts.Generation < 0 || opts.Generation == math.MaxInt64 {
		return rep, fmt.Errorf("reshard: invalid source, target, slots or generation")
	}
	set := make(map[int]bool, len(slots))
	for _, s := range slots {
		if s < 0 || s >= shard.SlotCount || set[s] {
			return rep, fmt.Errorf("reshard: invalid or duplicate slot %d", s)
		}
		set[s] = true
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
	other, err := loadTableMetas(ctx, dst)
	if err != nil {
		return rep, err
	}
	if !slices.EqualFunc(tables, other, func(a, b tableMeta) bool {
		return a.name == b.name && slices.Equal(a.layout, b.layout) && slices.Equal(a.pk, b.pk)
	}) {
		return rep, errors.New("reshard: source and destination table layouts differ")
	}
	var pre *preCopyState
	if opts.PreCopy && !opts.DryRun {
		pre, err = preCopyOnline(ctx, src, dst, tables, opts, &rep)
		if err != nil {
			return rep, err
		}
		if pre != nil && opts.AfterPreCopy != nil {
			if err := opts.AfterPreCopy(ctx); err != nil {
				return rep, err
			}
		}
	}
	rep, err = moveLocked(ctx, src, dst, tables, opts, rep, pre)
	if !errors.Is(err, errDrain) {
		return rep, err
	}
	// 围栏已提交后释放行锁，让原持有者归还租约。排空后再次锁定两侧并核对批次。
	if err := waitLeasesDrained(ctx, src, slots, opts.DrainTimeout, opts.PollInterval); err != nil {
		if opts.AbortOnDrainTimeout {
			opts.moveID = rep.MoveID
			abortErr := AbortDrain(context.WithoutCancel(ctx), src, dst, slots, opts)
			return rep, errors.Join(err, abortErr)
		}
		return rep, err
	}
	opts.moveID = rep.MoveID
	return moveLocked(ctx, src, dst, tables, opts, rep, pre)
}

var errDrain = errors.New("reshard: waiting for lease drain")

func moveLocked(ctx context.Context, src, dst *pgxpool.Pool, tables []tableMeta, opts Options, rep Report, pre *preCopyState) (Report, error) {
	slots := rep.Slots
	from, err := src.Begin(ctx)
	if err != nil {
		return rep, err
	}
	defer func() { _ = from.Rollback(context.Background()) }()
	a, err := lockOwners(ctx, from, slots, opts.DrainTimeout)
	if err != nil {
		return rep, fmt.Errorf("lock source: %w", err)
	}
	to, err := dst.Begin(ctx)
	if err != nil {
		return rep, err
	}
	defer func() { _ = to.Rollback(context.Background()) }()
	b, err := lockOwners(ctx, to, slots, opts.DrainTimeout)
	if err != nil {
		return rep, fmt.Errorf("lock destination: %w", err)
	}
	p, ownershipErr := handoff(a, b, opts)
	skipEmptyCheck := pre != nil || (opts.PreCopy && (p == draining || p == resume))
	if opts.RequireEmpty && p != complete && !skipEmptyCheck {
		if err := checkEmpty(ctx, to, tables, slots); err != nil {
			return rep, err
		}
	}
	if ownershipErr != nil {
		return rep, ownershipErr
	}
	if opts.moveID != "" && (p == start || opts.moveID != a[0].move) {
		return rep, ErrOwnership
	}
	if err := checkGuards(ctx, from, tables); err != nil {
		return rep, fmt.Errorf("source: %w", err)
	}
	if err := checkGuards(ctx, to, tables); err != nil {
		return rep, fmt.Errorf("destination: %w", err)
	}
	if p != start {
		rep.MoveID = a[0].move
	}
	if opts.DryRun {
		for _, tm := range tables {
			var count int64
			if err := from.QueryRow(ctx, "SELECT count(*) FROM "+tm.name+" WHERE "+tm.filter(), slots).Scan(&count); err != nil {
				return rep, err
			}
			rep.PreCopyRows[tm.name] = count
		}
		return rep, nil
	}
	if p == start || (p == draining && opts.moveID == "") {
		// 先让源记录唯一接收方。若第二次提交失败，重试只允许给同一批次补登记。
		if p == start {
			if err := from.QueryRow(ctx, "SELECT gen_random_uuid()::text").Scan(&rep.MoveID); err != nil {
				return rep, err
			}
			opts.moveID = rep.MoveID
			if err := transition(ctx, from, b, opts, shard.SlotDraining); err != nil {
				return rep, err
			}
			if err := from.Commit(ctx); err != nil {
				return rep, err
			}
		}
		if _, err := to.Exec(ctx, `UPDATE slot_fences SET incoming_id=$2::uuid,bound=true WHERE slot=ANY($1::int[])`, slots, rep.MoveID); err != nil {
			return rep, err
		}
		if err := to.Commit(ctx); err != nil {
			return rep, err
		}
		return rep, errDrain
	}
	opts.moveID = rep.MoveID
	if p == draining {
		for _, d := range b {
			if d.incoming != opts.moveID {
				return rep, ErrOwnership
			}
		}
	}
	if p == complete {
		rep.AlreadyMoved, rep.AlreadyApplied, rep.EventsMatch = true, true, true
		// 两侧仍持锁，只允许补做清理，绝不能再用旧库覆盖新库。
		if opts.PurgeSource {
			if err := purge(ctx, from, tables, b, opts, &rep); err != nil {
				return rep, err
			}
			if err := from.Commit(ctx); err != nil {
				return rep, err
			}
		}
		rep.Generation = opts.Generation + 1
		return rep, nil
	}
	active, err := countActiveLeases(ctx, from, slots)
	if err != nil {
		return rep, err
	}
	if active != 0 {
		return rep, fmt.Errorf("reshard: %d active leases acquired during drain", active)
	}
	if err := transition(ctx, to, a, opts, shard.SlotActive); err != nil {
		return rep, err
	}
	if err := transfer(ctx, from, to, tables, &rep, pre); err != nil {
		return rep, err
	}
	if p == draining {
		if err := transition(ctx, from, b, opts, shard.SlotFenced); err != nil {
			return rep, err
		}
	}
	if err := from.Commit(ctx); err != nil {
		return rep, fmt.Errorf("seal source: %w", err)
	}
	if err := to.Commit(ctx); err != nil {
		return rep, fmt.Errorf("activate destination: %w", err)
	}
	rep.Generation = opts.Generation + 1
	rep.EventsMatch = true
	if opts.PurgeSource {
		err = pgx.BeginFunc(ctx, src, func(tx pgx.Tx) error {
			current, err := lockOwners(ctx, tx, slots, opts.DrainTimeout)
			if err != nil {
				return err
			}
			check, err := handoff(current, b, opts)
			if err != nil || check != resume {
				return ErrOwnership
			}
			if err := checkGuards(ctx, tx, tables); err != nil {
				return err
			}
			return purge(ctx, tx, tables, b, opts, &rep)
		})
		if err != nil {
			return rep, fmt.Errorf("activated, source cleanup pending: %w", err)
		}
	}
	return rep, nil
}
