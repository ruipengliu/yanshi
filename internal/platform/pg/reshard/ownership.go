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
	slot     int
	state    shard.SlotState
	gen      int64
	id, peer string
	target   int
}

// 两边都按槽号递增锁定。每个库只占用一条连接，跨库反向争用由锁超时安全中止。
func lockOwners(ctx context.Context, tx pgx.Tx, slots []int, timeout time.Duration) ([]owner, error) {
	if _, err := tx.Exec(ctx, `SELECT set_config('lock_timeout',$1,true)`, fmt.Sprintf("%dms", max(timeout.Milliseconds(), 1))); err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, `SELECT slot,state,generation,slot_id::text,coalesce(peer_id::text,''),target_shard
        FROM slot_fences WHERE slot=ANY($1::int[]) ORDER BY slot FOR UPDATE`, slots)
	if err != nil {
		return nil, err
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (owner, error) {
		var r owner
		err := row.Scan(&r.slot, &r.state, &r.gen, &r.id, &r.peer, &r.target)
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

type phase uint8

const (
	start phase = iota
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
		case sealed && d.state == shard.SlotActive && d.gen == s.gen && d.peer == s.id:
			p = complete
		case sealed && standby:
			p = resume
		case s.state == shard.SlotActive && s.gen == opts.Generation && standby:
			p = start
		default:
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
	tag, err := tx.Exec(ctx, `UPDATE slot_fences f SET state=$3, generation=$4, peer_id=p.id::uuid,
        target_shard=$5,bound=true,updated_at=clock_timestamp()
        FROM unnest($1::int[], $2::text[]) AS p(slot,id) WHERE f.slot=p.slot`,
		slots, ids, string(state), opts.Generation+1, opts.TargetShard)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != int64(len(slots)) {
		return ErrOwnership
	}
	return nil
}

// MoveSlots 在目标库事务中完成复制、删除同步、逐行核对和开放写入。
// 源库先持久封写，两次提交之间失败时两边均不可写，以同一预期世代重试即可。
func MoveSlots(ctx context.Context, src, dst *pgxpool.Pool, slots []int, opts Options) (Report, error) {
	rep := Report{Slots: slices.Clone(slots), DryRun: opts.DryRun, PreCopyRows: map[string]int64{},
		DeltaRows: map[string]int64{}, DeletedRows: map[string]int64{}, PurgedRows: map[string]int64{}}
	if src == nil || dst == nil || src == dst || len(slots) == 0 || (!opts.DryRun && opts.TargetShard < 0) || opts.Generation < 0 || opts.Generation == math.MaxInt64 {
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
	if opts.DryRun {
		for _, tm := range tables {
			var count int64
			if err := src.QueryRow(ctx, "SELECT count(*) FROM "+tm.name+" WHERE "+tm.filter(), slots).Scan(&count); err != nil {
				return rep, err
			}
			rep.PreCopyRows[tm.name] = count
		}
		return rep, nil
	}
	// 排空时不占排他锁，让存量租约能正常结束。锁内再查一次，拒绝检查间隙的新租约。
	if err := waitLeasesDrained(ctx, src, slots, opts.DrainTimeout, opts.PollInterval); err != nil {
		return rep, err
	}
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
	p, err := handoff(a, b, opts)
	if err != nil {
		return rep, err
	}
	if err := checkGuards(ctx, from, tables); err != nil {
		return rep, fmt.Errorf("source: %w", err)
	}
	if err := checkGuards(ctx, to, tables); err != nil {
		return rep, fmt.Errorf("destination: %w", err)
	}
	if p == complete {
		rep.AlreadyMoved = true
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
	if err := transfer(ctx, from, to, tables, &rep); err != nil {
		return rep, err
	}
	if p == start {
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
