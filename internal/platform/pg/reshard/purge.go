package reshard

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

// PurgeOptions 控制对已迁出且处于 fenced 状态源槽位的离线数据清理与 GDPR 留存消除。
type PurgeOptions struct {
	// ExpectedMoveID 非空时要求所有待清理槽位的 move_id 与之一致。
	ExpectedMoveID string
	// MinGeneration > 0 时要求所有待清理槽位的 generation >= MinGeneration。
	MinGeneration int64
	// VerifyDestination 非空时在清理前无锁核对目标分片对应槽位已处于 active（或更高世代），
	// 且 generation、peer_id、move_id 与源分片匹配，防止误删尚未切换成功的槽位数据。
	VerifyDestination *pgxpool.Pool
	// LockTimeout 控制获取源槽位排他锁的超时，默认 15s。
	LockTimeout time.Duration
	// DryRun 为 true 时仅执行安全核对并统计待清理行数，不删除数据。
	DryRun bool
}

// PurgeReport 汇总已封写槽位清理结果。
type PurgeReport struct {
	Slots      []int            `json:"slots"`
	Generation int64            `json:"generation"`
	MoveID     string           `json:"move_id,omitempty"`
	PurgedRows map[string]int64 `json:"purged_rows"`
	DryRun     bool             `json:"dry_run"`
}

// PurgeFenced 按外键逆序安全清理源分片中已完成迁出并处于 fenced 状态的槽位数据，
// 同时完整保留 slot_fences 围栏状态、世代与对端标识，防止旧分片复活写入。
func PurgeFenced(ctx context.Context, src *pgxpool.Pool, slots []int, opts PurgeOptions) (PurgeReport, error) {
	sorted := slices.Clone(slots)
	slices.Sort(sorted)
	rep := PurgeReport{
		Slots:      sorted,
		PurgedRows: map[string]int64{},
		DryRun:     opts.DryRun,
	}
	if src == nil || len(sorted) == 0 || opts.MinGeneration < 0 || (opts.VerifyDestination != nil && opts.VerifyDestination == src) {
		return rep, fmt.Errorf("reshard: invalid purge source, destination, slots or min generation")
	}
	for i, s := range sorted {
		if s < 0 || s >= shard.SlotCount || (i > 0 && s == sorted[i-1]) {
			return rep, fmt.Errorf("reshard: invalid or duplicate slot %d", s)
		}
	}
	if opts.LockTimeout <= 0 {
		opts.LockTimeout = 15 * time.Second
	}
	tables, err := loadTableMetas(ctx, src)
	if err != nil {
		return rep, err
	}

	tx, err := src.Begin(ctx)
	if err != nil {
		return rep, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	owners, err := lockOwners(ctx, tx, sorted, opts.LockTimeout)
	if err != nil {
		return rep, fmt.Errorf("lock source: %w", err)
	}
	var dstOwners []owner
	if opts.VerifyDestination != nil {
		dstOwners, err = readOwners(ctx, opts.VerifyDestination, sorted)
		if err != nil {
			return rep, fmt.Errorf("verify destination owners: %w", err)
		}
	}
	sameMove := true
	for i, s := range owners {
		// Fail-Closed：只允许清理已完成迁出（fenced、gen>=1、已绑定 peer 与 move_id）的槽位。
		if s.state != shard.SlotFenced || s.gen < 1 || s.peer == "" || s.move == "" {
			return rep, ErrOwnership
		}
		if opts.ExpectedMoveID != "" && s.move != opts.ExpectedMoveID {
			return rep, ErrOwnership
		}
		if opts.MinGeneration > 0 && s.gen < opts.MinGeneration {
			return rep, ErrOwnership
		}
		if i == 0 {
			rep.Generation = s.gen
			rep.MoveID = s.move
		} else {
			if s.gen > rep.Generation {
				rep.Generation = s.gen
			}
			if s.move != rep.MoveID {
				sameMove = false
			}
		}
		if dstOwners != nil {
			d := dstOwners[i]
			if d.slot != s.slot || d.id == s.id {
				return rep, ErrOwnership
			}
			directActive := d.state == shard.SlotActive && d.gen == s.gen && d.id == s.peer && d.peer == s.id && d.move == s.move
			superseded := d.gen > s.gen
			if !directActive && !superseded {
				return rep, ErrOwnership
			}
		}
	}
	if !sameMove {
		rep.MoveID = ""
	}
	if err := checkGuards(ctx, tx, tables); err != nil {
		return rep, fmt.Errorf("source: %w", err)
	}
	active, err := countActiveLeases(ctx, tx, sorted)
	if err != nil {
		return rep, err
	}
	if active != 0 {
		return rep, fmt.Errorf("reshard: %d active lease(s) still present on fenced source", active)
	}

	if opts.DryRun {
		for _, tm := range tables {
			var count int64
			if err := tx.QueryRow(ctx, "SELECT count(*) FROM "+tm.name+" WHERE "+tm.filter(), sorted).Scan(&count); err != nil {
				return rep, fmt.Errorf("count %s: %w", tm.name, err)
			}
			rep.PurgedRows[tm.name] = count
		}
		return rep, nil
	}
	if err := purgeSlotsLocked(ctx, tx, tables, sorted, rep.PurgedRows); err != nil {
		return rep, err
	}
	if err := tx.Commit(ctx); err != nil {
		return rep, fmt.Errorf("commit source purge: %w", err)
	}
	return rep, nil
}
