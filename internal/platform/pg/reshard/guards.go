package reshard

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// 同一批槽位绑定一个迁移号。崩溃后只能用原目标、原槽位集合重试。
type transfer struct {
	slots        []int
	Target       int
	from, to, id string
}

func storeID(ctx context.Context, p *pgxpool.Pool) (string, error) {
	var id string
	err := p.QueryRow(ctx, "SELECT store_id::text FROM slot_guards WHERE slot=0").Scan(&id)
	return id, err
}

type guard struct {
	Phase, Move, Peer string
	Target            int
}

func (m *transfer) lock(ctx context.Context, tx pgx.Tx) (guard, error) {
	rows, err := tx.Query(ctx, `SELECT phase,coalesce(move_id::text,''),coalesce(peer_id::text,''),coalesce(target_shard,-1)
 FROM slot_guards WHERE slot=ANY($1) ORDER BY slot FOR UPDATE`, m.slots)
	if err != nil {
		return guard{}, err
	}
	gs, err := pgx.CollectRows(rows, pgx.RowToStructByPos[guard])
	if err != nil {
		return guard{}, err
	}
	if len(gs) != len(m.slots) {
		return guard{}, errors.New("reshard: missing slot guards")
	}
	g := gs[0]
	for _, other := range gs[1:] {
		if g != other {
			return guard{}, errors.New("reshard: overlapping transfers")
		}
	}
	if g.Move != "" && g.Phase != "owned" {
		var n int
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM slot_guards WHERE move_id=$1", g.Move).Scan(&n); err != nil {
			return guard{}, err
		}
		if n != len(gs) {
			return guard{}, errors.New("reshard: retry requires the original slot set")
		}
	}
	return g, nil
}

func (m *transfer) reserve(ctx context.Context, p *pgxpool.Pool, source bool) error {
	return pgx.BeginFunc(ctx, p, func(tx pgx.Tx) error {
		g, err := m.lock(ctx, tx)
		if err != nil {
			return err
		}
		phase, peer := "receiving", m.from
		if source {
			phase, peer = "draining", m.to
			switch g.Phase {
			case "draining", "sealed":
				if g.Peer != peer || g.Target != m.Target {
					return errors.New("reshard: source bound to another destination")
				}
				m.id = g.Move
				return nil
			case "open", "owned":
				if err := tx.QueryRow(ctx, "SELECT gen_random_uuid()::text").Scan(&m.id); err != nil {
					return err
				}
			default:
				return errors.New("reshard: source awaiting transfer")
			}
		} else if g.Phase != "open" {
			if (g.Phase == "receiving" || g.Phase == "owned") && g.Peer == peer && g.Move == m.id && g.Target == m.Target {
				return nil
			}
			return errors.New("reshard: destination belongs to another transfer")
		}
		if _, err := tx.Exec(ctx, `UPDATE slot_guards SET phase=$2,move_id=$3,peer_id=$4,target_shard=$5 WHERE slot=ANY($1)`, m.slots, phase, m.id, peer, m.Target); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO slot_fences(slot,state,target_shard) SELECT s,'fenced',$2 FROM unnest($1::int[]) s
 ON CONFLICT(slot) DO UPDATE SET state='fenced',target_shard=excluded.target_shard,updated_at=now()`, m.slots, m.Target)
		return err
	})
}

// 独占锁与租约查询分为两条语句，避免锁等待前取得的快照遗漏刚提交的租约。
// 每轮检查后立即释放行锁，允许旧持有者结清。
func (m *transfer) seal(ctx context.Context, src *pgxpool.Pool, opts Options) error {
	deadline := time.Now().Add(opts.DrainTimeout)
	for {
		var active int
		err := pgx.BeginFunc(ctx, src, func(tx pgx.Tx) error {
			g, err := m.lock(ctx, tx)
			if err != nil {
				return err
			}
			if g.Move != m.id {
				return errors.New("reshard: source transfer changed")
			}
			if g.Phase == "sealed" {
				return nil
			}
			if g.Phase != "draining" {
				return errors.New("reshard: invalid source phase")
			}
			if err := tx.QueryRow(ctx, `SELECT count(*) FROM (
 SELECT session_id FROM work_items WHERE leased AND lease_expires>statement_timestamp()
 UNION ALL SELECT session_id FROM sandbox_items WHERE leased AND lease_expires>statement_timestamp()
 UNION ALL SELECT session_id FROM janitor_items WHERE leased AND lease_expires>statement_timestamp()
 UNION ALL SELECT session_id FROM effects WHERE reconcile_lease_until>statement_timestamp()
 UNION ALL SELECT session_id FROM model_streams WHERE status='active' AND lease_until>statement_timestamp()
 ) leases WHERE session_slot(session_id)=ANY($1)`, m.slots).Scan(&active); err != nil || active != 0 {
				return err
			}
			_, err = tx.Exec(ctx, "UPDATE slot_guards SET phase='sealed' WHERE slot=ANY($1)", m.slots)
			return err
		})
		if err != nil || active == 0 {
			return err
		}
		if !time.Now().Before(deadline) {
			return fmt.Errorf("reshard: %d active lease(s) did not drain within %s", active, opts.DrainTimeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(min(opts.PollInterval, time.Until(deadline))):
		}
	}
}

func (m *transfer) purge(ctx context.Context, src *pgxpool.Pool, tables []tableMeta, rep *Report) error {
	return pgx.BeginFunc(ctx, src, func(tx pgx.Tx) error {
		g, err := m.lock(ctx, tx)
		if err != nil {
			return err
		}
		if g.Move != m.id || g.Phase != "sealed" {
			return errors.New("reshard: cannot purge unsealed source")
		}
		// 临时状态只在本事务可见，其他写者等待后仍会读到 sealed。
		if _, err := tx.Exec(ctx, "UPDATE slot_guards SET phase='draining' WHERE slot=ANY($1)", m.slots); err != nil {
			return err
		}
		for i := len(tables) - 1; i >= 0; i-- {
			tm := tables[i]
			tag, err := tx.Exec(ctx, "DELETE FROM "+tm.name+" WHERE "+tm.filter(), m.slots)
			if err != nil {
				return fmt.Errorf("purge %s: %w", tm.name, err)
			}
			rep.PurgedRows[tm.name] = tag.RowsAffected()
		}
		_, err = tx.Exec(ctx, "UPDATE slot_guards SET phase='sealed' WHERE slot=ANY($1)", m.slots)
		return err
	})
}
