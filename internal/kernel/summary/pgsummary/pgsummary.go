// Package pgsummary 是摘要检查点与反向依赖的 PostgreSQL 实现。
package pgsummary

import (
	"context"
	"encoding/json"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

type Store struct {
	Pool  *pgxpool.Pool
	Clock clock.Clock
}

var _ summary.Store = Store{}

// 父摘要校验与级联在 Session 锁内执行，避免 Record 与失效交错留下仍可见的子摘要。
func (s Store) write(ctx context.Context, sid string, f func(pgx.Tx) error) error {
	tx, joined, err := pg.Tx(ctx, s.Pool)
	if err != nil {
		return err
	}
	write := func(tx pgx.Tx) error {
		if err := pg.LockSession(ctx, s.Pool, tx, sid); err != nil {
			return err
		}
		return f(tx)
	}
	if joined {
		return write(tx)
	}
	return pgx.BeginTxFunc(ctx, s.Pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, write)
}

func (s Store) Record(ctx context.Context, c summary.Checkpoint) error {
	if err := c.Validate(); err != nil {
		return err
	}
	if c.CreatedAt.IsZero() {
		c.CreatedAt = s.Clock.Now()
	}
	deps, err := json.Marshal(c.SourceDependencies)
	if err != nil {
		return err
	}
	parents := c.ParentSummaryIDs
	if parents == nil {
		parents = []string{}
	}
	return s.write(ctx, c.SessionID, func(tx pgx.Tx) error {
		if len(parents) > 0 {
			var exists bool
			var count int
			err := tx.QueryRow(ctx, `SELECT
				EXISTS (SELECT 1 FROM summary_checkpoints WHERE session_id = $1 AND summary_id = $2),
				(SELECT count(*) FROM summary_checkpoints
					WHERE session_id = $1 AND summary_id = ANY($3::text[]) AND invalidated_at IS NULL)`,
				c.SessionID, c.SummaryID, parents).Scan(&exists, &count)
			if err != nil {
				return err
			}
			if exists {
				return summary.ErrConflict
			}
			if count != len(parents) {
				return summary.ErrInvalid
			}
		}
		tag, err := tx.Exec(ctx, `INSERT INTO summary_checkpoints
			(session_id, summary_id, exec_id, biz_version, strategy_version, from_seq, through_seq,
			 summary_ref, source_deps_json, parent_summary_ids, created_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) ON CONFLICT DO NOTHING`,
			c.SessionID, c.SummaryID, c.ExecID, c.BizVersion, c.StrategyVersion, c.FromSeq, c.ThroughSeq,
			c.SummaryRef, deps, parents, c.CreatedAt)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return summary.ErrConflict
		}
		if len(parents)+len(c.SourceDependencies) == 0 {
			return nil
		}
		batch := &pgx.Batch{}
		queue := func(kind, id string, epoch uint64) {
			batch.Queue(`INSERT INTO summary_dependencies (session_id, summary_id, dep_kind, dep_id, dep_epoch, created_at)
				VALUES ($1,$2,$3,$4,$5,$6)`, c.SessionID, c.SummaryID, kind, id, epoch, c.CreatedAt)
		}
		for _, src := range c.SourceDependencies {
			queue(src.Kind, src.ID, src.Epoch)
		}
		for _, id := range parents {
			queue(summary.ParentKind, id, 0)
		}
		return tx.SendBatch(ctx, batch).Close()
	})
}

func (s Store) ListValid(ctx context.Context, sid string, through uint64) ([]summary.Checkpoint, error) {
	tx, joined, err := pg.Tx(ctx, s.Pool)
	if err != nil {
		return nil, err
	}
	query := s.Pool.Query
	if joined {
		query = tx.Query
	}
	rows, err := query(ctx, `SELECT summary_id, exec_id, biz_version, strategy_version, from_seq, through_seq,
		summary_ref, source_deps_json, parent_summary_ids, created_at FROM summary_checkpoints
		WHERE session_id = $1 AND through_seq <= $2 AND invalidated_at IS NULL
		ORDER BY through_seq, summary_id COLLATE "C"`, sid, min(through, math.MaxInt64))
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (summary.Checkpoint, error) {
		c := summary.Checkpoint{SessionID: sid}
		var deps []byte
		err := r.Scan(&c.SummaryID, &c.ExecID, &c.BizVersion, &c.StrategyVersion, &c.FromSeq, &c.ThroughSeq,
			&c.SummaryRef, &deps, &c.ParentSummaryIDs, &c.CreatedAt)
		if err == nil {
			err = json.Unmarshal(deps, &c.SourceDependencies)
		}
		return c, err
	})
}

func (s Store) CoversDeletions(deletions lifecycle.Deletions) bool {
	d, ok := deletions.(pglifecycle.Deletions)
	return ok && d.Pool == s.Pool
}

func (s Store) CoversLog(log eventlog.Log) bool {
	l, ok := log.(interface{ UsesPool(*pgxpool.Pool) bool })
	return ok && l.UsesPool(s.Pool)
}

// ListValidLive 在同一语句快照里核验会话版本、墓碑、用户注销、槽位围栏与摘要。
func (s Store) ListValidLive(ctx context.Context, scope lifecycle.Scope, through uint64) ([]summary.Checkpoint, bool, error) {
	tx, joined, err := pg.Tx(ctx, s.Pool)
	if err != nil {
		return nil, false, err
	}
	query := s.Pool.Query
	if joined {
		query = tx.Query
	}
	if through > math.MaxInt64 {
		return nil, false, eventlog.ErrConflict
	}
	args := append(pglifecycle.VisibilityArgs(scope), int64(through))
	rows, err := query(ctx, `WITH checked AS MATERIALIZED (`+pglifecycle.LiveHeadSQL+`)
    SELECT l.deleted, l.fenced, l.at_head, s.summary_id, s.exec_id, s.biz_version, s.strategy_version, s.from_seq, s.through_seq,
		s.summary_ref, s.source_deps_json, s.parent_summary_ids, s.created_at
	FROM checked l
	LEFT JOIN LATERAL (
		SELECT summary_id, exec_id, biz_version, strategy_version, from_seq, through_seq,
			summary_ref, source_deps_json, parent_summary_ids, created_at
		FROM summary_checkpoints
		WHERE session_id = $1 AND through_seq <= $6 AND invalidated_at IS NULL
		ORDER BY through_seq, summary_id COLLATE "C"
	) s ON l.at_head AND NOT l.deleted AND NOT l.fenced ORDER BY s.through_seq, s.summary_id COLLATE "C"`, args...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var deleted, fenced, atHead bool
	var out []summary.Checkpoint
	for rows.Next() {
		var id, execID, bizVer, stratVer, ref *string
		var fromSeq, throughSeq *uint64
		var deps []byte
		var parents []string
		var createdAt *time.Time
		if err := rows.Scan(&deleted, &fenced, &atHead, &id, &execID, &bizVer, &stratVer, &fromSeq, &throughSeq,
			&ref, &deps, &parents, &createdAt); err != nil {
			return nil, false, err
		}
		if fenced {
			return nil, false, shard.ErrSlotFenced
		}
		if !deleted && !atHead {
			return nil, false, eventlog.ErrConflict
		}
		if deleted || id == nil {
			continue
		}
		c := summary.Checkpoint{
			SessionID:        scope.SessionID,
			SummaryID:        *id,
			ExecID:           *execID,
			BizVersion:       *bizVer,
			StrategyVersion:  *stratVer,
			FromSeq:          *fromSeq,
			ThroughSeq:       *throughSeq,
			SummaryRef:       *ref,
			ParentSummaryIDs: parents,
			CreatedAt:        *createdAt,
		}
		if err := json.Unmarshal(deps, &c.SourceDependencies); err != nil {
			return nil, false, err
		}
		out = append(out, c)
	}
	return out, deleted, rows.Err()
}

const cascade = `
		UNION
		SELECT d.summary_id FROM affected a JOIN summary_dependencies d
			ON d.session_id = $1 AND d.dep_kind = 'summary' AND d.dep_id = a.id
	)
	UPDATE summary_checkpoints s SET invalidated_at = $2, invalidation_reason = $3
	FROM affected a WHERE s.session_id = $1 AND s.summary_id = a.id AND s.invalidated_at IS NULL`

func (s Store) InvalidateBySource(ctx context.Context, sid, kind, id string, epoch uint64, reason string) error {
	if kind == summary.ParentKind {
		return summary.ErrInvalid
	}
	// 一个 bigint 以上的下界使所有可存储版本失效。
	return s.invalidate(ctx, sid, reason, `SELECT summary_id FROM summary_dependencies
		WHERE session_id = $1 AND dep_kind = $4 AND dep_id = $5 AND (dep_epoch < $6 OR $7::boolean)`,
		kind, id, min(epoch, math.MaxInt64), epoch > math.MaxInt64)
}

func (s Store) InvalidateBySummary(ctx context.Context, sid, id, reason string) error {
	return s.invalidate(ctx, sid, reason, `SELECT $4::text`, id)
}

func (s Store) invalidate(ctx context.Context, sid, reason, roots string, args ...any) error {
	return s.write(ctx, sid, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `WITH RECURSIVE affected(id) AS (`+roots+cascade,
			append([]any{sid, s.Clock.Now(), reason}, args...)...)
		return err
	})
}

func (s Store) SweepInvalidated(ctx context.Context, sid string) error {
	return s.write(ctx, sid, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `WITH removed AS (
			DELETE FROM summary_checkpoints WHERE session_id = $1 AND invalidated_at IS NOT NULL RETURNING summary_id
		) DELETE FROM summary_dependencies d USING removed r WHERE d.session_id = $1 AND d.summary_id = r.summary_id`, sid)
		return err
	})
}

func (s Store) DeleteSession(ctx context.Context, sid string) error {
	return s.write(ctx, sid, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `DELETE FROM summary_dependencies WHERE session_id = $1`, sid); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `DELETE FROM summary_checkpoints WHERE session_id = $1`, sid)
		return err
	})
}

func (s Store) HasSession(ctx context.Context, sid string) (bool, error) {
	tx, joined, err := pg.Tx(ctx, s.Pool)
	if err != nil {
		return false, err
	}
	query := s.Pool.QueryRow
	if joined {
		query = tx.QueryRow
	}
	var found bool
	err = query(ctx, `SELECT EXISTS (SELECT 1 FROM summary_checkpoints WHERE session_id = $1)
		OR EXISTS (SELECT 1 FROM summary_dependencies WHERE session_id = $1)`, sid).Scan(&found)
	return found, err
}
