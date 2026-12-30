package a2a

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// ErrClaimMissing 表示效果没有仍有效的私有派发认领。
var ErrClaimMissing = errors.New("a2a: active claim required")

// claimTTL 同时是映射保留期。它必须长于审批有效期和所有允许的去重窗口。
const claimTTL = 24 * time.Hour

type Claim struct {
	JTI, EffectID, RemoteTaskID string
	ExpiresAt                   time.Time
}

type Store interface {
	Claim(context.Context, Claim) (Claim, bool, error)
	Get(context.Context, string, time.Time) (Claim, error)
	BindTask(context.Context, string, string, time.Time) error
	Prune(context.Context, time.Time) error
}

// MemStore 的零值可用。同一个实例可以在适配器重新装配后继续使用。
type MemStore struct {
	mu       sync.Mutex
	byEffect map[string]Claim
	byJTI    map[string]string
}

func (s *MemStore) Claim(ctx context.Context, c Claim) (Claim, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Claim{}, false, err
	}
	if prior, ok := s.byEffect[c.EffectID]; ok && prior.JTI == c.JTI {
		return prior, true, nil
	}
	if s.byJTI[c.JTI] != "" || s.byEffect[c.EffectID].JTI != "" {
		return Claim{}, false, adapter.ErrReplayConflict
	}
	if s.byEffect == nil {
		s.byEffect, s.byJTI = make(map[string]Claim), make(map[string]string)
	}
	s.byEffect[c.EffectID], s.byJTI[c.JTI] = c, c.EffectID
	return c, false, nil
}

func (s *MemStore) Get(ctx context.Context, effectID string, now time.Time) (Claim, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Claim{}, err
	}
	c := s.byEffect[effectID]
	if !now.Before(c.ExpiresAt) {
		return Claim{}, ErrClaimMissing
	}
	return c, nil
}

func (s *MemStore) BindTask(ctx context.Context, effectID, taskID string, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	c := s.byEffect[effectID]
	if !now.Before(c.ExpiresAt) {
		return ErrClaimMissing
	}
	if c.RemoteTaskID != "" && c.RemoteTaskID != taskID {
		return adapter.ErrReplayConflict
	}
	c.RemoteTaskID = taskID
	s.byEffect[effectID] = c
	return nil
}

func (s *MemStore) Prune(ctx context.Context, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	for id, c := range s.byEffect {
		if !now.Before(c.ExpiresAt) {
			delete(s.byEffect, id)
			delete(s.byJTI, c.JTI)
		}
	}
	return nil
}

// PGStore 只连接适配器自己的数据库，使用该数据库中的固定命名空间。
type PGStore struct{ pool *pgxpool.Pool }

func OpenPG(ctx context.Context, dsn string) (*PGStore, error) {
	pool, err := pg.Open(ctx, dsn, "")
	if err != nil {
		return nil, err
	}
	// 多个副本首次启动时串行初始化私有表。
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(631910928157)"); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS a2a_claims (
			jti text PRIMARY KEY,
			effect_id text NOT NULL UNIQUE,
			remote_task_id text NOT NULL DEFAULT '',
			expires_at timestamptz NOT NULL
		)`)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `CREATE INDEX IF NOT EXISTS a2a_claims_expires_at_idx ON a2a_claims (expires_at)`)
		return err
	})
	if err != nil {
		pool.Close()
		return nil, err
	}
	return &PGStore{pool: pool}, nil
}

func (s *PGStore) Close() { s.pool.Close() }

func (s *PGStore) Claim(ctx context.Context, c Claim) (Claim, bool, error) {
	tag, err := s.pool.Exec(ctx, `INSERT INTO a2a_claims (jti, effect_id, expires_at)
		VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`, c.JTI, c.EffectID, c.ExpiresAt)
	if err != nil || tag.RowsAffected() != 0 {
		return c, false, err
	}
	err = s.pool.QueryRow(ctx, `SELECT remote_task_id, expires_at FROM a2a_claims
		WHERE jti = $1 AND effect_id = $2`, c.JTI, c.EffectID).Scan(&c.RemoteTaskID, &c.ExpiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Claim{}, false, adapter.ErrReplayConflict
	}
	return c, err == nil, err
}

func (s *PGStore) Get(ctx context.Context, effectID string, now time.Time) (Claim, error) {
	c := Claim{EffectID: effectID}
	err := s.pool.QueryRow(ctx, `SELECT jti, remote_task_id, expires_at FROM a2a_claims
		WHERE effect_id = $1 AND expires_at > $2`, effectID, now).Scan(&c.JTI, &c.RemoteTaskID, &c.ExpiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Claim{}, ErrClaimMissing
	}
	return c, err
}

func (s *PGStore) BindTask(ctx context.Context, effectID, taskID string, now time.Time) error {
	var bound string
	err := s.pool.QueryRow(ctx, `UPDATE a2a_claims
		SET remote_task_id = CASE WHEN remote_task_id = '' THEN $2 ELSE remote_task_id END
		WHERE effect_id = $1 AND expires_at > $3 RETURNING remote_task_id`, effectID, taskID, now).Scan(&bound)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrClaimMissing
	}
	if err == nil && bound != taskID {
		return adapter.ErrReplayConflict
	}
	return err
}

const a2aPruneBatchSize = 5000

func (s *PGStore) Prune(ctx context.Context, now time.Time) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		tag, err := s.pool.Exec(ctx, `WITH dead AS (
			SELECT ctid FROM a2a_claims WHERE expires_at <= $1 LIMIT $2
		) DELETE FROM a2a_claims c USING dead WHERE c.ctid = dead.ctid`, now, a2aPruneBatchSize)
		if err != nil {
			return err
		}
		if tag.RowsAffected() < a2aPruneBatchSize {
			return nil
		}
	}
}

// AdaptClaimStore adapts an spi/storage.ClaimStore into an a2a.Store.
func AdaptClaimStore(s storage.ClaimStore) Store {
	if s == nil {
		return nil
	}
	return spiClaimAdapter{store: s}
}

type spiClaimAdapter struct {
	store storage.ClaimStore
}

func (a spiClaimAdapter) Claim(ctx context.Context, c Claim) (Claim, bool, error) {
	got, dup, err := a.store.Claim(ctx, storage.Claim{
		JTI: c.JTI, EffectID: c.EffectID, RemoteTaskID: c.RemoteTaskID, ExpiresAt: c.ExpiresAt,
	})
	if errors.Is(err, storage.ErrReplayConflict) {
		return Claim{}, false, adapter.ErrReplayConflict
	}
	if err != nil {
		return Claim{}, false, err
	}
	return Claim{
		JTI: got.JTI, EffectID: got.EffectID, RemoteTaskID: got.RemoteTaskID, ExpiresAt: got.ExpiresAt,
	}, dup, nil
}

func (a spiClaimAdapter) Get(ctx context.Context, effectID string, now time.Time) (Claim, error) {
	got, err := a.store.Get(ctx, effectID, now)
	if errors.Is(err, storage.ErrClaimMissing) {
		return Claim{}, ErrClaimMissing
	}
	if err != nil {
		return Claim{}, err
	}
	return Claim{
		JTI: got.JTI, EffectID: got.EffectID, RemoteTaskID: got.RemoteTaskID, ExpiresAt: got.ExpiresAt,
	}, nil
}

func (a spiClaimAdapter) BindTask(ctx context.Context, effectID, taskID string, now time.Time) error {
	err := a.store.BindTask(ctx, effectID, taskID, now)
	switch {
	case errors.Is(err, storage.ErrClaimMissing):
		return ErrClaimMissing
	case errors.Is(err, storage.ErrReplayConflict):
		return adapter.ErrReplayConflict
	default:
		return err
	}
}

func (a spiClaimAdapter) Prune(ctx context.Context, now time.Time) error {
	return a.store.Prune(ctx, now)
}

// AsSPIClaimStore wraps an a2a.Store (with optional closeFn) as an spi/storage.ClaimStore.
func AsSPIClaimStore(s Store, closeFn func()) storage.ClaimStore {
	return a2aSPIClaimStore{store: s, closeFn: closeFn}
}

type a2aSPIClaimStore struct {
	store   Store
	closeFn func()
}

func (a a2aSPIClaimStore) Claim(ctx context.Context, c storage.Claim) (storage.Claim, bool, error) {
	got, dup, err := a.store.Claim(ctx, Claim{
		JTI: c.JTI, EffectID: c.EffectID, RemoteTaskID: c.RemoteTaskID, ExpiresAt: c.ExpiresAt,
	})
	if errors.Is(err, adapter.ErrReplayConflict) {
		return storage.Claim{}, false, storage.ErrReplayConflict
	}
	if err != nil {
		return storage.Claim{}, false, err
	}
	return storage.Claim{
		JTI: got.JTI, EffectID: got.EffectID, RemoteTaskID: got.RemoteTaskID, ExpiresAt: got.ExpiresAt,
	}, dup, nil
}

func (a a2aSPIClaimStore) Get(ctx context.Context, effectID string, now time.Time) (storage.Claim, error) {
	got, err := a.store.Get(ctx, effectID, now)
	if errors.Is(err, ErrClaimMissing) {
		return storage.Claim{}, storage.ErrClaimMissing
	}
	if err != nil {
		return storage.Claim{}, err
	}
	return storage.Claim{
		JTI: got.JTI, EffectID: got.EffectID, RemoteTaskID: got.RemoteTaskID, ExpiresAt: got.ExpiresAt,
	}, nil
}

func (a a2aSPIClaimStore) BindTask(ctx context.Context, effectID, taskID string, now time.Time) error {
	err := a.store.BindTask(ctx, effectID, taskID, now)
	switch {
	case errors.Is(err, ErrClaimMissing):
		return storage.ErrClaimMissing
	case errors.Is(err, adapter.ErrReplayConflict):
		return storage.ErrReplayConflict
	default:
		return err
	}
}

func (a a2aSPIClaimStore) Prune(ctx context.Context, now time.Time) error {
	return a.store.Prune(ctx, now)
}

func (a a2aSPIClaimStore) Close() error {
	if a.closeFn != nil {
		a.closeFn()
	}
	return nil
}
