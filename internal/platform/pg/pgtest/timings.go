package pgtest

import (
	"context"
	"errors"
	"maps"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Timings 只保留按开始阶段、固定操作和结果聚合的计数与最大耗时。
// 不保留 SQL、参数、连接身份或错误原文。只在故障演练和并发准入诊断中启用。
type Timings struct {
	mu     sync.Mutex
	phase  string
	values map[string]Timing
}

type Timing struct {
	Count int   `json:"count"`
	MaxUS int64 `json:"max_us"`
}

func (t *Timings) SetPhase(name string) {
	t.mu.Lock()
	t.phase = name
	t.mu.Unlock()
}

func (t *Timings) Snapshot() map[string]Timing {
	t.mu.Lock()
	defer t.mu.Unlock()
	return maps.Clone(t.values)
}

type started struct {
	key string
	at  time.Time
}

type startKey struct{}

func (t *Timings) start(ctx context.Context, op string) context.Context {
	t.mu.Lock()
	phase := t.phase
	t.mu.Unlock()
	return context.WithValue(ctx, startKey{}, started{phase + "/" + op, time.Now()})
}

func (t *Timings) finish(ctx context.Context, err error) {
	start, ok := ctx.Value(startKey{}).(started)
	if !ok {
		return
	}
	elapsed := time.Since(start.at).Microseconds()
	status := "ok"
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		status = "timeout"
	case errors.Is(err, context.Canceled):
		status = "canceled"
	case err != nil:
		status = "error"
	}
	key := start.key + "/" + status
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.values == nil {
		t.values = make(map[string]Timing)
	}
	v := t.values[key]
	v.Count++
	v.MaxUS = max(v.MaxUS, elapsed)
	t.values[key] = v
}

// 单条语句中可能同时包含读写和围栏校验。分类仅用于定位等待所在的调用。
func operation(sql string) string {
	switch sql {
	case "begin", "BEGIN":
		return "begin"
	case "commit", "COMMIT":
		return "commit"
	case "rollback", "ROLLBACK":
		return "rollback"
	}
	switch {
	case strings.Contains(sql, "yanshi_lock_session("):
		return "session_lock"
	case strings.Contains(sql, "pg_try_advisory_xact_lock(") && strings.Contains(sql, ":cap:"):
		return "admission_try"
	case strings.Contains(sql, ":cap:"):
		return "admission_wait"
	case strings.Contains(sql, "FROM work_items") && strings.Contains(sql, "LIMIT 1 OFFSET"):
		return "admission_count"
	case strings.Contains(sql, "INSERT INTO events"):
		return "append"
	case strings.Contains(sql, "coalesce(max(seq), 0) FROM events"):
		return "head"
	case strings.Contains(sql, "FROM session_snapshots"):
		return "projection"
	case strings.Contains(sql, "pg_is_in_recovery()"):
		return "writer_check"
	case strings.Contains(sql, "FROM slot_fences"):
		return "fence_check"
	}
	return "other"
}

func (t *Timings) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	return t.start(ctx, operation(d.SQL))
}
func (t *Timings) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryEndData) {
	t.finish(ctx, d.Err)
}

func (t *Timings) TraceConnectStart(ctx context.Context, _ pgx.TraceConnectStartData) context.Context {
	return t.start(ctx, "connect")
}
func (t *Timings) TraceConnectEnd(ctx context.Context, d pgx.TraceConnectEndData) {
	t.finish(ctx, d.Err)
}

func (t *Timings) TraceAcquireStart(ctx context.Context, _ *pgxpool.Pool, _ pgxpool.TraceAcquireStartData) context.Context {
	return t.start(ctx, "acquire")
}
func (t *Timings) TraceAcquireEnd(ctx context.Context, _ *pgxpool.Pool, d pgxpool.TraceAcquireEndData) {
	t.finish(ctx, d.Err)
}

func (t *Timings) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	return t.start(ctx, "batch")
}
func (*Timings) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}
func (t *Timings) TraceBatchEnd(ctx context.Context, _ *pgx.Conn, d pgx.TraceBatchEndData) {
	t.finish(ctx, d.Err)
}
