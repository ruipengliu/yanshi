// Package pglog 是 eventlog.Log 的 PostgreSQL 实现。
//
// 乐观并发由主键 (session_id, seq) 保证：并发追加同一 seq 时只有一个事务成功，
// 其余因唯一约束冲突得到 ErrConflict。
package pglog

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/pgqueue"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

type indexWriter interface {
	IndexAppend(context.Context, string, uint64, []*v1.Event) error
	DeleteSession(context.Context, string) error
}

type Log struct {
	pool         *pgxpool.Pool
	notifier     *pg.Notifier
	inputs       eventlog.InputIndexStore
	interactions eventlog.InteractionIndexStore
}

func New(pool *pgxpool.Pool, n *pg.Notifier) *Log {
	n.WarmTopic(pg.TopicEvents)
	return &Log{pool: pool, notifier: n}
}

// WithInputIndex 在装配日志时设置索引。
func (l *Log) WithInputIndex(inputs eventlog.InputIndexStore) *Log {
	l.inputs = inputs
	return l
}

func (l *Log) WithInteractionIndex(index eventlog.InteractionIndexStore) *Log {
	l.interactions = index
	return l
}

func (l *Log) InputIndex() eventlog.InputIndexStore { return l.inputs }

func (l *Log) InteractionIndex() eventlog.InteractionIndexStore { return l.interactions }

// Pools returns the underlying SQL and notification pools so built-in
// strategies such as pg-live can share connections without opening duplicates.
func (l *Log) Pools() (sqlPool, listenPool *pgxpool.Pool) {
	if l == nil {
		return nil, nil
	}
	if l.notifier != nil && l.notifier.Pool() != nil {
		return l.pool, l.notifier.Pool()
	}
	return l.pool, l.pool
}

func (l *Log) indexAppend(ctx context.Context, tx pgx.Tx, sid string, expected uint64, events []*v1.Event) error {
	ctx = pg.WithTx(ctx, l.pool, tx)
	for _, index := range []any{l.inputs, l.interactions} {
		if w, ok := index.(indexWriter); ok {
			if err := w.IndexAppend(ctx, sid, expected, events); err != nil {
				return err
			}
		}
	}
	return nil
}

// 订阅键只供路由，既不落盘原始会话标识，也不让超长或带冒号的键改变通知格式。
func eventKey(sid string) string {
	sum := sha256.Sum256([]byte(sid))
	return hex.EncodeToString(sum[:])
}

func (l *Log) noteCommitted(ctx context.Context, joined bool, sessionID string, endSeq uint64, wakeTable string) {
	notify := func() {
		l.notifier.NoteCommitted(pg.TopicEvents, eventKey(sessionID), endSeq)
		if wakeTable != "" {
			l.notifier.SignalLocal(pg.TopicWork, wakeTable)
		}
	}
	if !joined {
		notify()
		return
	}
	pg.OnSessionTxCommit(ctx, l.pool, notify)
}

var _ eventlog.Log = (*Log)(nil)

func (l *Log) Append(ctx context.Context, scope lifecycle.Scope, expectedSeq uint64, envelopes []outbox.Envelope, events ...*v1.Event) (uint64, error) {
	return l.appendBatch(ctx, appendBatch{scope: scope, expected: expectedSeq, events: events, envelopes: envelopes})
}

// Waking 将日志、入队、到期表恢复与通知绑定到同一个事务。
func (l *Log) Waking(q *pgqueue.Queue) eventlog.WakingLog { return waking{l: l, q: q} }

type waking struct {
	l *Log
	q *pgqueue.Queue
}

func (w waking) AppendAndEnqueue(ctx context.Context, scope lifecycle.Scope, expectedSeq uint64, wake workqueue.Wake, envelopes []outbox.Envelope, events ...*v1.Event) (uint64, error) {
	if err := wake.Validate(); err != nil {
		return 0, err
	}
	if w.q == nil || !w.q.UsesPool(w.l.pool) {
		return 0, fmt.Errorf("pglog: waking queue belongs to another pool")
	}
	return w.l.appendBatch(ctx, appendBatch{scope: scope, expected: expectedSeq, events: events, envelopes: envelopes, queue: w.q, wake: wake})
}

type appendBatch struct {
	scope     lifecycle.Scope
	expected  uint64
	events    []*v1.Event
	envelopes []outbox.Envelope
	queue     *pgqueue.Queue
	wake      workqueue.Wake
}

// 所有追加都使用同一条事件写入语句。索引变化复杂时在同一事务内补写索引，
// 不能再维护一套独立的围栏、墓碑、队列、信封或提交通知逻辑。
func (l *Log) appendBatch(ctx context.Context, a appendBatch) (uint64, error) {
	tx, joined, err := pg.Tx(ctx, l.pool)
	if err != nil {
		return 0, err
	}
	if err := eventlog.ValidateAppend(a.scope, a.expected, len(a.events), a.envelopes); err != nil {
		return 0, err
	}
	if a.expected > math.MaxInt64-uint64(len(a.events)) {
		return 0, fmt.Errorf("pglog: sequence overflows int64")
	}
	rows, err := marshal(a.scope.SessionID, a.expected, a.events)
	if err != nil {
		return 0, err
	}
	ip, xp, inline := l.planCTE(a.scope.SessionID, a.expected, a.events)
	if !inline {
		ip, xp = inputPlan{}, interPlan{}
	}
	txCtx := ctx
	switch {
	case a.queue != nil:
		txCtx, tx, joined, err = a.queue.JoinOrBeginEnqueue(ctx, a.scope.SessionID)
	case !inline && !joined:
		tx, err = l.pool.Begin(ctx)
		if err == nil {
			txCtx = pg.WithTx(ctx, l.pool, tx)
		}
	}
	if err != nil {
		return 0, err
	}
	if tx != nil && !joined {
		defer func() { _ = tx.Rollback(txCtx) }()
	}
	if a.wake.Enabled() {
		// 此时已持有会话锁。重试先找回原回执，不必排队等待共享的准入名额。
		// 写入语句仍检查序号和删除屏障。
		head, err := l.head(pg.WithTx(txCtx, l.pool, tx), a.scope.SessionID)
		if err != nil {
			return 0, err
		}
		if head != a.expected {
			return 0, eventlog.ErrConflict
		}
		if err := a.queue.CheckCapacity(txCtx, tx, a.scope.SessionID, a.wake); err != nil {
			return 0, err
		}
	}
	claimable, err := l.writeBatch(txCtx, tx, a, rows, ip, xp)
	if err == nil && !inline {
		err = l.indexAppend(txCtx, tx, a.scope.SessionID, a.expected, a.events)
	}
	if err == nil && tx != nil && !joined {
		err = tx.Commit(txCtx)
	}
	next, err := l.appended(a.scope.SessionID, a.expected, a.events, err)
	if err == nil {
		var wakeTable string
		if claimable && a.queue != nil {
			wakeTable = a.queue.Table()
		}
		l.noteCommitted(txCtx, joined, a.scope.SessionID, next, wakeTable)
	}
	return next, err
}

// ErrUnsupportedEventSchema 表示事件行的 schema_version 不是当前纯 v1 格式。
var ErrUnsupportedEventSchema = tracing.NewError("eventlog_unsupported_schema", "pglog: unsupported event schema version")

const eventSchemaVersion int16 = 1

// marshal 序列化 events。构造浅副本以填入 Session 与 seq，不原地改写调用方事件；
// 成功后才在 appended 中写回，确保冲突重试或并发读取安全无竞态。
func marshal(sessionID string, expectedSeq uint64, events []*v1.Event) ([][]byte, error) {
	rows := make([][]byte, len(events))
	for i, e := range events {
		cp := &v1.Event{
			Id:        e.Id,
			SessionId: sessionID,
			Seq:       expectedSeq + uint64(i) + 1,
			Time:      e.Time,
			Envelope:  e.Envelope,
			Payload:   e.Payload,
		}
		if unknown := e.ProtoReflect().GetUnknown(); len(unknown) > 0 {
			cp.ProtoReflect().SetUnknown(unknown)
		}
		b, err := proto.Marshal(cp)
		if err != nil {
			return nil, err
		}
		rows[i] = b
	}
	return rows, nil
}

// appended 把追加语句的结果转换为 Append 的返回值：没有插入任何行（末尾不是 expectedSeq）或主键冲突都是 ErrConflict。
func (l *Log) appended(sessionID string, expectedSeq uint64, events []*v1.Event, err error) (uint64, error) {
	if errors.Is(err, pgx.ErrNoRows) || pg.IsUniqueViolation(err) {
		return 0, eventlog.ErrConflict
	}
	if err != nil {
		return 0, err
	}
	for i, e := range events {
		e.SessionId, e.Seq = sessionID, expectedSeq+uint64(i)+1
	}
	return expectedSeq + uint64(len(events)), nil
}

// eventRow 只在当前行有效。普通读取、快照恢复和增量同步都按实际行键核对消息身份。
// 下一次 Next 或 Close 会使 DriverBytes 失效，返回的消息必须持有自己的字节。
type eventRow struct {
	seq    pgtype.Int8
	data   pgtype.DriverBytes
	schema pgtype.Int2
}

func (row *eventRow) decode(sessionID string, expected uint64) (*v1.Event, error) {
	if !row.schema.Valid || row.schema.Int16 != eventSchemaVersion {
		return nil, fmt.Errorf("%w: got %d, want %d", ErrUnsupportedEventSchema, row.schema.Int16, eventSchemaVersion)
	}
	if !row.seq.Valid || row.seq.Int64 <= 0 || uint64(row.seq.Int64) != expected {
		return nil, fmt.Errorf("pglog: non-contiguous event rows: %w", eventlog.ErrInvalidPage)
	}
	e := &v1.Event{}
	if err := (proto.UnmarshalOptions{NoLazyDecoding: true}).Unmarshal(row.data, e); err != nil {
		return nil, fmt.Errorf("decode event: %w", err)
	}
	if e.GetSessionId() != sessionID || e.GetSeq() != expected {
		return nil, errors.New("pglog: event identity differs from row")
	}
	return e, nil
}

func (l *Log) Read(ctx context.Context, sessionID string, after uint64, limit int) ([]*v1.Event, error) {
	if after > math.MaxInt64 {
		return nil, fmt.Errorf("pglog: cursor sequence overflows int64")
	}
	tx, joined, err := pg.Tx(ctx, l.pool)
	if err != nil {
		return nil, err
	}
	query := l.pool.Query
	if joined {
		query = tx.Query
	}
	q := `SELECT seq, data, schema_version FROM events WHERE session_id = $1 AND seq > $2 ORDER BY seq`
	args := []any{sessionID, int64(after)}
	if limit > 0 {
		q += ` LIMIT $3`
		args = append(args, limit)
	}
	rows, err := query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	var row eventRow
	dest := []any{&row.seq, &row.data, &row.schema}
	expected := after
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (*v1.Event, error) {
		if err := r.Scan(dest...); err != nil {
			return nil, err
		}
		expected++
		return row.decode(sessionID, expected)
	})
}

// ReadCreations 保留空日志的位置，一页只往返一次。读取实际首项，不能把缺少序号 1 的残缺日志当作空日志。
func (l *Log) ReadCreations(ctx context.Context, ids []string) ([]*v1.Event, error) {
	tx, joined, err := pg.Tx(ctx, l.pool)
	if err != nil {
		return nil, err
	}
	query := l.pool.Query
	if joined {
		query = tx.Query
	}
	rows, err := query(ctx, `SELECT k.sid, e.seq, e.data, e.schema_version
		FROM unnest($1::text[]) WITH ORDINALITY AS k(sid,ord)
		LEFT JOIN LATERAL (
			SELECT seq, data, schema_version FROM events WHERE session_id=k.sid ORDER BY seq LIMIT 1
		) AS e ON true ORDER BY k.ord`, ids)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (*v1.Event, error) {
		var sid string
		var row eventRow
		if err := r.Scan(&sid, &row.seq, &row.data, &row.schema); err != nil {
			return nil, err
		}
		if !row.seq.Valid {
			return nil, nil
		}
		if row.seq.Int64 > 1 {
			return nil, eventlog.ErrPruned
		}
		return row.decode(sid, 1)
	})
}

func (l *Log) head(ctx context.Context, sessionID string) (uint64, error) {
	tx, joined, err := pg.Tx(ctx, l.pool)
	if err != nil {
		return 0, err
	}
	query := l.pool.QueryRow
	if joined {
		query = tx.QueryRow
	}
	var head int64
	err = query(ctx, `SELECT coalesce((SELECT max(seq) FROM events WHERE session_id = $1), 0)`, sessionID).Scan(&head)
	if err != nil {
		return 0, err
	}
	if head < 0 {
		return 0, fmt.Errorf("pglog: negative head sequence")
	}
	return uint64(head), nil
}

func (l *Log) Wait(ctx context.Context, sessionID string, after uint64) (uint64, error) {
	_, joined, err := pg.Tx(ctx, l.pool)
	if err != nil {
		return 0, err
	}
	if joined {
		// 通知只在提交后可见，先检查当前事务内尚未提交的事件。
		head, err := l.head(ctx, sessionID)
		if err != nil || head > after {
			return head, err
		}
	}
	return l.notifier.WaitAbove(ctx, pg.TopicEvents, eventKey(sessionID), after, func(ctx context.Context) (uint64, error) {
		return l.head(ctx, sessionID)
	})
}

func (l *Log) Delete(ctx context.Context, sessionID string) error {
	const deleteEvents = `DELETE FROM events WHERE session_id = $1`
	if l.inputs == nil && l.interactions == nil {
		_, err := pg.Exec(ctx, l.pool, deleteEvents, sessionID)
		return err
	}
	tx, joined, err := pg.Tx(ctx, l.pool)
	if err != nil {
		return err
	}
	remove := func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, deleteEvents, sessionID); err != nil {
			return err
		}
		ctx := pg.WithTx(ctx, l.pool, tx)
		for _, index := range []any{l.inputs, l.interactions} {
			if w, ok := index.(indexWriter); ok {
				if err := w.DeleteSession(ctx, sessionID); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if joined {
		return remove(tx)
	}
	return pgx.BeginFunc(ctx, l.pool, remove)
}

// HeadHint 来自本进程收到的提交通知（pg.Notifier 的缓存）。
func (l *Log) HeadHint(sessionID string) (uint64, bool) {
	return l.notifier.Latest(pg.TopicEvents, eventKey(sessionID))
}
