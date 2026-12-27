// Package pglog 是 eventlog.Log 的 PostgreSQL 实现。
//
// 乐观并发由主键 (session_id, seq) 保证：并发追加同一 seq 时只有一个事务成功，
// 其余因唯一约束冲突得到 ErrConflict。
package pglog

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/pgoutbox"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/inputindex"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/pgqueue"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

type indexWriter interface {
	IndexAppend(context.Context, string, uint64, []*v2.Event) error
	DeleteSession(context.Context, string) error
}

type Log struct {
	pool         *pgxpool.Pool
	notifier     *pg.Notifier
	inputs       inputindex.Store
	interactions interaction.Store
}

func New(pool *pgxpool.Pool, n *pg.Notifier) *Log {
	n.WarmTopic(pg.TopicEvents)
	return &Log{pool: pool, notifier: n}
}

// WithInputIndex 在装配日志时设置索引。
func (l *Log) WithInputIndex(inputs inputindex.Store) *Log {
	l.inputs = inputs
	return l
}

func (l *Log) WithInteractionIndex(index interaction.Store) *Log {
	l.interactions = index
	return l
}

func (l *Log) InputIndex() inputindex.Store { return l.inputs }

func (l *Log) InteractionIndex() interaction.Store { return l.interactions }

func (l *Log) indexAppend(ctx context.Context, tx pgx.Tx, sid string, expected uint64, events []*v2.Event) error {
	ctx = pg.WithTx(ctx, l.pool, tx)
	for _, index := range []indexWriter{l.inputs, l.interactions} {
		if index != nil {
			if err := index.IndexAppend(ctx, sid, expected, events); err != nil {
				return err
			}
		}
	}
	return nil
}

func (l *Log) noteCommitted(ctx context.Context, joined bool, sessionID string, endSeq uint64) {
	if !joined {
		l.notifier.NoteCommitted(pg.TopicEvents, sessionID, endSeq)
		return
	}
	pg.OnSessionTxCommit(ctx, l.pool, func() {
		l.notifier.NoteCommitted(pg.TopicEvents, sessionID, endSeq)
	})
}

var _ eventlog.Log = (*Log)(nil)

func (l *Log) Append(ctx context.Context, sessionID string, expectedSeq uint64, envelopes []outbox.Envelope, events ...*v2.Event) (uint64, error) {
	tx, joined, err := pg.Tx(ctx, l.pool)
	if err != nil {
		return 0, err
	}
	if err := outbox.ValidateAppend(sessionID, expectedSeq, len(events), envelopes); err != nil {
		return 0, err
	}
	if len(events) == 0 {
		return expectedSeq, nil
	}
	rows, err := marshal(sessionID, expectedSeq, events)
	if err != nil {
		return 0, err
	}
	if expectedSeq > math.MaxInt64 {
		return 0, fmt.Errorf("pglog: expected sequence overflows int64")
	}
	if handled, next, err := l.tryAppendCTE(ctx, tx, joined, sessionID, expectedSeq, rows, events, envelopes, nil, workqueue.Wake{}); handled {
		if err == nil && joined {
			l.noteCommitted(ctx, true, sessionID, next)
		}
		return next, err
	}
	// 事件与信封共用事务；出站失败或槽位被围栏冻结时事件与通知均不落库。
	if !joined {
		tx, err = l.pool.Begin(ctx)
		if err != nil {
			return 0, err
		}
		defer func() { _ = tx.Rollback(ctx) }()
	}
	var fenced bool
	var inserted int64
	err = tx.QueryRow(ctx, `
		WITH fence AS (
			SELECT ($6::int >= 0 AND EXISTS (SELECT 1 FROM slot_fences WHERE slot = $6 AND state = 'fenced')) AS fenced
		),
		ins AS (`+insertSQL+`),
		n AS (SELECT count(*) AS c FROM ins)
		SELECT (SELECT fenced FROM fence), n.c,
			CASE WHEN n.c > 0 THEN pg_notify($4, $5) END
		FROM n`,
		sessionID, int64(expectedSeq), rows, l.notifier.Channel(pg.TopicEvents, sessionID),
		pg.SafeNotifyPayload(fmt.Sprintf("%s:%d", sessionID, expectedSeq+uint64(len(events)))),
		pg.SessionSlotArg(sessionID),
	).Scan(&fenced, &inserted, nil)
	if err == nil && fenced {
		return 0, shard.ErrSlotFenced
	}
	if err == nil && inserted == 0 {
		return 0, eventlog.ErrConflict
	}
	if err == nil {
		err = pgoutbox.Insert(ctx, tx, envelopes, l.notifier)
	}
	if err == nil {
		err = l.indexAppend(ctx, tx, sessionID, expectedSeq, events)
	}
	if err == nil && !joined {
		err = tx.Commit(ctx)
	}
	next, err := l.appended(sessionID, expectedSeq, events, err)
	if err == nil {
		l.noteCommitted(ctx, joined, sessionID, next)
	}
	return next, err
}

// ErrUnsupportedEventSchema 表示事件行的 schema_version 不是当前纯 v2 格式。
var ErrUnsupportedEventSchema = errors.New("pglog: unsupported event schema version")

const eventSchemaVersion int16 = 2

// insertSQL 只在槽位未冻结且日志末尾是 expectedSeq 时插入事件；并发的同 seq 追加由主键冲突裁决。
// 参数：$1 session_id、$2 expectedSeq、$3 序列化的事件，依赖上层 CTE fence。
const insertSQL = `
	INSERT INTO events (session_id, seq, data, schema_version)
	SELECT $1, $2 + t.ord, t.d, 2 FROM unnest($3::bytea[]) WITH ORDINALITY AS t(d, ord)
	WHERE NOT (SELECT fenced FROM fence)
	  AND (SELECT coalesce(max(seq), 0) FROM events WHERE session_id = $1) = $2
	RETURNING 1`

// marshal 序列化 events。序列化时临时填入 Session 与 seq，成功后才写回调用方的事件（appended）：冲突时调用方
// 同步后以同一批事件重试，留下的旧 seq 会使重试校验失败（与 memlog 一致，eventlogtest 检查）。
func marshal(sessionID string, expectedSeq uint64, events []*v2.Event) ([][]byte, error) {
	rows := make([][]byte, len(events))
	for i, e := range events {
		sid, seq := e.SessionId, e.Seq
		e.SessionId, e.Seq = sessionID, expectedSeq+uint64(i)+1
		b, err := proto.Marshal(e)
		e.SessionId, e.Seq = sid, seq
		if err != nil {
			return nil, err
		}
		rows[i] = b
	}
	return rows, nil
}

// appended 把追加语句的结果转换为 Append 的返回值：没有插入任何行（末尾不是 expectedSeq）或主键冲突都是 ErrConflict。
func (l *Log) appended(sessionID string, expectedSeq uint64, events []*v2.Event, err error) (uint64, error) {
	if errors.Is(err, pgx.ErrNoRows) || pg.IsUniqueViolation(err) {
		return 0, eventlog.ErrConflict
	}
	if err != nil {
		return 0, pg.SlotError(err)
	}
	for i, e := range events {
		e.SessionId, e.Seq = sessionID, expectedSeq+uint64(i)+1
	}
	return expectedSeq + uint64(len(events)), nil
}

// Waking 返回日志与 q 的原子组合（eventlog.WakingLog）：到期表恢复、追加、入队与通知在同一事务中提交。
// q 必须与日志使用同一个数据库。
func (l *Log) Waking(q *pgqueue.Queue) eventlog.WakingLog { return waking{l: l, q: q} }

type waking struct {
	l *Log
	q *pgqueue.Queue
}

func (w waking) AppendAndEnqueue(ctx context.Context, sessionID string, expectedSeq uint64, wake workqueue.Wake, envelopes []outbox.Envelope, events ...*v2.Event) (uint64, error) {
	if err := wake.Validate(len(events)); err != nil {
		return 0, err
	}
	class := wake.Class
	if !w.q.UsesPool(w.l.pool) {
		return 0, fmt.Errorf("pglog: waking queue belongs to another pool")
	}
	if err := outbox.ValidateAppend(sessionID, expectedSeq, len(events), envelopes); err != nil {
		return 0, err
	}
	if len(events) == 0 {
		return expectedSeq, w.q.Enqueue(ctx, sessionID, class)
	}
	rows, err := marshal(sessionID, expectedSeq, events)
	if err != nil {
		return 0, err
	}
	if expectedSeq > math.MaxInt64 {
		return 0, fmt.Errorf("pglog: expected sequence overflows int64")
	}
	tx, joined, err := w.q.JoinOrBeginEnqueue(ctx, sessionID)
	if err != nil {
		return 0, err
	}
	if !joined {
		defer func() { _ = tx.Rollback(ctx) }()
	}
	if wake.Enabled() {
		if err := w.q.CheckCapacity(ctx, tx, sessionID, wake); err != nil {
			if errors.Is(err, workqueue.ErrFull) {
				// 重试可能与第一次提交并发。若日志已前进，先重算以找回已提交的回执。
				head, readErr := w.l.head(pg.WithTx(ctx, w.l.pool, tx), sessionID)
				if readErr != nil {
					return 0, readErr
				}
				if head != expectedSeq {
					return 0, eventlog.ErrConflict
				}
			}
			return 0, err
		}
	}
	if handled, next, err := w.l.tryAppendCTE(ctx, tx, joined, sessionID, expectedSeq, rows, events, envelopes, w.q, wake); handled {
		if err == nil && !joined {
			err = tx.Commit(ctx)
		}
		if err == nil {
			w.l.noteCommitted(ctx, joined, sessionID, next)
		}
		return next, err
	}
	// 入队只在插入了事件时发生（up 读 ins 的行数）；槽位围栏或主键冲突使整条语句不提交入队与通知。
	workCh, workPayload := w.q.NotifyArgs(sessionID)
	upRows := `SELECT $1::text, $8::text, $9::smallint, $10::timestamptz, $2::bigint + n.c, $12::bytea FROM n WHERE n.c > 0`
	var dueCTE, upsert string
	if w.q.UsesSessionsTable() {
		dueCTE = `cleared_due AS (
			DELETE FROM work_dues WHERE session_id = $1 AND (SELECT c FROM n) > 0 RETURNING ord, due_at
		),`
		upsert = w.q.UpsertWithDuesSQL(upRows, "cleared_due")
	} else {
		upsert = w.q.UpsertSQL(upRows)
	}
	var fenced bool
	var inserted int64
	err = tx.QueryRow(ctx, `
		WITH fence AS (
			SELECT ($11::int >= 0 AND EXISTS (SELECT 1 FROM slot_fences WHERE slot = $11 AND state = 'fenced')) AS fenced
		),
		ins AS (`+insertSQL+`),
		n AS (SELECT count(*) AS c FROM ins),
		`+dueCTE+`
		up AS (`+upsert+`)
		SELECT (SELECT fenced FROM fence), n.c,
			CASE WHEN n.c > 0 THEN pg_notify($4, $5) END,
			(SELECT pg_notify($6, $7) FROM up WHERE up.claimable)
		FROM n`,
		sessionID, int64(expectedSeq), rows, w.l.notifier.Channel(pg.TopicEvents, sessionID),
		pg.SafeNotifyPayload(fmt.Sprintf("%s:%d", sessionID, expectedSeq+uint64(len(events)))), workCh, workPayload,
		class.BusinessLine, int16(class.Priority), w.q.Now(), pg.SessionSlotArg(sessionID), wake.UserTag.Bytes(),
	).Scan(&fenced, &inserted, nil, nil)
	if err == nil && fenced {
		return 0, shard.ErrSlotFenced
	}
	if err == nil && inserted == 0 {
		return 0, eventlog.ErrConflict
	}
	if err == nil {
		err = pgoutbox.Insert(ctx, tx, envelopes, w.l.notifier)
	}
	if err == nil {
		err = w.l.indexAppend(ctx, tx, sessionID, expectedSeq, events)
	}
	if err == nil && !joined {
		err = tx.Commit(ctx)
	}
	next, err := w.l.appended(sessionID, expectedSeq, events, err)
	if err == nil {
		w.l.noteCommitted(ctx, joined, sessionID, next)
	}
	return next, err
}

func (l *Log) Read(ctx context.Context, sessionID string, after uint64, limit int) ([]*v2.Event, error) {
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
	q := `SELECT data, schema_version FROM events WHERE session_id = $1 AND seq > $2 ORDER BY seq`
	args := []any{sessionID, int64(after)}
	if limit > 0 {
		q += ` LIMIT $3`
		args = append(args, limit)
	}
	rows, err := query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	// DriverBytes 借用当前行，必须在 Next 或 Close 前解码。仅返回由
	// proto.Unmarshal 持有数据的事件，避免每行再复制整段序列化内容。
	var b pgtype.DriverBytes
	var schemaVer int16
	dest := []any{&b, &schemaVer}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (*v2.Event, error) {
		if err := r.Scan(dest...); err != nil {
			return nil, err
		}
		if schemaVer != eventSchemaVersion {
			return nil, fmt.Errorf("%w: got %d, want %d (in-place v1->v2 upgrade is not supported)", ErrUnsupportedEventSchema, schemaVer, eventSchemaVersion)
		}
		e := &v2.Event{}
		if err := proto.Unmarshal(b, e); err != nil {
			return nil, fmt.Errorf("decode event: %w", err)
		}
		return e, nil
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
	err = query(ctx, `SELECT coalesce(max(seq), 0) FROM events WHERE session_id = $1`, sessionID).Scan(&head)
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
	return l.notifier.WaitAbove(ctx, pg.TopicEvents, sessionID, after, func(ctx context.Context) (uint64, error) {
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
		for _, index := range []indexWriter{l.inputs, l.interactions} {
			if index != nil {
				if err := index.DeleteSession(ctx, sessionID); err != nil {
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
	return l.notifier.Latest(pg.TopicEvents, sessionID)
}
