// Package pgmemory 是 memory.Store 与 memory.Grants 的 PostgreSQL 实现（向量检索使用 pgvector）。
package pgmemory

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"yanshi/internal/memory"
	"yanshi/internal/pg"
)

type Store struct{ Pool *pgxpool.Pool }

var _ memory.Store = Store{}

// vectorText 把向量编码为 pgvector 的文本形式，避免引入额外的驱动依赖。
func vectorText(v []float32) string {
	var b strings.Builder
	b.WriteByte('[')
	for i, x := range v {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatFloat(float64(x), 'g', -1, 32))
	}
	b.WriteByte(']')
	return b.String()
}

func (s Store) Put(ctx context.Context, m *memory.Memory, vec *memory.Vector) error {
	_, err := put(ctx, s.Pool, m, vec, `ON CONFLICT (id) DO UPDATE SET business_line = $2, end_user = $3,
		category = $4, content = $5, source_session = $6, source_call = $7, created_at = $8, updated_at = $9,
		embedding = $10::text::public.vector, embedding_model = $11, superseded_by = $12, superseded_at = $13, valid_until = $14`)
	return err
}

func (s Store) Insert(ctx context.Context, m *memory.Memory, vec *memory.Vector) error {
	return insert(ctx, s.Pool, m, vec)
}

func (s Store) PutReplacing(ctx context.Context, m *memory.Memory, vec *memory.Vector, old *memory.Memory, at time.Time) error {
	return s.withUserLock(ctx, m.EndUser, func(tx pgx.Tx) error {
		if err := insert(ctx, tx, m, vec); err != nil {
			return err
		}
		return replace(ctx, tx, old, m, at)
	})
}

func (s Store) ReplaceWithExisting(ctx context.Context, old, replacement *memory.Memory, at time.Time) error {
	return s.withUserLock(ctx, replacement.EndUser, func(tx pgx.Tx) error {
		var id string
		err := tx.QueryRow(ctx, `SELECT id FROM memories WHERE id = $1 AND end_user = $2 AND business_line = $3
			AND category = $4 AND superseded_by = '' AND (valid_until IS NULL OR valid_until > $5) FOR UPDATE`,
			replacement.ID, replacement.EndUser, replacement.BusinessLine, replacement.Category, at).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return memory.ErrNotFound
		}
		if err != nil {
			return err
		}
		return replace(ctx, tx, old, replacement, at)
	})
}

func replace(ctx context.Context, tx pgx.Tx, old, next *memory.Memory, at time.Time) error {
	if old.ID == next.ID {
		return memory.ErrNotFound
	}
	tag, err := tx.Exec(ctx, `UPDATE memories SET superseded_by = $4, superseded_at = $5 WHERE id = $1 AND end_user = $2
		AND business_line = $3 AND category = $6 AND superseded_by = '' AND (valid_until IS NULL OR valid_until > $5)`,
		old.ID, next.EndUser, next.BusinessLine, next.ID, at, old.Category)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return memory.ErrNotFound
	}
	return nil
}

type executor interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

func insert(ctx context.Context, db executor, m *memory.Memory, vec *memory.Vector) error {
	tag, err := put(ctx, db, m, vec, `ON CONFLICT (id) DO NOTHING`)
	if err == nil && tag.RowsAffected() == 0 {
		return memory.ErrAlreadyExists
	}
	return err
}

func put(ctx context.Context, db executor, m *memory.Memory, vec *memory.Vector, conflict string) (pgconn.CommandTag, error) {
	var emb, model *string
	if vec != nil {
		t := vectorText(vec.Values)
		emb, model = &t, &vec.Model
	}
	return db.Exec(ctx, `
		INSERT INTO memories (id, business_line, end_user, category, content, source_session, source_call, created_at, updated_at, embedding, embedding_model,
			superseded_by, superseded_at, valid_until)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::text::public.vector, $11, $12, $13, $14) `+conflict,
		m.ID, m.BusinessLine, m.EndUser, string(m.Category), m.Content, m.SourceSession, m.SourceCall, m.CreatedAt, m.UpdatedAt, emb, model,
		m.SupersededBy, nullTime(m.SupersededAt), nullTime(m.ValidUntil))
}

const cols = `id, business_line, end_user, category, content, source_session, source_call, created_at, updated_at, superseded_by, superseded_at, valid_until`

// scanInto 读出 cols 的各列，extra 是之后附加的列。
func scanInto(row pgx.CollectableRow, m *memory.Memory, extra ...any) error {
	var cat string
	var sup, until *time.Time
	if err := row.Scan(append([]any{&m.ID, &m.BusinessLine, &m.EndUser, &cat, &m.Content, &m.SourceSession, &m.SourceCall, &m.CreatedAt, &m.UpdatedAt,
		&m.SupersededBy, &sup, &until}, extra...)...); err != nil {
		return err
	}
	m.Category, m.CreatedAt, m.UpdatedAt = memory.Category(cat), m.CreatedAt.UTC(), m.UpdatedAt.UTC()
	if sup != nil {
		m.SupersededAt = sup.UTC()
	}
	if until != nil {
		m.ValidUntil = until.UTC()
	}
	return nil
}

func scan(row pgx.CollectableRow) (*memory.Memory, error) {
	m := &memory.Memory{}
	return m, scanInto(row, m)
}

func (s Store) Get(ctx context.Context, endUser, id string) (*memory.Memory, error) {
	rows, err := s.Pool.Query(ctx, `SELECT `+cols+` FROM memories WHERE end_user = $2 AND id = $1`, id, endUser)
	if err != nil {
		return nil, err
	}
	m, err := pgx.CollectExactlyOneRow(rows, scan)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, memory.ErrNotFound
	}
	return m, err
}

func (s Store) Delete(ctx context.Context, endUser, id string) error {
	_, err := s.Pool.Exec(ctx, `DELETE FROM memories WHERE end_user = $2 AND id = $1`, id, endUser)
	return err
}

// validAt 是"在某时有效"的条件：$N 为 NULL 时不过滤（历史）。
func validAt(n int) string {
	p := "$" + strconv.Itoa(n)
	return `(` + p + `::timestamptz IS NULL OR (superseded_by = '' AND (valid_until IS NULL OR valid_until > ` + p + `)))`
}

func (s Store) Count(ctx context.Context, businessLine, endUser string, at time.Time) (int, error) {
	var n int
	err := s.Pool.QueryRow(ctx, `SELECT count(*) FROM memories WHERE business_line = $1 AND end_user = $2 AND `+validAt(3),
		businessLine, endUser, nullTime(at)).Scan(&n)
	return n, err
}

func (s Store) Supersede(ctx context.Context, endUser, id, by string, at time.Time) error {
	return s.withUserLock(ctx, endUser, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE memories SET superseded_by = $2, superseded_at = $3 WHERE end_user = $4 AND id = $1`, id, by, at, endUser)
		return err
	})
}

// scopeFilter 把可读范围编码为两个并列数组参数：业务线与逗号分隔的类别（空串表示全部类别）。
func scopeFilter(scopes []memory.Scope) (lines, cats []string) {
	for _, sc := range scopes {
		var cs []string
		for _, c := range sc.Categories {
			cs = append(cs, string(c))
		}
		lines = append(lines, sc.BusinessLine)
		cats = append(cats, strings.Join(cs, ","))
	}
	return lines, cats
}

const inScope = `end_user = $1 AND EXISTS (
	SELECT 1 FROM unnest($2::text[], $3::text[]) AS sc(line, cats)
	WHERE sc.line = memories.business_line AND (sc.cats = '' OR memories.category = ANY (string_to_array(sc.cats, ','))))`

func (s Store) List(ctx context.Context, endUser string, scopes []memory.Scope, at time.Time, limit int) ([]*memory.Memory, error) {
	lines, cats := scopeFilter(scopes)
	rows, err := s.Pool.Query(ctx, `SELECT `+cols+` FROM memories WHERE `+inScope+` AND `+validAt(5)+`
		ORDER BY updated_at DESC, id LIMIT $4`, endUser, lines, cats, limit, nullTime(at))
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scan)
}

func (s Store) Nearest(ctx context.Context, endUser string, scopes []memory.Scope, at time.Time, vec memory.Vector, limit int) ([]memory.Hit, error) {
	lines, cats := scopeFilter(scopes)
	rows, err := s.Pool.Query(ctx, `
		SELECT `+cols+`, 1 - (embedding OPERATOR(public.<=>) $5::text::public.vector) AS score FROM memories
		WHERE `+inScope+` AND embedding_model = $6 AND vector_dims(embedding) = $7 AND `+validAt(8)+`
		ORDER BY score DESC, updated_at DESC, id LIMIT $4`,
		endUser, lines, cats, limit, vectorText(vec.Values), vec.Model, len(vec.Values), nullTime(at))
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (memory.Hit, error) {
		m := &memory.Memory{}
		var score float64
		err := scanInto(row, m, &score)
		return memory.Hit{Memory: m, Score: score}, err
	})
}

func (s Store) DeleteSession(ctx context.Context, sessionID string) error {
	// 日志和索引都可能已删除，不能从 Session 槽猜测用户；这是登记过的离线恢复路径。
	rows, err := s.Pool.Query(ctx, `SELECT DISTINCT end_user COLLATE "C" FROM memories WHERE source_session = $1 ORDER BY end_user COLLATE "C"`, sessionID)
	if err != nil {
		return err
	}
	endUsers, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, endUser := range endUsers {
		if err := s.DeleteSessionForEndUser(ctx, endUser, sessionID); err != nil {
			return err
		}
	}
	return nil
}

func (s Store) DeleteSessionForEndUser(ctx context.Context, endUser, sessionID string) error {
	_, err := s.Pool.Exec(ctx, `DELETE FROM memories WHERE end_user = $1 AND source_session = $2`, endUser, sessionID)
	return err
}

func (s Store) DeleteEndUser(ctx context.Context, businessLine, endUser string) error {
	_, err := pg.Exec(ctx, s.Pool, `DELETE FROM memories WHERE business_line = $1 AND end_user = $2`, businessLine, endUser)
	return err
}

func (s Store) RecordAccess(ctx context.Context, accesses []memory.Access) error {
	if len(accesses) == 0 {
		return nil
	}
	// 保留原有批写原子性，存在性检查仍核对真实归属。审计行的外键会锁住被引用的 Memory，
	// 先取与整链删除相同的 EndUser 咨询锁，使两者串行，避免按相反顺序锁行而死锁。
	users := make([]string, len(accesses))
	for i, a := range accesses {
		users[i] = a.EndUser
	}
	return pg.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		if err := lockUsers(ctx, tx, users...); err != nil {
			return err
		}
		return tx.SendBatch(ctx, accessBatch(accesses)).Close()
	})
}

func accessBatch(accesses []memory.Access) *pgx.Batch {
	batch := &pgx.Batch{}
	for _, a := range accesses {
		table := "memory_access"
		if a.InternalRead {
			table = "memory_internal_access"
		}
		batch.Queue(`INSERT INTO `+table+` (memory_id, owner_line, end_user, reader_line, session_id, run_id, at)
			SELECT $1, $2, $3, $4, $5, $6, $7 WHERE EXISTS (SELECT 1 FROM memories WHERE end_user = $3 AND business_line = $2 AND id = $1)`,
			a.MemoryID, a.Owner, a.EndUser, a.Reader, a.SessionID, a.RunID, a.At)
	}
	return batch
}

func (s Store) Accesses(ctx context.Context, endUser, owner string, since time.Time, limit int) ([]memory.Access, error) {
	return s.accesses(ctx, endUser, owner, since, limit, "memory_access", false)
}

func (s Store) InternalAccesses(ctx context.Context, endUser, owner string, since time.Time, limit int) ([]memory.Access, error) {
	return s.accesses(ctx, endUser, owner, since, limit, "memory_internal_access", true)
}

func (s Store) accesses(ctx context.Context, endUser, owner string, since time.Time, limit int, table string, internal bool) ([]memory.Access, error) {
	rows, err := s.Pool.Query(ctx, `SELECT memory_id, owner_line, end_user, reader_line, session_id, run_id, at FROM `+table+`
		WHERE end_user = $1 AND owner_line = $2 AND at >= $3
		ORDER BY at DESC, memory_id LIMIT $4`, endUser, owner, since, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (memory.Access, error) {
		var a memory.Access
		err := row.Scan(&a.MemoryID, &a.Owner, &a.EndUser, &a.Reader, &a.SessionID, &a.RunID, &a.At)
		a.At = a.At.UTC()
		a.InternalRead = internal
		return a, err
	})
}

type Grants struct{ Pool *pgxpool.Pool }

var _ memory.Grants = Grants{}

func nullTime(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

func (g Grants) Create(ctx context.Context, gr *memory.Grant) error {
	cats := make([]string, len(gr.Categories))
	for i, c := range gr.Categories {
		cats[i] = string(c)
	}
	_, err := g.Pool.Exec(ctx, `INSERT INTO memory_grants (id, end_user, from_line, to_line, categories, created_at, expires_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT (id) DO NOTHING`,
		gr.ID, gr.EndUser, gr.From, gr.To, cats, gr.CreatedAt, nullTime(gr.ExpiresAt))
	return err
}

const grantCols = `id, end_user, from_line, to_line, categories, created_at, expires_at, revoked_at`

func scanGrant(row pgx.CollectableRow) (*memory.Grant, error) {
	gr := &memory.Grant{}
	var cats []string
	var exp, rev *time.Time
	if err := row.Scan(&gr.ID, &gr.EndUser, &gr.From, &gr.To, &cats, &gr.CreatedAt, &exp, &rev); err != nil {
		return nil, err
	}
	for _, c := range cats {
		gr.Categories = append(gr.Categories, memory.Category(c))
	}
	gr.CreatedAt = gr.CreatedAt.UTC()
	if exp != nil {
		gr.ExpiresAt = exp.UTC()
	}
	if rev != nil {
		gr.RevokedAt = rev.UTC()
	}
	return gr, nil
}

func (g Grants) Get(ctx context.Context, endUser, id string) (*memory.Grant, error) {
	rows, err := g.Pool.Query(ctx, `SELECT `+grantCols+` FROM memory_grants WHERE end_user = $2 AND id = $1`, id, endUser)
	if err != nil {
		return nil, err
	}
	gr, err := pgx.CollectExactlyOneRow(rows, scanGrant)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, memory.ErrNotFound
	}
	return gr, err
}

func (g Grants) Revoke(ctx context.Context, endUser, id string, at time.Time) error {
	_, err := g.Pool.Exec(ctx, `UPDATE memory_grants SET revoked_at = $2 WHERE end_user = $3 AND id = $1 AND revoked_at IS NULL`, id, at, endUser)
	return err
}

func (g Grants) query(ctx context.Context, where string, args ...any) ([]*memory.Grant, error) {
	rows, err := g.Pool.Query(ctx, `SELECT `+grantCols+` FROM memory_grants WHERE `+where+` ORDER BY created_at DESC, id`, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanGrant)
}

func (g Grants) List(ctx context.Context, endUser, businessLine string) ([]*memory.Grant, error) {
	return g.query(ctx, `end_user = $1 AND (from_line = $2 OR to_line = $2)`, endUser, businessLine)
}

func (g Grants) ToReader(ctx context.Context, endUser, to string) ([]*memory.Grant, error) {
	return g.query(ctx, `end_user = $1 AND to_line = $2`, endUser, to)
}

func (g Grants) DeleteBusinessLine(ctx context.Context, endUser, businessLine string) error {
	_, err := pg.Exec(ctx, g.Pool, `DELETE FROM memory_grants WHERE end_user = $1 AND (from_line = $2 OR to_line = $2)`, endUser, businessLine)
	return err
}

func (s Store) ListBySource(ctx context.Context, businessLine, endUser string, sessions []string, at time.Time) ([]*memory.Memory, error) {
	rows, err := s.Pool.Query(ctx, `SELECT `+cols+` FROM memories
		WHERE end_user = $1 AND business_line = $2 AND source_session = ANY($3::text[])
		AND superseded_by = '' AND (valid_until IS NULL OR valid_until > $4)
		ORDER BY updated_at DESC, id`, endUser, businessLine, sessions, at)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scan)
}

func (s Store) HasSourceSession(ctx context.Context, sessionID string) (bool, error) {
	var has bool
	err := s.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM memories WHERE source_session = $1)`, sessionID).Scan(&has)
	return has, err
}
