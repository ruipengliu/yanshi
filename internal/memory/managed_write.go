package memory

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"yanshi/internal/policy"
)

type WriteOptions struct {
	Replaces             string
	Recorded, ValidUntil time.Time
	Max                  int
	Embed                func(context.Context, string) (*Vector, error)
}

// Save 写入一条 Memory。ID 由调用 ID 派生，因此同一调用重复执行是幂等的。已有几乎相同的一条（有效的）时不再写入，返回
// 已有的那条（ID 与本次调用派生的不同）；有 Replaces 时仍把被替换的那条标为失效。
func (e *editor) Save(r WriteRequest, o WriteOptions) (saved *Memory, err error) {
	ctx, s := e.ctx, e.authority
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !e.command.matches(r, o) {
		return nil, policy.ErrDenied
	}
	r.BusinessLine, r.EndUser = e.subject.BusinessLine, e.subject.EndUser
	r.SessionID, r.CallID = e.subject.SessionID, e.subject.CallID
	r.HasOptions = r.HasOptions || o.Replaces != "" || !o.Recorded.IsZero() || !o.ValidUntil.IsZero()
	if r.BusinessLine == "" || r.EndUser == "" || s.Store == nil || (r.CallID == "" && s.IDs == nil) || o.Max <= 0 {
		return nil, policy.ErrDenied
	}
	if blocked, err := s.ReadBlocked(ctx, r.BusinessLine, r.EndUser); err != nil || blocked {
		return nil, errors.Join(ErrNotFound, err)
	}
	var writtenID string
	// 去重和替换也可能写入，在返回前复查 EndUser 的封读屏障。
	defer func() {
		gone, checkErr := s.RecheckEndUserWrite(context.WithoutCancel(ctx), r.BusinessLine, r.EndUser)
		if gone {
			saved, err = nil, errors.Join(ErrNotFound, checkErr)
		} else if checkErr != nil {
			if writtenID != "" {
				checkErr = errors.Join(checkErr, s.Store.Delete(context.WithoutCancel(ctx), r.EndUser, writtenID))
			}
			saved, err = nil, errors.Join(err, checkErr)
		}
	}()
	bound := BoundSourceWrite(ctx)
	content, until := r.Content, o.ValidUntil
	expires, err := s.AuthorizeWrite(ctx, r)
	if err != nil {
		return nil, err
	}
	if !expires.IsZero() && (until.IsZero() || expires.Before(until)) {
		until = expires
	}
	if err := s.checkSession(ctx, r.SessionID); err != nil {
		return nil, err
	}
	var id string
	if r.CallID == "" {
		id, err = s.IDs.ForEndUser("mem", r.EndUser)
	} else {
		id, err = CallMemoryID(r.EndUser, r.BusinessLine, r.SessionID, r.CallID)
	}
	if err != nil {
		return nil, err
	}
	// 同一调用重试时返回已落盘的原对象；读失败不能当作不存在而另建一份。
	if m, err := s.Store.Get(ctx, r.EndUser, id); err == nil {
		return e.existingWrite(r, id, m)
	} else if !errors.Is(err, ErrNotFound) {
		return nil, err
	}
	var old *Memory
	if o.Replaces != "" {
		m, err := s.Store.Get(ctx, r.EndUser, o.Replaces)
		if err != nil || m == nil || m.BusinessLine != r.BusinessLine || m.EndUser != r.EndUser {
			return nil, fmt.Errorf("%w: memory %s", ErrNotFound, o.Replaces)
		}
		if s.ValidateReplacement == nil {
			return nil, policy.ErrDenied
		}
		// 去重替换没有新 ID；回包丢失时用已提交的替换目标识别同一个结果。
		if m.Category == r.Category && m.SupersededBy != "" && s.Duplicate != nil {
			hits, err := e.Read([]string{m.SupersededBy}, false)
			if err != nil {
				return nil, err
			}
			if len(hits) == 1 && hits[0].BusinessLine == r.BusinessLine && s.Duplicate(r.Content, hits[0].Content) &&
				s.keepsLabels(r.Category, hits[0].Category, r.BusinessLine) {
				return hits[0].Memory, nil
			}
		}
		meta := &Memory{ID: m.ID, Category: m.Category, SupersededBy: m.SupersededBy, ValidUntil: m.ValidUntil}
		if err := s.ValidateReplacement(meta, r.Category, s.Clock.Now()); err != nil {
			return nil, err
		}
		old = m
	}
	// 失效、过期太久的历史在同一 EndUser 写入时顺带清除（§11）：一条 SQL、一个键，不需要后台任务。
	now := s.Clock.Now()
	// 已有几乎相同的一条：不再写入。替换时只把被替换的那条标为失效（"把 X 换成已经记着的 C"就是让 X 失效）。
	d, err := e.duplicate(r, old, o.Max)
	if err != nil {
		return nil, err
	}
	if d != nil && !s.keepsLabels(r.Category, d.Category, r.BusinessLine) {
		if old != nil {
			return nil, fmt.Errorf("%w: duplicate target cannot preserve sensitive labels", ErrRejected)
		}
		// 历史同一件事改为更严格的分类后，才可使原条目失效。
		old, d = d, nil
	}
	if err := s.Store.Purge(ctx, r.BusinessLine, r.EndUser, now.Add(-s.KeepSuperseded), now.Add(-s.KeepExpired)); err != nil {
		return nil, err
	}
	if d != nil {
		if old != nil {
			if _, err := s.AuthorizeWrite(ctx, r); err != nil {
				return nil, err
			}
			err = s.supersede(ctx, r, old, d, now)
		}
		if err != nil {
			return nil, err
		}
		hits, err := e.Read([]string{d.ID}, false)
		if err != nil {
			return nil, err
		}
		if len(hits) == 0 {
			return nil, policy.ErrDenied
		}
		return hits[0].Memory, nil
	}
	if old == nil {
		n, err := s.Store.Count(ctx, r.BusinessLine, r.EndUser, now)
		if err != nil {
			return nil, err
		}
		if n >= o.Max {
			return nil, fmt.Errorf("%w: %d memories stored; forget or replace outdated ones first", ErrLimit, n)
		}
	}
	recorded := now
	if !o.Recorded.IsZero() {
		recorded = o.Recorded
	}
	m := &Memory{ID: id, BusinessLine: r.BusinessLine, EndUser: r.EndUser, Category: r.Category, Content: content,
		SourceSession: r.SessionID, SourceCall: r.CallID, CreatedAt: recorded, UpdatedAt: recorded, ValidUntil: until}
	var vec *Vector
	if o.Embed != nil {
		var err error
		vec, err = o.Embed(ctx, content)
		if err != nil {
			return nil, err
		}
	}
	if _, err := s.AuthorizeWrite(ctx, r); err != nil {
		return nil, err
	}
	if old != nil && !s.keepsLabels(old.Category, m.Category, r.BusinessLine) {
		return nil, fmt.Errorf("%w: replacement cannot preserve sensitive labels", ErrRejected)
	}
	var putErr error
	if old == nil {
		putErr = s.Store.Insert(ctx, m, vec)
	} else {
		putErr = s.Store.PutReplacing(ctx, m, vec, old, now)
	}
	if errors.Is(putErr, ErrAlreadyExists) {
		// 冲突方没有写入，不能在撤回路径删除胜方提交的记录。
		existing, err := s.Store.Get(ctx, r.EndUser, id)
		if err != nil {
			return nil, err
		}
		return e.existingWrite(r, id, existing)
	}
	writtenID = id
	checkCtx := context.WithoutCancel(ctx)
	// 未收到写入回执也可能已提交，失败和取消路径仍复查屏障。
	if err := s.RecheckSessionWrite(checkCtx, r.SessionID, r.EndUser, id); err != nil {
		return nil, errors.Join(putErr, err)
	}
	if bound || s.hasConsent(r.Category, r.BusinessLine) {
		if _, err := s.AuthorizeWrite(checkCtx, r); err != nil {
			return nil, errors.Join(putErr, err, s.Store.Delete(checkCtx, r.EndUser, id))
		}
	}
	if putErr != nil {
		return nil, putErr
	}
	copy := *m
	return &copy, nil
}

func (e *editor) existingWrite(r WriteRequest, id string, m *Memory) (*Memory, error) {
	matches := func(m *Memory) bool {
		return m != nil && m.EndUser == r.EndUser && m.BusinessLine == r.BusinessLine &&
			m.SourceSession == r.SessionID && m.SourceCall == r.CallID &&
			m.Category == r.Category && m.Content == r.Content && m.SupersededBy == ""
	}
	conflict := fmt.Errorf("%w: memory %s conflicts with the original invocation", ErrRejected, id)
	if !matches(m) {
		return nil, conflict
	}
	rows, _, err := e.read(e.ctx, []string{id}, true)
	if err != nil || len(rows) == 0 {
		return nil, errors.Join(ErrNotFound, err)
	}
	if !matches(rows[0].Memory) {
		return nil, conflict
	}
	return rows[0].Memory, nil
}

func (s *Authority) hasConsent(cat Category, line string) bool {
	t, _ := s.classification(cat, line)
	return len(policy.ConsentKinds(t.Labels)) != 0
}

func (s *Authority) keepsLabels(previous, replacement Category, line string) bool {
	old, oldKnown := s.classification(previous, line)
	next, nextKnown := s.classification(replacement, line)
	return oldKnown && nextKnown && !slices.ContainsFunc(old.Labels, func(label string) bool { return !slices.Contains(next.Labels, label) })
}

func (s *Authority) supersede(ctx context.Context, r WriteRequest, old, replacement *Memory, at time.Time) error {
	if !s.keepsLabels(old.Category, replacement.Category, r.BusinessLine) ||
		!s.keepsLabels(r.Category, replacement.Category, r.BusinessLine) {
		return fmt.Errorf("%w: replacement cannot preserve sensitive labels", ErrRejected)
	}
	return s.Store.ReplaceWithExisting(ctx, old, replacement, at)
}

func (e *editor) duplicate(r WriteRequest, old *Memory, limit int) (*Memory, error) {
	s := e.authority
	if s.Duplicate == nil {
		return nil, nil
	}
	// 内核只用候选做去重，交给调用方的正文在选中后单独核验并记录披露。
	all, _, err := e.candidates(Query{Own: true, Limit: limit})
	if err != nil {
		return nil, err
	}
	for _, hit := range all {
		if (old == nil || hit.ID != old.ID) && s.Duplicate(r.Content, hit.Content) {
			return hit.Memory, nil
		}
	}
	return nil, nil
}
