// Package summary 管理有损摘要检查点及其来源依赖。
package summary

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
)

var (
	ErrInvalid  = errors.New("summary: invalid checkpoint")
	ErrConflict = errors.New("summary: checkpoint already exists")
	ErrDeleted  = errors.New("summary: session deleted")
	ErrRevoked  = errors.New("summary: source revoked")
)

const ParentKind = "summary"

type SourceVersion struct {
	Kind       string `json:"source_kind"`
	ID         string `json:"source_id"`
	Epoch      uint64 `json:"source_epoch"`
	VersionRef string `json:"version_ref,omitempty"`
}

type Checkpoint struct {
	SessionID, SummaryID, ExecID, BizVersion, StrategyVersion, SummaryRef string
	FromSeq, ThroughSeq                                                   uint64
	SourceDependencies                                                    []SourceVersion
	ParentSummaryIDs                                                      []string
	CreatedAt                                                             time.Time
	Invalidation
}

type Invalidation struct {
	InvalidatedAt      time.Time
	InvalidationReason string
}

type RevocationChecker interface {
	IsRevoked(ctx context.Context, businessLine, endUser string, sources []SourceVersion) (bool, string, error)
}

type Store interface {
	Record(ctx context.Context, checkpoint Checkpoint) error
	ListValid(ctx context.Context, sid string, throughSeq uint64) ([]Checkpoint, error)
	InvalidateBySource(ctx context.Context, sid, kind, id string, minValidEpoch uint64, reason string) error
	InvalidateBySummary(ctx context.Context, sid, summaryID, reason string) error
	SweepInvalidated(ctx context.Context, sid string) error
	DeleteSession(ctx context.Context, sid string) error
	HasSession(ctx context.Context, sid string) (bool, error)
}

// LiveReader 在同一份存储视图中校验日志尾、墓碑并读取有效摘要。
type LiveReader interface {
	CoversDeletions(lifecycle.Deletions) bool
	CoversLog(eventlog.Log) bool
	ListValidLive(context.Context, lifecycle.Scope, uint64) ([]Checkpoint, bool, error)
}

// ListLive 只允许当前投影参与决策。组合读取必须和真实日志及删除记录同源。
// 分离的存储在读完摘要后再核验，不能把另一连接池或旧投影的水位当成授权。
func ListLive(ctx context.Context, store Store, deletions lifecycle.Deletions, log eventlog.Log, scope lifecycle.Scope, through uint64) ([]Checkpoint, bool, error) {
	live, integrated := store.(LiveReader)
	var rows []Checkpoint
	var err error
	if integrated {
		var deleted bool
		rows, deleted, err = live.ListValidLive(ctx, scope, through)
		if deleted || err != nil {
			return nil, deleted, err
		}
	} else if store != nil {
		rows, err = store.ListValid(ctx, scope.SessionID, through)
		if err != nil {
			return nil, false, err
		}
	}
	if !integrated || !live.CoversLog(log) {
		if deleted, err := eventlog.CheckLiveHead(ctx, log, deletions, scope, through); deleted || err != nil {
			return nil, deleted, err
		}
	} else if !live.CoversDeletions(deletions) {
		if deleted, err := lifecycle.Blocked(ctx, deletions, scope); deleted || err != nil {
			return nil, deleted, err
		}
	}
	return rows, false, nil
}

func (c Checkpoint) Clone() Checkpoint {
	c.SourceDependencies = slices.Clone(c.SourceDependencies)
	c.ParentSummaryIDs = slices.Clone(c.ParentSummaryIDs)
	return c
}

type dependency struct{ kind, id string }

func (c Checkpoint) Validate() error {
	if c.SessionID == "" || c.SummaryID == "" || c.SummaryRef == "" ||
		c.FromSeq == 0 || c.ThroughSeq < c.FromSeq || c.ThroughSeq > math.MaxInt64 ||
		!c.InvalidatedAt.IsZero() || c.InvalidationReason != "" {
		return ErrInvalid
	}
	seen := make(map[dependency]bool)
	for _, src := range c.SourceDependencies {
		key := dependency{src.Kind, src.ID}
		if src.Kind == "" || src.Kind == ParentKind || src.ID == "" || src.Epoch > math.MaxInt64 || seen[key] {
			return ErrInvalid
		}
		seen[key] = true
	}
	for _, id := range c.ParentSummaryIDs {
		key := dependency{ParentKind, id}
		if id == "" || id == c.SummaryID || seen[key] {
			return ErrInvalid
		}
		seen[key] = true
	}
	return nil
}

// Sources 展开直接和传递来源版本。父摘要必须仍有效且属于同一 Session。
func Sources(ctx context.Context, store Store, c Checkpoint) ([]SourceVersion, error) {
	sources := slices.Clone(c.SourceDependencies)
	if len(c.ParentSummaryIDs) == 0 {
		return sources, nil
	}
	rows, err := store.ListValid(ctx, c.SessionID, math.MaxUint64)
	if err != nil {
		return nil, err
	}
	parents := make(map[string]Checkpoint, len(rows))
	for _, row := range rows {
		parents[row.SummaryID] = row
	}
	seen := map[string]bool{c.SummaryID: true}
	queue := slices.Clone(c.ParentSummaryIDs)
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		if seen[id] {
			continue
		}
		parent, ok := parents[id]
		if !ok {
			return nil, fmt.Errorf("%w: missing or invalid parent", ErrInvalid)
		}
		seen[id] = true
		sources = append(sources, parent.SourceDependencies...)
		queue = append(queue, parent.ParentSummaryIDs...)
	}
	return sources, nil
}

// Publish 用生成前捕获的来源版本发布摘要，并在写入结果未知时同样复查。
func Publish(ctx context.Context, store Store, deletions lifecycle.Deletions, checker RevocationChecker, bl, eu string, c Checkpoint) error {
	c = c.Clone()
	if err := c.Validate(); err != nil {
		return err
	}
	if deletions != nil {
		gone, err := lifecycle.Deleted(ctx, deletions, c.SessionID)
		if gone {
			return ErrDeleted
		}
		if err != nil {
			return err
		}
	}
	sources, err := Sources(ctx, store, c)
	if err != nil {
		return err
	}
	if err := CheckSources(ctx, checker, bl, eu, sources); err != nil {
		return err
	}
	writeErr := store.Record(ctx, c)
	post := context.WithoutCancel(ctx)
	gone, err := lifecycle.Recheck(post, deletions, c.SessionID, func(ctx context.Context) error {
		return store.DeleteSession(ctx, c.SessionID)
	})
	if gone {
		return errors.Join(ErrDeleted, err)
	}
	if errors.Is(writeErr, ErrConflict) || errors.Is(writeErr, ErrInvalid) {
		return errors.Join(writeErr, err)
	}
	if err != nil {
		return errors.Join(writeErr, err, store.InvalidateBySummary(post, c.SessionID, c.SummaryID, "deletion_recheck_failed"))
	}
	return errors.Join(writeErr, RecheckSources(post, store, checker, bl, eu, c, sources))
}

func CheckSources(ctx context.Context, checker RevocationChecker, bl, eu string, sources []SourceVersion) error {
	if checker == nil || len(sources) == 0 {
		return nil
	}
	revoked, reason, err := checker.IsRevoked(ctx, bl, eu, sources)
	if revoked {
		return errors.Join(fmt.Errorf("%w: %s", ErrRevoked, reason), err)
	}
	return err
}

// RecheckSources 在发布后撤回已撤回来源或无法完成复核的摘要，包含其派生摘要。
func RecheckSources(ctx context.Context, store Store, checker RevocationChecker, bl, eu string, c Checkpoint, sources []SourceVersion) error {
	if err := CheckSources(ctx, checker, bl, eu, sources); err != nil {
		reason := "source_recheck_failed"
		if errors.Is(err, ErrRevoked) {
			reason = "source_revoked"
		}
		return errors.Join(err, store.InvalidateBySummary(ctx, c.SessionID, c.SummaryID, reason))
	}
	return nil
}
