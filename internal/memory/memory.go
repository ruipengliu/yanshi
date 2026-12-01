// Package memory 提供记忆适配器契约与内核授权、审计和擦除。
package memory

import (
	"context"
	"errors"
	"time"
)

var (
	ErrNotFound = errors.New("memory: not found")
	// ErrAlreadyExists 表示只插入操作遇到了已有的 ID。
	ErrAlreadyExists = errors.New("memory: already exists")
	// ErrLimit 表示 EndUser 在该业务线的 Memory 已达上限。
	ErrLimit = errors.New("memory: limit reached")
	// ErrRejected 表示内容不允许存储（敏感个人信息、类别无效等）。
	ErrRejected = errors.New("memory: rejected")
)

// Category 是记忆组件定义的不透明授权类别。
type Category string

type Memory struct {
	ID           string
	BusinessLine string
	EndUser      string
	Category     Category
	Content      string
	// SourceSession 与 SourceCall 记录由哪个 Session 的哪次调用写入；普通删除该 Session 时一并删除，retention 与 erasure 保留（§7）。
	SourceSession string
	SourceCall    string
	CreatedAt     time.Time
	UpdatedAt     time.Time
	// SupersededBy 与 SupersededAt 非空时，这条已被另一条取代、失效（§11，ADR-0038）。
	SupersededBy string
	SupersededAt time.Time
	// ValidUntil 非零时是过期的时刻：有效期最后一天结束时。
	ValidUntil time.Time
}

// Vector 是嵌入向量及产生它的模型；只有同一模型的向量才能相互比较。
type Vector struct {
	Model  string
	Values []float32
}

// Scope 是可读取的范围：某业务线中的若干类别（为空表示全部类别）。
type Scope struct {
	BusinessLine string
	Categories   []Category
}

func (s Scope) Allows(m *Memory) bool {
	if m.BusinessLine != s.BusinessLine {
		return false
	}
	if len(s.Categories) == 0 {
		return true
	}
	for _, c := range s.Categories {
		if c == m.Category {
			return true
		}
	}
	return false
}

// Hit 是一条检索结果。
type Hit struct {
	*Memory
	Score float64
	// Recorded 是记录日期（当地，YYYY-MM-DD），由 Service 的检索填写：召回与检索的结果据此注明新旧（§11）。
	Recorded string
}

// Everything 作为 List、Nearest 的 at 时包含失效与过期的 Memory（历史）。
var Everything time.Time

type Store interface {
	// Put 按 ID 写入或覆盖；vec 可为 nil。
	Put(ctx context.Context, m *Memory, vec *Vector) error
	// Insert 只新建，ID 已存在时返回 ErrAlreadyExists。
	Insert(ctx context.Context, m *Memory, vec *Vector) error
	// PutReplacing 新建 m，并以原子操作把仍有效且归属于同一主体的 old 标为失效。
	PutReplacing(ctx context.Context, m *Memory, vec *Vector, old *Memory, at time.Time) error
	// ReplaceWithExisting 验证同一主体的两端仍有效，再写入替换关系。
	ReplaceWithExisting(ctx context.Context, old, replacement *Memory, at time.Time) error
	Get(ctx context.Context, endUser, id string) (*Memory, error)
	// Delete 删除一条；不存在时不报错。
	Delete(ctx context.Context, endUser, id string) error
	// ForgetChain 查找并清除指定主体内的完整替换链。链不存在时返回 ErrNotFound。
	ForgetChain(ctx context.Context, businessLine, endUser, id string) error
	// EraseCategory 清除指定类别及关联的完整替换链。
	EraseCategory(ctx context.Context, businessLine, endUser string, category Category) (int, error)
	// Count 返回 EndUser 在业务线中 at 时有效的 Memory 数。
	Count(ctx context.Context, businessLine, endUser string, at time.Time) (int, error)
	// List 返回 EndUser 在 scopes 内、at 时有效的 Memory（at 为 Everything 时包含失效与过期的），按更新时间倒序
	// （同时间按 ID），至多 limit 条。
	List(ctx context.Context, endUser string, scopes []Scope, at time.Time, limit int) ([]*Memory, error)
	// ListBySource 只列出本业务线、本 EndUser 在 at 时有效且来自给定 Session 的 Memory；不依赖 Session 是否仍存在。
	ListBySource(ctx context.Context, businessLine, endUser string, sessions []string, at time.Time) ([]*Memory, error)
	// Nearest 返回 scopes 内、at 时有效、与 vec 同模型的 Memory，按余弦相似度降序（同分按更新时间倒序、ID），至多 limit 条。
	Nearest(ctx context.Context, endUser string, scopes []Scope, at time.Time, vec Vector, limit int) ([]Hit, error)
	// Supersede 把 id 标为在 at 时被 by 取代；不存在时不报错。
	Supersede(ctx context.Context, endUser, id, by string, at time.Time) error
	// Purge 删除超过失效或过期保留期的 Memory 及其失效前驱。
	Purge(ctx context.Context, businessLine, endUser string, supersededBefore, expiredBefore time.Time) error
	// DeleteSession 离线扫描恢复真实 EndUser，再逐用户删除来源 Session 的 Memory。
	DeleteSession(ctx context.Context, sessionID string) error
	DeleteSessionForEndUser(ctx context.Context, endUser, sessionID string) error
	// DeleteEndUser 删除 EndUser 在业务线中的全部 Memory。
	DeleteEndUser(ctx context.Context, businessLine, endUser string) error

	// RecordAccess 记录访问；已不存在的 Memory 跳过。删除 Memory 时其访问记录一并删除。
	RecordAccess(ctx context.Context, accesses []Access) error
	// Accesses 返回 EndUser 在业务线 owner 中自 since 起的最终召回记录，按时间倒序，至多 limit 条。
	Accesses(ctx context.Context, endUser, owner string, since time.Time, limit int) ([]Access, error)
	// InternalAccesses 查询该主体的候选和工具读取审计，采用相同的时间范围和上限。
	InternalAccesses(ctx context.Context, endUser, owner string, since time.Time, limit int) ([]Access, error)
}

// Access 是一次读取记录（不含内容）。零值类型兼容最终召回的原始记录。
type Access struct {
	MemoryID     string
	Owner        string // Memory 所属业务线
	EndUser      string
	Reader       string // 读取方业务线
	SessionID    string
	RunID        string
	At           time.Time
	InternalRead bool // 候选和工具读取，旧接口只列最终召回。
}

// Grant 是 EndUser 允许业务线 To 读取自己在业务线 From 中若干类别 Memory 的授权。
type Grant struct {
	ID         string
	EndUser    string
	From, To   string
	Categories []Category
	CreatedAt  time.Time
	// ExpiresAt 与 RevokedAt 为零值表示未设置。
	ExpiresAt time.Time
	RevokedAt time.Time
}

// ActiveAt 报告授权在 t 时是否有效。
func (g *Grant) ActiveAt(t time.Time) bool {
	return g.RevokedAt.IsZero() && (g.ExpiresAt.IsZero() || t.Before(g.ExpiresAt))
}

type Grants interface {
	Create(ctx context.Context, g *Grant) error
	Get(ctx context.Context, endUser, id string) (*Grant, error)
	// Revoke 记录撤销时间；已撤销时不变。
	Revoke(ctx context.Context, endUser, id string, at time.Time) error
	// List 返回 EndUser 涉及业务线 businessLine（作为 From 或 To）的全部授权（含已撤销），按创建时间倒序。
	List(ctx context.Context, endUser, businessLine string) ([]*Grant, error)
	// ToReader 返回 EndUser 授予业务线 to 的全部授权（含已撤销与过期，由调用方按时间判断）。
	ToReader(ctx context.Context, endUser, to string) ([]*Grant, error)
	// DeleteBusinessLine 删除 EndUser 涉及该业务线（作为 From 或 To）的全部授权（注销账号）。
	DeleteBusinessLine(ctx context.Context, endUser, businessLine string) error
}
