// Package lifecycle 管理 Session 的关闭与删除。
//
// Index 是 Session 索引：日志的投影，可由日志重建，用于列表、按 EndUser 查找与保留策略。
// Deletions 是删除记录：写入即生效，之后该 Session 对外不可见，任何组件都不得再为它写入数据；
// 物理清理由 Janitor 在后台完成。
package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// ErrGone 表示删除记录已生效，禁止再写入会话。
var ErrGone = tracing.NewError("session_gone", "lifecycle: session is gone")

var ErrNotFound = tracing.NewError("lifecycle_not_found", "lifecycle: not found")

// TouchEvery 是 Session 索引中最后输入时间的精度：与上一个 Run 落在同一个 TouchEvery 时段内的输入不更新索引，
// 省掉连续对话中每个 Run 的一次写入。索引因此至多滞后 TouchEvery，按空闲时长关闭的保留策略
// 多等这么久，不会提前关闭。
const TouchEvery = time.Minute

// Retention 是业务线的保留策略；零值表示不自动处理。
type Retention struct {
	// CloseAfterIdle 是最后一次输入后多久自动关闭。
	CloseAfterIdle time.Duration `yaml:"close_after_idle"`
	// DeleteAfterClose 是关闭后多久自动删除。
	DeleteAfterClose time.Duration `yaml:"delete_after_close"`
	// Agents 按 AgentDef 名称（不按版本）覆盖本业务线的保留策略，使短期保留的 Session（如旁听）与长期保留的 Session
	// 并存于同一业务线。覆盖整条替换，不与业务线的值合并；覆盖中不能再有 Agents。
	Agents map[string]Retention `yaml:"agents"`
}

// Validate 检查覆盖没有嵌套。
func (r Retention) Validate() error {
	for name, o := range r.Agents {
		if name == "" {
			return errors.New("retention override without an agent name")
		}
		if len(o.Agents) > 0 {
			return fmt.Errorf("retention override for agent %s has nested agents", name)
		}
	}
	return nil
}

// RetentionRule 是保留策略在一部分 Session 上的一条规则。
type RetentionRule struct {
	Agents AgentFilter
	Retention
}

// Rules 返回保留策略展开后的规则：每个覆盖一条（只含该 AgentDef），业务线的值一条（排除有覆盖的 AgentDef）。
// 一个 Session 恰好落在一条规则中。按名称排序，结果确定。
func (r Retention) Rules() []RetentionRule {
	names := make([]string, 0, len(r.Agents))
	for name := range r.Agents {
		names = append(names, name)
	}
	slices.Sort(names)
	out := make([]RetentionRule, 0, len(names)+1)
	for _, name := range names {
		out = append(out, RetentionRule{Agents: AgentFilter{Only: name}, Retention: r.Agents[name]})
	}
	base := r
	base.Agents = nil
	return append(out, RetentionRule{Agents: AgentFilter{Except: names}, Retention: base})
}

// AgentFilter 按 AgentDef 名称筛选 Session：Only 非空时只含它，否则排除 Except 中的名称（为空时不筛选）。
type AgentFilter struct {
	Only   string
	Except []string
}

// Match 报告 AgentDef 名称为 agent 的 Session 是否在筛选之内。
func (f AgentFilter) Match(agent string) bool {
	if f.Only != "" {
		return agent == f.Only
	}
	return !slices.Contains(f.Except, agent)
}

// Session 是 Session 索引中的一行。
type Session struct {
	ID           string
	BusinessLine string
	EndUser      string
	TargetID     string
	CreatedAt    time.Time
	LastInputAt  time.Time
	// ClosedAt 为零值表示未关闭。
	ClosedAt time.Time
	// DeleteAt 为零表示没有绝对删除期限。
	DeleteAt time.Time
	// NextDue 为零表示没有有效定时，仅用于空闲关闭豁免。
	NextDue time.Time
	// HiddenFromList 为 true 时该 Session 对默认列表隐藏，仍保留在恢复列表、直达查询与删除生命周期中。
	HiddenFromList bool
}

type Index interface {
	// Put 原子插入新 Session，只有实际插入者得到 inserted=true。已存在时保持原绑定。
	// 重试必须携带原始 EndUser，供按真实键路由。出错时插入结果可能未知。
	Put(ctx context.Context, s *Session) (inserted bool, err error)
	// Touch 把最后输入时间推进到 at（只增不减）。
	Touch(ctx context.Context, endUser, id string, at time.Time) error
	// SetNextDue 更新最早到期；零值清除豁免，不创建缺失的索引行。
	SetNextDue(ctx context.Context, endUser, id string, at time.Time) error
	// ScheduledAfter 按 ID 升序返回有定时索引、未关闭的 Session，供校准；afterID 不包含在结果中。
	ScheduledAfter(ctx context.Context, businessLine, afterID string, limit int) ([]string, error)
	// MarkClosed 记录关闭时间；已关闭时不变。
	MarkClosed(ctx context.Context, endUser, id string, at time.Time) error
	Get(ctx context.Context, endUser, id string) (*Session, error)
	// LookupSession 仅供尚不知道 EndUser 的裸 Session ID 路径读取真实索引行。
	// 用 shard.SessionIndex 定位唯一库；槽位不是归属或权限。
	// 读出后必须继续使用真实 EndUser，不能逐库试探。
	LookupSession(ctx context.Context, id string) (*Session, error)
	// List 返回业务线中 endUser（为空表示全部）的 Session，按最后输入时间倒序；
	// cursor 为上一页返回的 next，空串表示第一页；没有更多时 next 为空。
	List(ctx context.Context, businessLine, endUser, cursor string, limit int) (page []*Session, next string, err error)
	// ListStable 供恢复按不可变 ID 升序扫描一个 EndUser，包含 closed 和尚未清索引的逻辑删除项。
	// cursor 是上一页最后一个 ID（不含），没有更多时 next 为空；不是并发创建/删除的快照。
	ListStable(ctx context.Context, businessLine, endUser, cursor string, limit int) (page []*Session, next string, err error)
	// ListStableVisible 与 ListStable 同序，但在分页与游标计算之前过滤 HiddenFromList 会话。
	ListStableVisible(ctx context.Context, businessLine, endUser, cursor string, limit int) (page []*Session, next string, err error)
	// IDsOf 返回 EndUser 在业务线下的全部 Session ID，与 List 同序（最后输入时间倒序，同时间按 ID 倒序）。
	IDsOf(ctx context.Context, businessLine, endUser string) ([]string, error)
	// IdleBefore 返回业务线中 AgentDef 在 agents 之内、未关闭、没有有效定时、最后输入早于 t 的 Session，至多 limit 个。
	IdleBefore(ctx context.Context, businessLine string, agents AgentFilter, t time.Time, limit int) ([]string, error)
	// ClosedBefore 返回业务线中 AgentDef 在 agents 之内、关闭时间早于 t 的 Session，至多 limit 个。
	ClosedBefore(ctx context.Context, businessLine string, agents AgentFilter, t time.Time, limit int) ([]string, error)
	// DueBefore 返回期限早于 t 的 Session；businessLine 为空时扫描全部业务线，供 Janitor 兜底。
	DueBefore(ctx context.Context, businessLine string, t time.Time, limit int) ([]string, error)
	Delete(ctx context.Context, endUser, id string) error
}

// ReasonRetention 是按保留期到期删除的原因（Tombstone.Reason）。
const ReasonRetention = "retention"

// ReasonErasure 删除原文副本所在的 Session，保留既有 Memory 供用户决定。
const ReasonErasure = "erasure"

// KeepsMemory 报告该删除原因是否保留删除记录之前写入的 Memory。
func KeepsMemory(reason string) bool {
	return reason == ReasonRetention || reason == ReasonErasure
}

// Tombstone 是一条删除记录。不含 EndUser：删除完成后不应再留存个人标识。
type Tombstone struct {
	SessionID    string
	BusinessLine string
	// Reason 如 "end_user"、"account_deletion"、"retention"。
	Reason string
	// RequestID 非空表示属于一次按 EndUser 的删除请求。
	RequestID   string
	RequestedAt time.Time
	// CompletedAt 为零值表示清理尚未完成。
	CompletedAt time.Time
}

// Request 是一次按 EndUser 的删除请求（注销账号）的进度。
type Request struct {
	ID           string
	BusinessLine string
	CreatedAt    time.Time
	Sessions     int
	Completed    int
}

type Deletions interface {
	EndUserDeletions
	// ConfirmCreationReplay 与 WithdrawCreation 按会话串行。确认后不能因创建方的临时读故障撤回；
	// 已有墓碑时返回 ErrGone。真实删除仍使用 Mark。
	ConfirmCreationReplay(ctx context.Context, sessionID string) error
	// WithdrawCreation 仅补偿未确认的新建。已有重放确认、后续事实或墓碑时不写入并返回 false。
	WithdrawCreation(ctx context.Context, t *Tombstone) (bool, error)
	// Mark 在同一事务写入删除记录与 session_deleted 信封；已存在时不变并返回 false。
	Mark(ctx context.Context, t *Tombstone) (bool, error)
	Get(ctx context.Context, sessionID string) (*Tombstone, error)
	Complete(ctx context.Context, sessionID string, at time.Time) error
	// Pending 返回尚未完成清理的删除记录，至多 limit 个（Janitor 据此兜底重试）。
	Pending(ctx context.Context, limit int) ([]string, error)
	CreateRequest(ctx context.Context, r *Request) error
	// Request 返回删除请求及其进度。
	Request(ctx context.Context, id string) (*Request, error)
}

// Watcher 是 Deletions 的可选接口：WaitDeleted 阻塞到 Session 有删除记录为止（返回 nil），或 ctx 结束。
// 事件流据此在 Session 删除时主动结束，而不必每隔一段时间查询一次删除记录：订阅者多时，周期查询本身就是可观的负载。
type Watcher interface {
	WaitDeleted(ctx context.Context, sessionID string) error
}

// Deleted 报告 Session 是否已有删除记录（不论清理是否完成）。
func Deleted(ctx context.Context, d Deletions, sessionID string) (bool, error) {
	_, err := d.Get(ctx, sessionID)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// Holder 是一处存放 Session 数据的地方。Session 删除时 Janitor 按登记顺序逐一清除，删除日志之前与之后
// 各一遍（第二遍兜住"先写、后查"窗口中漏进来的写入）。登记列表由装配包统一给出（app.SessionData）。
type Holder struct {
	Name string
	// KeepOnRetention 为 true 时，retention 与 erasure 都保留这里的既有 Memory。
	// 保留字段名以兼容登记；不豁免写入方的 Recheck，迟到写入仍撤回。
	KeepOnRetention bool
	// DeleteSession 清除 Session 在这里的全部数据；幂等，可重复执行。
	DeleteSession func(ctx context.Context, sessionID string) error
	// DeleteSessionForEndUser 非 nil 且 Janitor 已知真实 EndUser 时优先使用，避免跨用户扫描。
	// 不知归属（日志与索引已删的重试）仍由 DeleteSession 离线恢复。
	DeleteSessionForEndUser func(ctx context.Context, endUser, sessionID string) error
}

// Recheck 是"先写、后查"的后半步：写入属于 sessionID 的数据之后复查删除记录，Session 已有删除记录时
// 以 withdraw 撤回刚才的写入并返回 gone。写入方先写后查、Janitor 先记后清，二者无论如何交错，总有一方会清除它。
// 每个存放 Session 数据的写入入口都经它复查。d 为 nil 或 sessionID 为空时
// 不检查。撤回不随 ctx 取消：写入已经生效，撤回必须完成。
func Recheck(ctx context.Context, d Deletions, sessionID string, withdraw func(context.Context) error) (gone bool, err error) {
	if d == nil || sessionID == "" {
		return false, nil
	}
	if gone, err = Deleted(ctx, d, sessionID); err != nil || !gone {
		return gone, err
	}
	return true, withdraw(context.WithoutCancel(ctx))
}

// EncodeCursor 与 DecodeCursor 编码列表位置：最后输入时间（纳秒）与 Session ID，二者共同确定唯一顺序。
func EncodeCursor(s *Session) string {
	return strconv.FormatInt(s.LastInputAt.UnixNano(), 10) + ":" + s.ID
}

func DecodeCursor(c string) (time.Time, string, error) {
	n, id, ok := strings.Cut(c, ":")
	ns, err := strconv.ParseInt(n, 10, 64)
	if !ok || err != nil {
		return time.Time{}, "", fmt.Errorf("lifecycle: invalid cursor %q", c)
	}
	return time.Unix(0, ns).UTC(), id, nil
}

// before 报告 s 在倒序列表中是否排在游标 (t, id) 之后。
func before(s *Session, t time.Time, id string) bool {
	return s.LastInputAt.Before(t) || (s.LastInputAt.Equal(t) && s.ID < id)
}

// Guard 判断 Session 是否已结束（关闭或删除），供"先写、后查"的写入方使用：
// 写入后查到已结束，就撤回自己刚写下的数据。
type Guard struct {
	Index     Index
	Deletions Deletions
}

// Ended 报告 Session 是否已关闭或已删除。索引中没有该 Session 时只看删除记录。
func (g Guard) Ended(ctx context.Context, endUser, sessionID string) (bool, error) {
	if g.Deletions != nil {
		if gone, err := Deleted(ctx, g.Deletions, sessionID); err != nil || gone {
			return gone, err
		}
	}
	if g.Index == nil {
		return false, nil
	}
	s, err := g.Index.Get(ctx, endUser, sessionID)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return !s.ClosedAt.IsZero(), nil
}

// RequestProgress 把控制库中的请求与每库删除计数分开，避免跨库 JOIN。
type RequestProgress interface {
	RequestInfo(ctx context.Context, id string) (*Request, error)
	CountRequest(ctx context.Context, id string) (sessions, completed int, err error)
}
