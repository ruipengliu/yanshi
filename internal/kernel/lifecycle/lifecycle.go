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

	"github.com/ruipengliu/yanshi/spi/storage"
)

// ErrGone 表示删除记录已生效，禁止再写入会话。
var ErrGone = storage.ErrGone

var ErrNotFound = storage.ErrNotFound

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

// AgentFilter 按目标名称筛选 Session：Only 非空时只含它，否则排除 Except 中的名称（为空时不筛选）。
type AgentFilter = storage.AgentFilter

// Session 是 Session 索引中的一行。
type Session = storage.SessionRecord

type Index = storage.SessionIndex

// ReasonRetention 是按保留期到期删除的原因（Tombstone.Reason）。
const ReasonRetention = "retention"

// ReasonErasure 删除原文副本所在的 Session，保留既有 Memory 供用户决定。
const ReasonErasure = "erasure"

// KeepsMemory 报告该删除原因是否保留删除记录之前写入的 Memory。
func KeepsMemory(reason string) bool {
	return reason == ReasonRetention || reason == ReasonErasure
}

// Tombstone 是一条删除记录。不含 EndUser：删除完成后不应再留存个人标识。
type Tombstone = storage.SessionTombstone

// Request 是一次按 EndUser 的删除请求（注销账号）的进度。
type Request = storage.DeletionRequest

type (
	EndUserTombstoneReader = storage.EndUserTombstoneReader
	TombstoneReader        = storage.TombstoneReader
	Deletions              = storage.DeletionStore
)

// Watcher 是 Deletions 的可选接口：WaitDeleted 阻塞到 Session 有删除记录为止（返回 nil），或 ctx 结束。
type Watcher = storage.DeletionWatcher

// Deleted 报告 Session 是否已有删除记录（不论清理是否完成）。
func Deleted(ctx context.Context, d TombstoneReader, sessionID string) (bool, error) {
	return storage.Deleted(ctx, d, sessionID)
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
func Recheck(ctx context.Context, d TombstoneReader, sessionID string, withdraw func(context.Context) error) (gone bool, err error) {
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
		return time.Time{}, "", fmt.Errorf("%w: invalid cursor", storage.ErrInvalid)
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
	Deletions TombstoneReader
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
