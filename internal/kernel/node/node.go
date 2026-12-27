// Package node 管理 Device 上的 Node：目录、待投递 Invocation（Inbox）与网关核心逻辑（Hub）。
package node

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
)

var ErrNotFound = errors.New("node: not found")

// Scope 是 Node 可见性边界：只有同一 BusinessLine、同一 EndUser 的 Session 能使用该 Node。
type Scope struct {
	BusinessLine string
	EndUser      string
}

type Info struct {
	DispatchSelection *v2.DispatchSelection
	NodeID            string
	Scope             Scope
	Label             string
	Kind              string
	HostApp           string
	Capabilities      []*v2.CapabilitySpec
	Online            bool
	LastSeen          time.Time
}

func (i *Info) Capability(name string) *v2.CapabilitySpec {
	for _, c := range i.Capabilities {
		if c.GetName() == name {
			return c
		}
	}
	return nil
}

type Directory interface {
	// Register 记录 Node 及其能力声明并标记在线，返回最终标签与连接代数。
	// 键为 (EndUser, NodeID)，不含业务线；同一键不能改换 Scope（业务线仍是授权边界）。
	Register(ctx context.Context, info Info) (label string, gen uint64, err error)
	// SetOffline 仅当 gen 仍是该 Node 最新连接代数时标记离线，避免旧连接的断开覆盖新连接。
	SetOffline(ctx context.Context, endUser, nodeID string, gen uint64) error
	Get(ctx context.Context, endUser, nodeID string) (*Info, error)
	// List 返回 Scope 内全部 Node（含离线），按标签排序。
	List(ctx context.Context, scope Scope) ([]*Info, error)
	// DeleteScope 删除 Scope 内全部 Node 的登记（EndUser 注销），返回被删除的 Node ID。
	DeleteScope(ctx context.Context, scope Scope) ([]string, error)
}

// Inbox 按 (EndUser, Node ID) 保存待投递的 Invocation 与版本；EndUser 来自认证连接或 Session 投影。
type Inbox interface {
	// 同一 call_id 禁止切换协议。PendingItems 按加入顺序返回完整快照与版本号。
	PutItem(ctx context.Context, endUser, nodeID string, item *v2.InboxItem) error
	PendingItems(ctx context.Context, endUser, nodeID string) ([]*v2.InboxItem, uint64, error)
	// Put 按 call_id 幂等地加入。已有同一调用时保留原位，只在新的截止时间更晚时换成新的（Extends）：调用转入后台时
	// 以延长的截止时间重新派发，过时的派发不会把截止时间改回去。
	Put(ctx context.Context, endUser, nodeID string, inv *v2.Invoke) error
	Remove(ctx context.Context, endUser, nodeID, callID string) error
	// RemoveAndDropEmptyVersion 撤回失去所有者的调用，若 Inbox 已空则清除其版本。
	RemoveAndDropEmptyVersion(ctx context.Context, endUser, nodeID, callID string) error
	// RemoveSession 撤回该 EndUser 下属于 Session 的调用；endUser 为空仅用于 Janitor 的离线恢复：
	// 扫描恢复 EndUser 后逐键删除，不能把跨用户删除放进同一事务。
	RemoveSession(ctx context.Context, endUser, sessionID string) error
	// Pending 只支持全裸调用快照，包含受控项时返回 ErrUnsupportedPayload。
	Pending(ctx context.Context, endUser, nodeID string) ([]*v2.Invoke, uint64, error)
	// Wait 阻塞直到收到变化通知、发现版本号已变化或 ctx 结束。
	Wait(ctx context.Context, endUser, nodeID string, version uint64) error
}

// Extends 报告 next 是否延长了 cur 的截止时间（同一调用的再次派发，见 Inbox.Put）。
func Extends(cur, next *v2.Invoke) bool {
	return next.GetDeadline().AsTime().After(cur.GetDeadline().AsTime())
}

// Waker 唤醒离线 Node 所在的 HostApp（移动推送等）。
type Waker interface {
	Wake(ctx context.Context, info *Info)
}

type Identity struct {
	BusinessLine string
	EndUser      string
	// Expires 是凭证到期时间，网关在此刻断开连接；零值表示不过期。
	Expires time.Time
}

type Authenticator interface {
	Authenticate(ctx context.Context, hello *v2.Hello) (Identity, error)
}

// TokenAuth 以 Hello.token 中业务线签发的用户令牌确定身份。
// Hello 中自报的业务线与 EndUser 只能为空或与令牌一致；服务令牌不能接入 Node。
type TokenAuth struct{ Verifier auth.Verifier }

func (a TokenAuth) Authenticate(_ context.Context, h *v2.Hello) (Identity, error) {
	p, err := a.Verifier.Verify(h.GetToken())
	if err != nil {
		return Identity{}, err
	}
	if p.Service() {
		return Identity{}, errors.New("a node must act for an end user; service tokens are not accepted")
	}
	if (h.GetBusinessLine() != "" && h.GetBusinessLine() != p.BusinessLine) || (h.GetEndUser() != "" && h.GetEndUser() != p.EndUser) {
		return Identity{}, errors.New("hello identity does not match token")
	}
	return Identity{BusinessLine: p.BusinessLine, EndUser: p.EndUser, Expires: p.Expires}, nil
}

// InsecureDevAuth 信任 Hello 中自报的身份，仅用于开发（serve -auth none，仅限回环地址）。
type InsecureDevAuth struct{}

func (InsecureDevAuth) Authenticate(_ context.Context, h *v2.Hello) (Identity, error) {
	if h.GetBusinessLine() == "" || h.GetEndUser() == "" {
		return Identity{}, errors.New("business_line and end_user are required")
	}
	return Identity{BusinessLine: h.GetBusinessLine(), EndUser: h.GetEndUser()}, nil
}

// Reserved 报告 Node ID 是否属于平台。设备不能以这些 ID 接入：否则持有合法令牌的设备可以收到他人沙箱的调用
// （含参数）并回写伪造的结果，或让自己声明的能力被当作沙箱调用执行，读到他人的工作区。
func Reserved(nodeID string) bool { return capname.IsReservedNode(nodeID) }

var labelInvalid = regexp.MustCompile(`[^a-z0-9-]+`)

// SanitizeLabel 把标签规范为 [a-z0-9-]：不含下划线，使工具名 "<label>__<capability>" 可无歧义拆分。
func SanitizeLabel(s string) string {
	s = strings.Trim(labelInvalid.ReplaceAllString(strings.ToLower(s), "-"), "-")
	if len(s) > 24 {
		s = s[:24]
	}
	switch {
	case s == "":
		s = "device"
	case capname.IsReservedLabel(s):
		s += "-device"
	}
	return s
}

var (
	ErrConflict           = errors.New("node: conflicting inbox item")
	ErrUnsupportedPayload = errors.New("node: unsupported inbox payload version")
)

// InboxItemMeta 提取三类收件箱条目的存储键。
func InboxItemMeta(item *v2.InboxItem) (callID, sessionID string, ok bool) {
	switch x := item.GetItem().(type) {
	case *v2.InboxItem_Invoke:
		return x.Invoke.GetCallId(), x.Invoke.GetSessionId(), x.Invoke.GetCallId() != ""
	case *v2.InboxItem_ControlledInvoke:
		ci := x.ControlledInvoke
		return ci.GetCallId(), ci.GetDispatch().GetCommand().GetSessionId(), ci.GetCallId() != "" && ci.GetDispatch().GetCommand() != nil
	case *v2.InboxItem_ForgetSession:
		fs := x.ForgetSession
		return fs.GetCallId(), "", fs.GetCallId() != "" && fs.GetSessionId() != ""
	default:
		return "", "", false
	}
}

// CompareControlledUpdate 按派发代次、投递序号比较已校验的调用。
func CompareControlledUpdate(cur, next *v2.ControlledInvoke) (bool, error) {
	a, b := cur.GetDispatch().GetRequest(), next.GetDispatch().GetRequest()
	ca, cb := cur.GetDispatch().GetCommand(), next.GetDispatch().GetCommand()
	if a == nil || b == nil || ca == nil || cb == nil || a.EffectId != b.EffectId ||
		ca.SessionId != cb.SessionId || a.ParamsSha256 != b.ParamsSha256 || ca.ProjectionSha256 != cb.ProjectionSha256 {
		return false, ErrConflict
	}
	if a.DispatchEpoch != b.DispatchEpoch {
		return b.DispatchEpoch > a.DispatchEpoch, nil
	}
	if a.DeliveryNo != b.DeliveryNo {
		return b.DeliveryNo > a.DeliveryNo, nil
	}
	return false, nil
}

// InboxPayload 在内存和 PG 共享相同的版本边界。版本 0 保存裸 Invoke；版本 1 保存 InboxItem（ControlledInvoke 或 ForgetSession）。
type InboxPayload struct {
	Version int16
	Data    []byte
}

func EncodeInboxItem(item *v2.InboxItem) (InboxPayload, error) {
	if _, _, ok := InboxItemMeta(item); !ok {
		return InboxPayload{}, errors.New("node: invalid inbox item")
	}
	if inv := item.GetInvoke(); inv != nil {
		b, err := proto.Marshal(inv)
		return InboxPayload{Data: b}, err
	}
	if ci := item.GetControlledInvoke(); ci != nil {
		if err := v2.ValidateControlledDispatch(ci.Dispatch); err != nil {
			return InboxPayload{}, err
		}
	}
	b, err := proto.Marshal(item)
	if err != nil {
		return InboxPayload{}, err
	}
	payload := InboxPayload{Version: 1, Data: b}
	_, err = payload.Decode()
	return payload, err
}

func (p InboxPayload) Decode() (*v2.InboxItem, error) {
	switch p.Version {
	case 0:
		inv := &v2.Invoke{}
		if err := proto.Unmarshal(p.Data, inv); err != nil {
			return nil, err
		}
		if inv.CallId == "" {
			return nil, ErrConflict
		}
		return &v2.InboxItem{Item: &v2.InboxItem_Invoke{Invoke: inv}}, nil
	case 1:
		it, err := v2.DecodeInboxItemProto(p.Data)
		if err != nil {
			return nil, err
		}
		if it.GetControlledInvoke() == nil && it.GetForgetSession() == nil {
			return nil, ErrConflict
		}
		return it, nil
	default:
		return nil, ErrUnsupportedPayload
	}
}

func (p InboxPayload) ShouldReplace(next *v2.InboxItem) (bool, error) {
	if (p.Version == 0) != (next.GetInvoke() != nil) {
		return false, ErrConflict
	}
	cur, err := p.Decode()
	if err != nil {
		return false, err
	}
	if inv := cur.GetInvoke(); inv != nil {
		return Extends(inv, next.GetInvoke()), nil
	}
	if fs := cur.GetForgetSession(); fs != nil {
		nf := next.GetForgetSession()
		if nf == nil || fs.CallId != nf.CallId || fs.SessionId != nf.SessionId {
			return false, ErrConflict
		}
		return false, nil
	}
	return CompareControlledUpdate(cur.GetControlledInvoke(), next.GetControlledInvoke())
}

// DirectPending 只返回裸 Invoke 项，拒绝混合或受控条目以免返回不完整快照。
func DirectPending(items []*v2.InboxItem, version uint64, err error) ([]*v2.Invoke, uint64, error) {
	if err != nil {
		return nil, 0, err
	}
	var out []*v2.Invoke
	for _, it := range items {
		if it.GetInvoke() == nil {
			return nil, 0, ErrUnsupportedPayload
		}
		out = append(out, it.GetInvoke())
	}
	return out, version, nil
}
