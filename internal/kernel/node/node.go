// Package node 管理 Device 上的 Node：目录、待投递 Invocation（Inbox）与网关核心逻辑（Hub）。
package node

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
	spiauth "github.com/ruipengliu/yanshi/spi/auth"
	"github.com/ruipengliu/yanshi/spi/storage"
)

var ErrNotFound = storage.ErrNodeNotFound

// Scope 是 Node 可见性边界：只有同一 BusinessLine、同一 EndUser 的 Session 能使用该 Node。
type Scope = storage.NodeScope

type Info = storage.NodeInfo

type Directory = storage.NodeDirectory

// Inbox 按 (EndUser, Node ID) 保存待投递的 Invocation 与版本；EndUser 来自认证连接或 Session 投影。
type Inbox = storage.NodeInbox

// Extends 报告 next 是否延长了 cur 的截止时间（同一调用的再次派发，见 Inbox.Put）。
func Extends(cur, next *v1.DispatchInvoke) bool {
	return next.GetDeadline().AsTime().After(cur.GetDeadline().AsTime())
}

type Identity struct {
	BusinessLine string
	EndUser      string
	// Expires 是凭证到期时间，网关在此刻断开连接；零值表示不过期。
	Expires time.Time
	// AuthzVersion 是握手认证时绑定的授权版本号。
	AuthzVersion uint64
	// Claims 保存外部认证器核验的不可变声明（保持结构体可比较性）。
	Claims *auth.ExternalClaims
}

type Authenticator interface {
	Authenticate(ctx context.Context, hello *v1.Hello) (Identity, error)
}

// TokenAuth 以 Hello.token 中业务线签发的用户令牌确定身份。
// Hello 中自报的业务线与 EndUser 只能为空或与令牌一致；服务令牌不能接入 Node。
type TokenAuth struct{ Verifier auth.Verifier }

func (a TokenAuth) Authenticate(ctx context.Context, h *v1.Hello) (Identity, error) {
	p, err := a.Verifier.Verify(ctx, h.GetToken())
	if err != nil {
		return Identity{}, err
	}
	if p.Unrestricted || p.Service() || p.BusinessLine == "" || p.EndUser == "" {
		return Identity{}, errors.New("a node must act for an end user; service or unrestricted tokens are not accepted")
	}
	if (h.GetBusinessLine() != "" && h.GetBusinessLine() != p.BusinessLine) || (h.GetEndUser() != "" && h.GetEndUser() != p.EndUser) {
		return Identity{}, errors.New("hello identity does not match token")
	}
	return Identity{BusinessLine: p.BusinessLine, EndUser: p.EndUser, Expires: p.Expires, AuthzVersion: p.AuthzVersion(), Claims: p.ExternalClaims()}, nil
}

// AuthenticatorFromSPI 将可选 spi/auth.NodeAuthenticator 适配为节点鉴权器；
// 未提供时回退到基于 Verifier 的 TokenAuth。
func AuthenticatorFromSPI(na spiauth.NodeAuthenticator, fallback auth.Verifier) Authenticator {
	if na == nil {
		return TokenAuth{Verifier: fallback}
	}
	return spiNodeAuth{na: na}
}

type spiNodeAuth struct {
	na spiauth.NodeAuthenticator
}

func (a spiNodeAuth) Authenticate(ctx context.Context, h *v1.Hello) (Identity, error) {
	p, err := a.na.VerifyNode(ctx, h.GetToken())
	if err != nil || p.Unrestricted || p.IsService || p.Tenant.BusinessLine == "" || p.Tenant.EndUser == "" {
		return Identity{}, auth.ErrUnauthenticated
	}
	if h.GetBusinessLine() != "" && h.GetBusinessLine() != p.Tenant.BusinessLine {
		return Identity{}, auth.ErrUnauthenticated
	}
	if h.GetEndUser() != "" && h.GetEndUser() != p.Tenant.EndUser {
		return Identity{}, auth.ErrUnauthenticated
	}
	return Identity{
		BusinessLine: p.Tenant.BusinessLine,
		EndUser:      p.Tenant.EndUser,
		Claims:       auth.NewExternalClaims(p.Subject, p.ClientID, p.Tenant.IdentityDomain, p.Scopes),
	}, nil
}

// InsecureDevAuth 信任 Hello 中自报的身份，仅用于开发（serve -auth none，仅限回环地址）。
type InsecureDevAuth struct{}

func (InsecureDevAuth) Authenticate(_ context.Context, h *v1.Hello) (Identity, error) {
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
	ErrConflict           = storage.ErrNodeConflict
	ErrUnsupportedPayload = storage.ErrNodeUnsupportedPayload
)

// InboxItemMeta 提取收件箱条目的存储键。
func InboxItemMeta(item *v1.InboxItem) (callID, sessionID string, ok bool) {
	switch x := item.GetItem().(type) {
	case *v1.InboxItem_Invoke:
		inv := x.Invoke
		if inv.GetCallId() == "" {
			return "", "", false
		}
		if d := inv.GetDispatch(); d != nil {
			return inv.GetCallId(), d.GetCommand().GetSessionId(), d.GetCommand() != nil
		}
		return inv.GetCallId(), inv.GetSessionId(), true
	case *v1.InboxItem_ForgetSession:
		fs := x.ForgetSession
		return fs.GetCallId(), "", fs.GetCallId() != "" && fs.GetSessionId() != ""
	default:
		return "", "", false
	}
}

// CompareControlledUpdate 按派发代次、投递序号比较已校验的调用。
func CompareControlledUpdate(cur, next *v1.DispatchInvoke) (bool, error) {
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

// InboxPayload 在内存和 PG 共享统一的编码版本边界（版本 1 保存完整 InboxItem）。
type InboxPayload struct {
	Version int16
	Data    []byte
}

func EncodeInboxItem(item *v1.InboxItem) (InboxPayload, error) {
	if _, _, ok := InboxItemMeta(item); !ok {
		return InboxPayload{}, errors.New("node: invalid inbox item")
	}
	if inv := item.GetInvoke(); inv != nil && inv.GetDispatch() != nil {
		if err := v1.ValidateControlledDispatch(inv.GetDispatch()); err != nil {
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

func (p InboxPayload) Decode() (*v1.InboxItem, error) {
	switch p.Version {
	case 0:
		inv := &v1.DispatchInvoke{}
		if err := proto.Unmarshal(p.Data, inv); err != nil {
			return nil, err
		}
		if inv.GetCallId() == "" {
			return nil, ErrConflict
		}
		return &v1.InboxItem{Item: &v1.InboxItem_Invoke{Invoke: inv}}, nil
	case 1:
		it, err := v1.DecodeInboxItemProto(p.Data)
		if err != nil {
			return nil, err
		}
		if it.GetInvoke() == nil && it.GetForgetSession() == nil {
			return nil, ErrConflict
		}
		return it, nil
	default:
		return nil, ErrUnsupportedPayload
	}
}

func (p InboxPayload) ShouldReplace(next *v1.InboxItem) (bool, error) {
	cur, err := p.Decode()
	if err != nil {
		return false, err
	}
	if fs := cur.GetForgetSession(); fs != nil {
		nf := next.GetForgetSession()
		if nf == nil || fs.CallId != nf.CallId || fs.SessionId != nf.SessionId {
			return false, ErrConflict
		}
		return false, nil
	}
	curInv, nextInv := cur.GetInvoke(), next.GetInvoke()
	if curInv == nil || nextInv == nil || (curInv.GetDispatch() != nil) != (nextInv.GetDispatch() != nil) {
		return false, ErrConflict
	}
	if curInv.GetDispatch() != nil {
		return CompareControlledUpdate(curInv, nextInv)
	}
	return Extends(curInv, nextInv), nil
}

// DirectPending 只返回非受控的裸调用项，拒绝混合或受控条目以免返回不完整快照。
func DirectPending(items []*v1.InboxItem, version uint64, err error) ([]*v1.DispatchInvoke, uint64, error) {
	if err != nil {
		return nil, 0, err
	}
	var out []*v1.DispatchInvoke
	for _, it := range items {
		inv := it.GetInvoke()
		if inv == nil || inv.GetDispatch() != nil {
			return nil, 0, ErrUnsupportedPayload
		}
		out = append(out, inv)
	}
	return out, version, nil
}
