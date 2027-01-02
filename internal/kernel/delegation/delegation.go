// Package delegation 实现 Agent 之间的委托：Agent 在模型眼里是一种 Capability，
// 在平台眼里是一次路由调用，目标是由调用派生的子 Session。子 Run 继承 Run 的全部语义（租约、fencing、挂起、
// 中断、删除、计量），终态作为父调用的外部结果写回。
package delegation

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

// ContextSchemaURI 是委托背景上下文块的标准 Schema URI。
const ContextSchemaURI = "yanshi://delegation/context/v1"

// Request 描述一次从父执行派发到子 Session 的委托请求。
type Request struct {
	ParentSessionID string
	ParentExecID    string
	EffectID        string
	TargetID        string
	ParamsJSON      string
}

// ChildSessionID 由父 Session 与调用 ID 推导子 Session ID：重复派发（重新投递、Worker 崩溃后接管）命中同一个
// 子 Session，派发因此幂等。子 Session 自身独立选槽，不继承父 Session 的数据槽。
func ChildSessionID(parentSession, callID, endUser string) (string, error) {
	if !ids.ValidSessionID(parentSession) {
		return "", fmt.Errorf("delegation: invalid parent session ID")
	}
	if endUser == "" {
		return "", fmt.Errorf("delegation: EndUser is required")
	}
	h := sha256.Sum256([]byte(parentSession + "\x00" + callID))
	return ids.SessionID(hex.EncodeToString(h[:16]), endUser)
}

// InputID 是子 Session 中委托输入的输入 ID：重复提交返回首次的结果（service.SubmitDelegated 去重），投影据此记下
// 委托 Run（session.State.Delegated）。
func InputID(callID string) string { return session.DelegatedInputID(callID) }

// Args 是委托工具的输入。
type Args struct {
	Task    string `json:"task"`
	Context string `json:"context"`
	// Artifacts 是交给子 Run 的父 Session 工件（artifact://<id> 或工件 ID）：平台在派发时复制进子 Session，
	// 子 Run 只看得到点名的工件。
	Artifacts []string `json:"artifacts"`
}

// MaxArtifacts 是一次委托在每个方向上至多复制的工件数。
const MaxArtifacts = 8

// ParseArgs 解析并检查委托工具的参数；Artifacts 规整为去重的工件 ID。
func ParseArgs(argumentsJSON string) (Args, error) {
	var a Args
	if err := json.Unmarshal([]byte(argumentsJSON), &a); err != nil {
		return a, fmt.Errorf("invalid arguments: %w", err)
	}
	if strings.TrimSpace(a.Task) == "" {
		return a, fmt.Errorf("invalid arguments: task is required")
	}
	var ids []string
	for _, ref := range a.Artifacts {
		ref = strings.TrimSpace(ref)
		id, ok := artifact.ParseURI(ref)
		if !ok {
			id = ref
		}
		if !artifactID.MatchString(id) {
			return a, fmt.Errorf("invalid arguments: artifacts must be artifact://<id> references, got %q", ref)
		}
		if !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	if len(ids) > MaxArtifacts {
		return a, fmt.Errorf("invalid arguments: at most %d artifacts per delegation, got %d", MaxArtifacts, len(ids))
	}
	a.Artifacts = ids
	return a, nil
}

// artifactID 匹配带版本的工件 ID。回复中的工件引用按它识别：模型看到的是
// "[artifact art_…: 名称, 类型, 大小]"，常常只写出 ID 而不带 artifact:// 前缀。
var artifactID = regexp.MustCompile(`^art_v1_[A-Za-z0-9_-]{1,64}$`)

var artifactRef = regexp.MustCompile(`art_v1_[A-Za-z0-9_-]{1,64}`)

// CopyID 推导复制进 dstSession 的工件 ID：同一次委托、同一个来源总得到同一个 ID，重复派发与重复回写因此
// 不产生第二份副本。
func CopyID(dstSession, callID, srcID string) (string, error) {
	h := sha256.Sum256([]byte(dstSession + "\x00" + callID + "\x00" + srcID))
	return ids.WithSession("art", hex.EncodeToString(h[:16]), dstSession)
}
