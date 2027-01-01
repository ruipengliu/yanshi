package transition

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"slices"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// DisclosureBinding 描述效果随提案保存的授权披露上下文。
type DisclosureBinding struct {
	Exit                 policy.ExitKind
	Kind                 v1.EffectKind
	Taint                policy.TaintContext
	ArtifactRefs         []string
	RequiresApproval     bool
	ApprovalParams       []string `json:",omitempty"`
	CanonicalizerVersion string   `json:",omitempty"`
	PolicyVersion        string   `json:",omitempty"`
	Operation            string   `json:",omitempty"`
	ReceiverID           string   `json:",omitempty"`
	SessionSeq           uint64
}

// DisclosureRecord 是效果随提案保存的授权证据。摘要检测误配和内容损坏，
// 不能替代可信日志或派发前的权限复查。字段语义改变时必须递增版本。
type DisclosureRecord struct {
	Version     int
	InputPrefix bool
	Binding     DisclosureBinding
	SHA256      string
}

// DisclosureVersion 是 DisclosureRecord 的当前序列化版本。
const DisclosureVersion = 1

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// Digest 计算 DisclosureRecord 绑定给定输入前缀后的 SHA-256 摘要。
func (r *DisclosureRecord) Digest(st *session.State, id string, inputs []string) (string, error) {
	raw, err := json.Marshal(struct {
		SessionID, BusinessLine, EndUser, EffectID string
		InputIDs                                   []string
		Binding                                    DisclosureBinding
	}{st.SessionID, st.Created.GetBusinessLine(), st.Created.GetEndUser(), id, inputs, r.Binding})
	if err != nil {
		return "", err
	}
	return sha256Hex(raw), nil
}

// bindInputs 对不可变日志前缀只保存引用；只有完整绑定前缀中的全部普通输入才允许缩减。
func (r *DisclosureRecord) bindInputs(st *session.State) ([]string, error) {
	const minInputs = 4
	sources := r.Binding.Taint.Sources
	if len(sources) < minInputs {
		return nil, nil
	}
	ids := st.InputSourcesThrough(r.Binding.SessionSeq)
	if len(ids) < minInputs {
		return nil, nil
	}
	history := make(map[string]bool, len(ids))
	for _, input := range ids {
		history[input] = false
	}
	var kept []policy.SourceRef
	for _, src := range sources {
		if _, ok := history[src.ID]; ok && src == (policy.SourceRef{Kind: "input", ID: src.ID}) {
			history[src.ID] = true
			continue
		}
		kept = append(kept, src)
	}
	for _, included := range history {
		if !included {
			return nil, policy.ErrDenied
		}
	}
	r.InputPrefix = true
	r.Binding.Taint.Sources = kept
	return ids, nil
}

// EncodeEffectDisclosure 将效果披露绑定编码为带摘要的不可变证据 JSON。
func EncodeEffectDisclosure(st *session.State, id string, b DisclosureBinding) ([]byte, error) {
	if id == "" || st.Created == nil || b.SessionSeq == 0 || b.SessionSeq != st.Seq {
		return nil, policy.ErrDenied
	}
	record := DisclosureRecord{Version: DisclosureVersion, Binding: b}
	prefix, err := record.bindInputs(st)
	if err != nil {
		return nil, err
	}
	record.SHA256, err = record.Digest(st, id, prefix)
	if err != nil {
		return nil, err
	}
	return json.Marshal(record)
}

// DecodeEffectDisclosure 校验并还原效果披露证据；缺失、版本未知或归属不匹配时 Fail-Closed 拒绝。
func DecodeEffectDisclosure(st *session.State, id string, data []byte) (*DisclosureBinding, error) {
	var record DisclosureRecord
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if dec.Decode(&record) != nil || record.Version != DisclosureVersion || id == "" || st.Created == nil {
		return nil, policy.ErrDenied
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, policy.ErrDenied
	}
	b := &record.Binding
	if b.SessionSeq == 0 || b.SessionSeq > st.Seq {
		return nil, policy.ErrDenied
	}
	var ids []string
	if record.InputPrefix {
		ids = st.InputSourcesThrough(b.SessionSeq)
		if len(ids) == 0 {
			return nil, policy.ErrDenied
		}
	}
	digest, err := record.Digest(st, id, ids)
	if err != nil || record.SHA256 != digest {
		return nil, policy.ErrDenied
	}
	if record.InputPrefix {
		b.Taint.Sources = slices.Grow(b.Taint.Sources, len(ids))
		for _, input := range ids {
			b.Taint.Sources = append(b.Taint.Sources, policy.SourceRef{Kind: "input", ID: input})
		}
	}
	return b, nil
}
