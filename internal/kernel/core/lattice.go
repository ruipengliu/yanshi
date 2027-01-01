package core

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// ExitKind 标识内核中受披露边界约束的出口类型。
type ExitKind uint8

const (
	ExitReplyArtifact ExitKind = iota + 1
	ExitInteractionCard
	ExitCapabilityAdapter
	ExitScheduleWrite
	ExitExternalLoop
)

func (k ExitKind) String() string {
	switch k {
	case ExitReplyArtifact:
		return "reply_artifact"
	case ExitInteractionCard:
		return "interaction"
	case ExitCapabilityAdapter:
		return "capability_adapter"
	case ExitScheduleWrite:
		return "schedule_write"
	case ExitExternalLoop:
		return "external_loop"
	default:
		return "unknown"
	}
}

type SourceRef struct {
	BusinessLine string `json:"business_line,omitempty"`
	Kind         string `json:"kind"`
	ID           string `json:"id"`
	Epoch        uint64 `json:"epoch,omitempty"`
	VersionRef   string `json:"version_ref,omitempty"`
}

type TaintContext struct {
	Provenance           v1.Provenance
	Labels               []string
	Destinations         []string
	RestrictDestinations bool
	ExpiresAt            time.Time
	CapabilityScope      []*v1.CapabilityVersion
	RestrictCapabilities bool
	Sources              []SourceRef
	ApprovalExpiresAt    time.Time
	ExplicitApproved     bool
	Mandatory            []*v1.MandatoryConstraint
}

// DisclosureRequest 是纯数据披露裁决请求。
type DisclosureRequest struct {
	Exit ExitKind
	TaintContext
	SessionID, BusinessLine, EndUser     string
	Destination, DestinationBusinessLine string
	Resource                             string
	Local                                bool
	AllowedLabels                        []string
	Capability                           *v1.CapabilityVersion
	ArtifactRefs                         []string
	MandatoryValidator                   v1.MandatoryValidator
	// 精确快照可为保留型工件，不能用普通附件权限核验。
	ExactSnapshotArtifactRef string
	// AllowUntrusted 仅适用于目的端显式允许的非敏感数据。
	AllowUntrusted bool
	// ReadOnly 区分读取既有定时与创建新写入。
	ReadOnly bool
}

type PolicyDecision uint8

const (
	PolicyAllow PolicyDecision = iota
	PolicyRequireApproval
	PolicyDeny
)

type DisclosureDecision struct {
	Decision             PolicyDecision
	RequiredApproval     bool
	Labels               []string
	Destinations         []string
	RestrictDestinations bool
}

// DisclosureFailure 保留核验失败的原始错误，供调用方区分暂时故障和明确拒绝。
type DisclosureFailure struct {
	Reason string
	Cause  error
}

func (e *DisclosureFailure) Error() string {
	return fmt.Sprintf("%s: %s: %v", ErrDenied, e.Reason, e.Cause)
}

func (e *DisclosureFailure) Unwrap() []error { return []error{ErrDenied, e.Cause} }

// ExternalProvenance 识别必须携带外部污点的来源。定时另行受审批约束。
func ExternalProvenance(p v1.Provenance) bool {
	switch p {
	case v1.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED, v1.Provenance_PROVENANCE_OTHER_PARTY, v1.Provenance_PROVENANCE_MODEL_RELAY:
		return true
	}
	return false
}

func (t TaintContext) Untrusted() bool {
	return ExternalProvenance(t.Provenance) || slices.Contains(t.Labels, UntrustedExternal)
}

// Restricted 供通用出口判断是否启用额外门控。
func (t TaintContext) Restricted() bool {
	return t.Provenance < 0 || t.Provenance > v1.Provenance_PROVENANCE_MODEL_RELAY ||
		t.Untrusted() || t.Provenance == v1.Provenance_PROVENANCE_USER_APPROVED_SCHEDULE ||
		len(t.Labels) != 0 ||
		t.RestrictCapabilities || t.RestrictDestinations || !t.ExpiresAt.IsZero() || len(t.Sources) != 0 || len(t.Mandatory) != 0
}

// ProvenanceRank 返回来源在单调污点格中的序位；未知枚举返回 7（Fail-Closed）。
func ProvenanceRank(p v1.Provenance) int {
	switch p {
	case v1.Provenance_PROVENANCE_UNSPECIFIED:
		return 0
	case v1.Provenance_PROVENANCE_USER_DIRECT:
		return 1
	case v1.Provenance_PROVENANCE_PLATFORM_SYSTEM:
		return 2
	case v1.Provenance_PROVENANCE_USER_APPROVED_SCHEDULE:
		return 3
	case v1.Provenance_PROVENANCE_MODEL_RELAY:
		return 4
	case v1.Provenance_PROVENANCE_OTHER_PARTY:
		return 5
	case v1.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED:
		return 6
	default:
		return 7
	}
}

// MergeTaint 保留不认识的标签和来源值，交给门控拒绝；投影重放不能丢掉这些证据。
func MergeTaint(a, b TaintContext) TaintContext {
	var combined TaintAccumulator
	combined.value.Sources = slices.Grow(combined.value.Sources, len(a.Sources)+len(b.Sources))
	combined.Add(a)
	combined.Add(b)
	return combined.Take()
}

// TaintAccumulator 逐条归并污点，最后统一排序去重。零值可用，开始归并后不可复制。
type TaintAccumulator struct {
	value TaintContext
	seen  bool
}

func (m *TaintAccumulator) Add(part TaintContext) {
	out := &m.value
	out.ExplicitApproved = (!m.seen || out.ExplicitApproved) && part.ExplicitApproved
	m.seen = true
	out.ExpiresAt = earliestTime(out.ExpiresAt, part.ExpiresAt)
	out.ApprovalExpiresAt = earliestTime(out.ApprovalExpiresAt, part.ApprovalExpiresAt)
	out.Mandatory = append(out.Mandatory, part.Mandatory...)
	out.Sources = append(out.Sources, part.Sources...)
	out.Labels = part.AppendLabels(out.Labels)
	if ar, br := ProvenanceRank(out.Provenance), ProvenanceRank(part.Provenance); br > ar || (ar == br && part.Provenance > out.Provenance) {
		out.Provenance = part.Provenance
	}
	if !out.RestrictDestinations || part.RestrictDestinations {
		out.Destinations, out.RestrictDestinations = intersectStrings(out.Destinations, out.RestrictDestinations, part.Destinations, part.RestrictDestinations)
	}
	if part.RestrictCapabilities {
		ceiling := out.CapabilityScope
		if !out.RestrictCapabilities {
			ceiling = part.CapabilityScope
		}
		out.CapabilityScope = IntersectCapabilityScope(ceiling, part.CapabilityScope)
		out.RestrictCapabilities = true
	}
}

// Take 交出独立的合并结果并复位。空集合不构成显式批准。
func (m *TaintAccumulator) Take() TaintContext {
	out := m.value
	*m = TaintAccumulator{}
	slices.Sort(out.Labels)
	out.Labels = slices.Compact(out.Labels)
	out.Sources = sortSources(out.Sources)
	return out
}

func compareSource(a, b SourceRef) int {
	return cmp.Or(cmp.Compare(a.BusinessLine, b.BusinessLine), cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.ID, b.ID),
		cmp.Compare(a.Epoch, b.Epoch), cmp.Compare(a.VersionRef, b.VersionRef))
}

func sortSources(refs []SourceRef) []SourceRef {
	slices.SortFunc(refs, compareSource)
	return slices.Compact(refs)
}

func earliestTime(a, b time.Time) time.Time {
	if a.IsZero() || (!b.IsZero() && b.Before(a)) {
		return b
	}
	return a
}

func intersectStrings(a []string, ar bool, b []string, br bool) ([]string, bool) {
	if !ar {
		a, b, ar, br = b, a, br, false
	}
	out := slices.Clone(a)
	if br {
		out = slices.DeleteFunc(out, func(s string) bool { return !slices.Contains(b, s) })
	}
	slices.Sort(out)
	return slices.Compact(out), ar
}

// CapabilityScope 表示权威能力范围解析结果；Restricted 为 true 且 Allowed 为空时表示禁止全部能力。
type CapabilityScope struct {
	Restricted bool
	Allowed    []*v1.CapabilityVersion
}

func IntersectCapabilityScope(ceiling, current []*v1.CapabilityVersion) []*v1.CapabilityVersion {
	type pair struct{ id, version string }
	active := make(map[pair]bool, len(current))
	for _, v := range current {
		if v.GetCapabilityId() != "" && v.GetCapabilityVersion() != "" {
			active[pair{v.GetCapabilityId(), v.GetCapabilityVersion()}] = true
		}
	}
	var out []*v1.CapabilityVersion
	for _, v := range ceiling {
		key := pair{v.GetCapabilityId(), v.GetCapabilityVersion()}
		if active[key] {
			out = append(out, &v1.CapabilityVersion{CapabilityId: key.id, CapabilityVersion: key.version})
			delete(active, key)
		}
	}
	slices.SortFunc(out, func(a, b *v1.CapabilityVersion) int {
		return cmp.Or(cmp.Compare(a.GetCapabilityId(), b.GetCapabilityId()), cmp.Compare(a.GetCapabilityVersion(), b.GetCapabilityVersion()))
	})
	return out
}

func TightenDecision(base, hook PolicyDecision) PolicyDecision {
	if base >= PolicyDeny || hook >= PolicyDeny {
		return PolicyDeny
	}
	return max(base, hook)
}

func TightenDisclosure(base, hook DisclosureDecision) DisclosureDecision {
	destinations, restricted := intersectStrings(base.Destinations, base.RestrictDestinations, hook.Destinations, hook.RestrictDestinations)
	labels, err := NormalizeLabels(slices.Concat(base.Labels, hook.Labels))
	decision := TightenDecision(base.Decision, hook.Decision)
	if err != nil {
		decision = PolicyDeny
	}
	required := base.RequiredApproval || hook.RequiredApproval || decision == PolicyRequireApproval
	if required {
		decision = TightenDecision(decision, PolicyRequireApproval)
	}
	return DisclosureDecision{
		Decision:             decision,
		RequiredApproval:     required,
		Labels:               labels,
		Destinations:         destinations,
		RestrictDestinations: restricted,
	}
}

// AppendLabels 仅投影显式标签与来源隐含标签。授权仍须合并完整的 TaintContext。
func (t TaintContext) AppendLabels(dst []string) []string {
	dst = append(dst, t.Labels...)
	if ExternalProvenance(t.Provenance) {
		dst = append(dst, UntrustedExternal)
	}
	return dst
}

const (
	UntrustedExternal  = "taint:untrusted_external"
	ThirdParty         = "origin:third_party"
	businessLinePrefix = "origin:bl:"
)

func NormalizeLabels(labels []string) ([]string, error) {
	out := slices.Clone(labels)
	for _, label := range out {
		if !validLabel(label) {
			return nil, fmt.Errorf("%w: invalid data label", ErrDenied)
		}
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}

func validLabel(label string) bool {
	if label == UntrustedExternal || label == ThirdParty {
		return true
	}
	for _, prefix := range []string{"sensitivity:", businessLinePrefix} {
		part, ok := strings.CutPrefix(label, prefix)
		if !ok {
			continue
		}
		if part == "" || !utf8.ValidString(part) || strings.ContainsFunc(part, func(r rune) bool {
			return unicode.IsControl(r) || unicode.IsSpace(r) || unicode.Is(unicode.Cf, r)
		}) {
			return false
		}
		return !strings.ContainsAny(part, ":*/\\")
	}
	return false
}

func OriginBusinessLines(labels []string) []string {
	var out []string
	for _, label := range labels {
		if line, ok := strings.CutPrefix(label, businessLinePrefix); ok && validLabel(label) {
			out = append(out, line)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// HasSensitiveLabel 按披露策略判断已规范化的标签是否包含敏感来源。
func HasSensitiveLabel(labels []string) bool { return sensitiveLabels(labels) }

func sensitiveLabels(labels []string) bool {
	return slices.ContainsFunc(labels, func(label string) bool {
		return strings.HasPrefix(label, "sensitivity:") ||
			strings.HasPrefix(label, businessLinePrefix) || label == ThirdParty
	})
}

// 内置适配器标识常量，避免纯转移包反向依赖 internal/kernel/effect。
const (
	outputAdapterID      = "output"
	interactionAdapterID = "interaction"
)

// IntentDisclosureSpec 是构造效果披露请求所需的纯策略元数据。
type IntentDisclosureSpec struct {
	AdapterID               string
	Capability              *v1.AdapterCapabilitySpec
	DestinationBusinessLine string
	LocalDestination        bool
	AllowUntrusted          bool
	AllowedDestinations     []string
	ExitKind                ExitKind
}

// IntentExit 将效果种类与策略声明的出口类型对齐；冲突或未知时返回 0（Fail-Closed）。
func IntentExit(kind v1.EffectKind, explicit ExitKind) ExitKind {
	var mapped ExitKind
	switch kind {
	case v1.EffectKind_EFFECT_KIND_OUTPUT:
		mapped = ExitReplyArtifact
	case v1.EffectKind_EFFECT_KIND_INTERACTION:
		mapped = ExitInteractionCard
	case v1.EffectKind_EFFECT_KIND_SCHEDULE:
		mapped = ExitScheduleWrite
	case v1.EffectKind_EFFECT_KIND_CAPABILITY, v1.EffectKind_EFFECT_KIND_CHILD_EXECUTION, v1.EffectKind_EFFECT_KIND_CANCEL:
		mapped = ExitCapabilityAdapter
	}
	if explicit != 0 && explicit != mapped {
		return 0
	}
	return mapped
}

// MergeProposalIntentTaint 按单调污点格合并会话基础污点、提案/意图声明约束与目标白名单。
func MergeProposalIntentTaint(base TaintContext, proposalMandatory []*v1.MandatoryConstraint, intent *v1.EffectIntent, allowedDestinations []string) TaintContext {
	declared := TaintContext{
		Labels:    slices.Clone(intent.GetDataLabels()),
		Mandatory: slices.Concat(proposalMandatory, intent.GetMandatory()),
	}
	t := MergeTaint(base, declared)
	return MergeTaint(t, TaintContext{
		Destinations:         allowedDestinations,
		RestrictDestinations: allowedDestinations != nil,
	})
}

// BuildEffectDisclosureRequest 根据会话投影、意图与策略元数据构造披露裁决请求。
// 发给本会话用户的内置回复或本地交互不属于目录工具，保留目的端、来源和披露限制但置空 Capability。
func BuildEffectDisclosureRequest(st *State, intent *v1.EffectIntent, spec IntentDisclosureSpec, t TaintContext, exit ExitKind) DisclosureRequest {
	allowed := spec.Capability.GetAllowedDataLabels()
	if allowed == nil {
		allowed = []string{}
	}
	capability := &v1.CapabilityVersion{
		CapabilityId:      spec.Capability.GetCapabilityId(),
		CapabilityVersion: spec.Capability.GetCapabilityVersion(),
	}
	localOutput := intent.GetKind() == v1.EffectKind_EFFECT_KIND_OUTPUT &&
		spec.AdapterID == outputAdapterID &&
		exit == ExitReplyArtifact &&
		spec.LocalDestination &&
		intent.GetRecipient() == st.Created.GetEndUser() &&
		intent.GetResource() != ""
	localInteraction := intent.GetKind() == v1.EffectKind_EFFECT_KIND_INTERACTION &&
		spec.AdapterID == interactionAdapterID &&
		exit == ExitInteractionCard &&
		spec.LocalDestination &&
		intent.GetRecipient() == st.Created.GetEndUser()
	if localOutput || localInteraction {
		capability = nil
		allowed = spec.Capability.GetAllowedDataLabels()
	}
	return DisclosureRequest{
		Exit:                    exit,
		TaintContext:            t,
		SessionID:               st.SessionID,
		BusinessLine:            st.Created.GetBusinessLine(),
		EndUser:                 st.Created.GetEndUser(),
		Destination:             intent.GetRecipient(),
		DestinationBusinessLine: spec.DestinationBusinessLine,
		Local:                   spec.LocalDestination,
		AllowUntrusted:          spec.AllowUntrusted,
		AllowedLabels:           allowed,
		Capability:              capability,
	}
}

// DisclosureBinding 描述效果随提案保存的授权披露上下文。
type DisclosureBinding struct {
	Exit                 ExitKind
	Kind                 v1.EffectKind
	Taint                TaintContext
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
func (r *DisclosureRecord) Digest(st *State, id string, inputs []string) (string, error) {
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
func (r *DisclosureRecord) bindInputs(st *State) ([]string, error) {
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
	var kept []SourceRef
	for _, src := range sources {
		if _, ok := history[src.ID]; ok && src == (SourceRef{Kind: "input", ID: src.ID}) {
			history[src.ID] = true
			continue
		}
		kept = append(kept, src)
	}
	for _, included := range history {
		if !included {
			return nil, ErrDenied
		}
	}
	r.InputPrefix = true
	r.Binding.Taint.Sources = kept
	return ids, nil
}

// EncodeEffectDisclosure 将效果披露绑定编码为带摘要的不可变证据 JSON。
func EncodeEffectDisclosure(st *State, id string, b DisclosureBinding) ([]byte, error) {
	if id == "" || st.Created == nil || b.SessionSeq == 0 || b.SessionSeq != st.Seq {
		return nil, ErrDenied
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
func DecodeEffectDisclosure(st *State, id string, data []byte) (*DisclosureBinding, error) {
	var record DisclosureRecord
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if dec.Decode(&record) != nil || record.Version != DisclosureVersion || id == "" || st.Created == nil {
		return nil, ErrDenied
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, ErrDenied
	}
	b := &record.Binding
	if b.SessionSeq == 0 || b.SessionSeq > st.Seq {
		return nil, ErrDenied
	}
	var ids []string
	if record.InputPrefix {
		ids = st.InputSourcesThrough(b.SessionSeq)
		if len(ids) == 0 {
			return nil, ErrDenied
		}
	}
	digest, err := record.Digest(st, id, ids)
	if err != nil || record.SHA256 != digest {
		return nil, ErrDenied
	}
	if record.InputPrefix {
		b.Taint.Sources = slices.Grow(b.Taint.Sources, len(ids))
		for _, input := range ids {
			b.Taint.Sources = append(b.Taint.Sources, SourceRef{Kind: "input", ID: input})
		}
	}
	return b, nil
}
