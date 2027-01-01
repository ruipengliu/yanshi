package transition

import (
	"slices"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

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
	ExitKind                policy.ExitKind
}

// IntentExit 将效果种类与策略声明的出口类型对齐；冲突或未知时返回 0（Fail-Closed）。
func IntentExit(kind v1.EffectKind, explicit policy.ExitKind) policy.ExitKind {
	var mapped policy.ExitKind
	switch kind {
	case v1.EffectKind_EFFECT_KIND_OUTPUT:
		mapped = policy.ExitReplyArtifact
	case v1.EffectKind_EFFECT_KIND_INTERACTION:
		mapped = policy.ExitInteractionCard
	case v1.EffectKind_EFFECT_KIND_SCHEDULE:
		mapped = policy.ExitScheduleWrite
	case v1.EffectKind_EFFECT_KIND_CAPABILITY, v1.EffectKind_EFFECT_KIND_CHILD_EXECUTION, v1.EffectKind_EFFECT_KIND_CANCEL:
		mapped = policy.ExitCapabilityAdapter
	}
	if explicit != 0 && explicit != mapped {
		return 0
	}
	return mapped
}

// MergeProposalIntentTaint 按单调污点格合并会话基础污点、提案/意图声明约束与目标白名单。
func MergeProposalIntentTaint(base policy.TaintContext, proposalMandatory []*v1.MandatoryConstraint, intent *v1.EffectIntent, allowedDestinations []string) policy.TaintContext {
	declared := policy.TaintContext{
		Labels:    slices.Clone(intent.GetDataLabels()),
		Mandatory: slices.Concat(proposalMandatory, intent.GetMandatory()),
	}
	t := policy.Merge(base, declared)
	return policy.Merge(t, policy.TaintContext{
		Destinations:         allowedDestinations,
		RestrictDestinations: allowedDestinations != nil,
	})
}

// BuildEffectDisclosureRequest 根据会话投影、意图与策略元数据构造披露裁决请求。
// 发给本会话用户的内置回复或本地交互不属于目录工具，保留目的端、来源和披露限制但置空 Capability。
func BuildEffectDisclosureRequest(st *session.State, intent *v1.EffectIntent, spec IntentDisclosureSpec, t policy.TaintContext, exit policy.ExitKind) policy.DisclosureRequest {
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
		exit == policy.ExitReplyArtifact &&
		spec.LocalDestination &&
		intent.GetRecipient() == st.Created.GetEndUser() &&
		intent.GetResource() != ""
	localInteraction := intent.GetKind() == v1.EffectKind_EFFECT_KIND_INTERACTION &&
		spec.AdapterID == interactionAdapterID &&
		exit == policy.ExitInteractionCard &&
		spec.LocalDestination &&
		intent.GetRecipient() == st.Created.GetEndUser()
	if localOutput || localInteraction {
		capability = nil
		allowed = spec.Capability.GetAllowedDataLabels()
	}
	return policy.DisclosureRequest{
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
