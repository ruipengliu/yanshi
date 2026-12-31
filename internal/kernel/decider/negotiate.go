// Package decider 提供纯 L0 v2 外部决策端点的 HTTP 客户端。
package decider

import "github.com/ruipengliu/yanshi/api/yanshi/v1/negotiation"

const (
	ProtocolMajor      = negotiation.ProtocolMajor
	ProtocolMinor      = negotiation.ProtocolMinor
	TierL0Mediated     = negotiation.TierL0Mediated
	TierStepCheckpoint = negotiation.TierStepCheckpoint
	StrictProposalJSON = negotiation.StrictProposalJSON
	EffectIntents      = negotiation.EffectIntents
	DurableControl     = negotiation.DurableControl
	UnmanagedEffects   = "unmanaged_side_effects_possible"
)

type Profile = negotiation.Profile

func StandardProfile(tier string) Profile { return negotiation.StandardProfile(tier) }
