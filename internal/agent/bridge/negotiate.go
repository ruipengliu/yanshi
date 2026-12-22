// Package bridge 协商 L1 外部循环协议，或在明确降级时转译旧整步协议。
package bridge

import (
	"yanshi/internal/decider"
)

const (
	ProtocolMajor      = decider.ProtocolMajor
	ProtocolMinor      = decider.ProtocolMinor
	TierL0Mediated     = decider.TierL0Mediated
	TierStepCheckpoint = decider.TierStepCheckpoint
	UnmanagedEffects   = decider.UnmanagedEffects
	StrictProposalJSON = decider.StrictProposalJSON
	EffectIntents      = decider.EffectIntents
	DurableControl     = decider.DurableControl
)

type Profile = decider.Profile

func StandardProfile(tier string) Profile {
	return decider.StandardProfile(tier)
}
