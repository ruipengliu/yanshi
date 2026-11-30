package modelgw

import (
	"errors"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/agentdef"
)

var ErrLoopAgent = errors.New("the agent does not belong to this loop")

type LoopAgents interface {
	Get(*v1.AgentRef) (*agentdef.Def, error)
}

type LoopAccess interface {
	AllowsAgent(businessLine, name string) bool
}

// LoopModels 将已验签的旧步声明约束到业务线当前登记的 AgentDef。
func LoopModels(agents LoopAgents, access LoopAccess, businessLine, loop string, ref *v1.AgentRef) ([]string, error) {
	if agents == nil {
		return nil, ErrLoopAgent
	}
	def, err := agents.Get(ref)
	if err != nil || def.Loop == nil || def.Loop.Server != loop || (access != nil && !access.AllowsAgent(businessLine, ref.GetName())) {
		return nil, ErrLoopAgent
	}
	return def.Loop.Models, nil
}
