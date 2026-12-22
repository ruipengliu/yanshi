package modelgw

import (
	"errors"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

var ErrLoopAgent = errors.New("the agent does not belong to this loop")

type LoopAgents interface {
	LoopModelBounds(*v1.AgentRef, string) ([]string, bool)
}

type LoopAccess interface {
	AllowsAgent(businessLine, name string) bool
}

// LoopModels 将已验签的旧步声明约束到业务线当前登记的 AgentDef。
func LoopModels(agents LoopAgents, access LoopAccess, businessLine, loop string, ref *v1.AgentRef) ([]string, error) {
	if agents == nil {
		return nil, ErrLoopAgent
	}
	models, ok := agents.LoopModelBounds(ref, loop)
	if !ok || (access != nil && !access.AllowsAgent(businessLine, ref.GetName())) {
		return nil, ErrLoopAgent
	}
	return models, nil
}
