package agentdef

import "yanshi/internal/capability"

// Directory 是可委托的 AgentDef（capability.AgentSource），取自 AgentDef 注册表与发布配置。
type Directory struct {
	Registry *Registry
	Access   interface {
		AllowsAgent(businessLine, name string) bool
	}
}

func (d Directory) Agents(businessLine, endUser string) []capability.AgentInfo {
	seen := map[string]bool{}
	var out []capability.AgentInfo
	for _, def := range d.Registry.All() {
		if seen[def.Name] {
			continue
		}
		seen[def.Name] = true
		if d.Access != nil && !d.Access.AllowsAgent(businessLine, def.Name) {
			continue
		}
		cur, err := d.Registry.Resolve(def.Name, endUser)
		if err != nil {
			continue
		}
		out = append(out, capability.AgentInfo{Name: cur.Name, Description: cur.Description, Timeout: cur.Delegation.Timeout})
	}
	return out
}
