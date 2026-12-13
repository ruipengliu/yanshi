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
		desc := cur.Description
		if desc == "" {
			desc = "把任务委托给 Agent " + cur.Name
		}
		desc += " 用户点名委托分析、调研或建议时，主题和目标足以启动，立即将原始请求作为 task 调用一次。可选背景留空，让专员注明假设，不要先追问。实际操作对象不明确或指定文件缺失时先澄清，交接文件列入 artifacts。遵守审批。转入后台时告知稍后报告，收到结果后据实转述，不重复委托。"
		out = append(out, capability.AgentInfo{Name: cur.Name, Description: desc, Timeout: cur.Delegation.Timeout})
	}
	return out
}
