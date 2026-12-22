package agentdef

import (
	"fmt"
	"slices"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agentview"
)

func (d *Def) View() *agentview.Definition {
	out := &agentview.Definition{
		Name: d.Name, Version: d.Version, Instructions: d.Instructions, Model: d.Model,
		Capabilities: slices.Clone(d.Capabilities), MaxTurns: d.MaxTurns, Context: d.Context,
		Memory: d.Memory, Delegation: d.Delegation,
	}
	if d.Loop != nil {
		loop := *d.Loop
		loop.Models = slices.Clone(loop.Models)
		out.Loop = &loop
	}
	return out
}

func (r *Registry) Pinned(ref *v1.AgentRef) (*agentview.Definition, error) {
	d, err := r.Get(ref)
	if err != nil {
		return nil, err
	}
	return d.View(), nil
}

func (r *Registry) Select(name, version, endUser string) (*v1.AgentRef, error) {
	if version == "" {
		d, err := r.Resolve(name, endUser)
		if err != nil {
			return nil, err
		}
		return d.Ref(), nil
	}
	ref := &v1.AgentRef{Name: name, Version: version}
	if _, err := r.Get(ref); err != nil {
		return nil, err
	}
	if _, withdrawn := r.Withdrawn(ref); withdrawn {
		return nil, fmt.Errorf("agent %s@%s is withdrawn", name, version)
	}
	return ref, nil
}

func (r *Registry) Replacement(ref *v1.AgentRef) (*v1.AgentRef, bool) {
	d, ok := r.Withdrawn(ref)
	if !ok {
		return nil, false
	}
	return d.Ref(), true
}

func (r *Registry) LoopModelBounds(ref *v1.AgentRef, loop string) ([]string, bool) {
	d, err := r.Get(ref)
	if err != nil || d.Loop == nil || d.Loop.Server != loop {
		return nil, false
	}
	return slices.Clone(d.Loop.Models), true
}
