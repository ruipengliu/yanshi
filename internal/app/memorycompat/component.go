// Package memorycompat 装配入口 A 的兼容记忆与内核受管接口。
package memorycompat

import (
	"context"
	"fmt"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	l1 "yanshi/internal/agent/memory"
	"yanshi/internal/capability"
	"yanshi/internal/capability/capname"
	"yanshi/internal/consent"
	"yanshi/internal/memory"
)

type Component struct {
	*memory.Authority
	Policy *l1.Service
	Health func(context.Context, string, string) (bool, error)
}

func New(a *memory.Authority, p *l1.Service) *Component {
	a.Labels, a.Classify, a.Duplicate, a.RecordedOn = l1.Labels, l1.SourceLabels, l1.Duplicate, p.Date
	for _, cat := range l1.Categories {
		a.Categories = append(a.Categories, cat.Category)
	}
	a.KeepSuperseded, a.KeepExpired, a.ValidateReplacement = l1.KeepSuperseded, l1.KeepExpired, l1.ValidateReplacement
	c := &Component{Authority: a, Policy: p}
	a.ConsentAllowed = func(ctx context.Context, line, user string, kind consent.Kind) (bool, error) {
		if kind != l1.HealthConsent || c.Health == nil {
			return false, nil
		}
		return c.Health(ctx, line, user)
	}
	return c
}

func (c *Component) writeContext(ctx context.Context, r l1.SaveRequest) context.Context {
	return memory.WithReader(ctx, c.Editor(ctx, memory.Subject{BusinessLine: r.BusinessLine, EndUser: r.EndUser,
		SessionID: r.SessionID, CallID: r.CallID}))
}

func (c *Component) Save(ctx context.Context, r l1.SaveRequest) (*memory.Memory, error) {
	return c.Policy.Save(c.writeContext(ctx, r), r)
}

func (c *Component) Check(ctx context.Context, r l1.SaveRequest) error {
	return c.Policy.Check(c.WithConsentCheck(ctx, memory.Subject{BusinessLine: r.BusinessLine, EndUser: r.EndUser,
		SessionID: r.SessionID, CallID: r.CallID}), r)
}

func (c *Component) Search(ctx context.Context, user, reader, text string, limit int) ([]memory.Hit, error) {
	return c.search(ctx, user, reader, text, limit, false)
}

func (c *Component) SearchHistory(ctx context.Context, user, reader, text string, limit int) ([]memory.Hit, error) {
	return c.search(ctx, user, reader, text, limit, true)
}

func (c *Component) search(ctx context.Context, user, reader, text string, limit int, history bool) ([]memory.Hit, error) {
	ctx = memory.WithReader(ctx, c.Reader(ctx, memory.Subject{BusinessLine: reader, EndUser: user}))
	return c.Policy.Search(ctx, text, limit, history)
}

func (c *Component) Related(ctx context.Context, m *memory.Memory, limit int) ([]memory.Hit, error) {
	ctx = memory.WithReader(ctx, c.Reader(ctx, memory.Subject{BusinessLine: m.BusinessLine, EndUser: m.EndUser}))
	return c.Policy.Related(ctx, m, limit)
}

func (c *Component) List(ctx context.Context, line, user string, cat memory.Category, q string, history bool, limit int) ([]memory.Hit, error) {
	if cat != "" && !l1.ValidCategory(cat) {
		return nil, fmt.Errorf("%w: unknown category %q", memory.ErrRejected, cat)
	}
	rows, err := c.OwnersList(ctx, line, user, cat, history)
	if err != nil {
		return nil, err
	}
	return l1.List(rows, q, limit), nil
}

func (c *Component) CreateGrant(ctx context.Context, user, from, to string, cats []memory.Category, expires time.Time) (*memory.Grant, error) {
	return c.Authority.CreateGrant(ctx, user, from, to, cats, expires, l1.ValidCategory)
}

func (c *Component) ForgetCategory(ctx context.Context, line, user string, cat memory.Category) (int, error) {
	if !l1.ValidCategory(cat) {
		return 0, fmt.Errorf("%w: unknown category %q", memory.ErrRejected, cat)
	}
	return c.EraseCategory(ctx, line, user, cat)
}

func (c *Component) ConsentPurger(kind consent.Kind) func(context.Context, string, string) (int, error) {
	cat, ok := l1.ConsentCategory(kind)
	if !ok {
		return nil
	}
	return func(ctx context.Context, line, user string) (int, error) {
		return c.EraseCategory(ctx, line, user, cat)
	}
}

func (c *Component) Capabilities() []capability.Capability {
	caps := l1.Capabilities(c.Policy)
	for i, candidate := range caps {
		caps[i] = c.bindCapability(candidate)
	}
	return caps
}

func (c *Component) bindCapability(candidate capability.Capability) capability.Capability {
	spec := candidate.Spec()
	subject := func(inv capability.Invocation) memory.Subject {
		return memory.Subject{BusinessLine: inv.BusinessLine, EndUser: inv.EndUser,
			SessionID: inv.SessionID, RunID: inv.RunID, CallID: inv.CallID}
	}
	return capability.Func{
		S: spec,
		Pre: func(ctx context.Context, inv capability.Invocation) error {
			checker, ok := candidate.(capability.Checker)
			if !ok {
				return nil
			}
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			inv.State, inv.Agent = nil, nil
			return checker.Check(c.WithConsentCheck(ctx, subject(inv)), inv)
		},
		Fn: func(ctx context.Context, inv capability.Invocation) ([]*v1.ContentBlock, error) {
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			who := subject(inv)
			inv.State, inv.Agent = nil, nil
			if spec.Name == capname.MemorySaveCapability || spec.Name == capname.MemoryForgetCapability {
				if !memory.ToolCommandMatches(ctx, who, spec.Name, inv.Arguments) {
					return nil, memory.ErrRejected
				}
			}
			switch spec.Name {
			case capname.MemorySaveCapability:
				r, o, err := c.Policy.SaveCommand(ctx, inv)
				if err != nil {
					return nil, err
				}
				ctx = memory.WithReader(ctx, c.ToolEditor(ctx, who, r, o))
			case capname.MemoryForgetCapability:
				id, err := l1.ForgetTarget(inv.Arguments)
				if err != nil {
					return nil, err
				}
				ctx = memory.WithForgetter(ctx, c.ToolForgetter(ctx, who, id))
			default:
				ctx = memory.WithReader(ctx, c.Reader(ctx, who))
			}
			return candidate.Invoke(ctx, inv)
		},
	}
}
