package xinli

import (
	"context"
	"errors"
	"slices"
	"time"
)

func (x *Server) Archive(ctx context.Context, bl, eu string) ([]string, error) {
	var out []string
	err := x.Store.Update(ctx, Owner{bl, eu}, func(d *Data) error {
		u := (*user)(d)
		cutoff := x.now().Add(-ArchiveAfter).Format(time.DateOnly)
		for i := range u.Projects {
			p := &u.Projects[i]
			last := u.lastActive(p.ID)
			if !p.Active() || last == "" || last >= cutoff {
				continue
			}
			if slices.ContainsFunc(u.Commitments, func(m Commitment) bool { return m.Project == p.ID && m.Status == "open" }) {
				continue
			}
			p.Archived = true
			out = append(out, p.ID)
		}
		return nil
	})
	return out, err
}

// ResolveMerge 处理用户的选择；调用方还负责关闭被并入项目的 Session。
func (x *Server) ResolveMerge(ctx context.Context, bl, eu, id string, accept bool) error {
	return x.Store.Update(ctx, Owner{bl, eu}, func(d *Data) error {
		u := (*user)(d)
		i := slices.IndexFunc(u.Merges, func(m Merge) bool { return m.ID == id })
		if i < 0 || u.Merges[i].Status != "pending" {
			return errors.New("xinli: merge is not pending")
		}
		m := &u.Merges[i]
		if !accept {
			m.Status = "rejected"
			return nil
		}
		into, from := u.project(m.Into), u.project(m.From)
		if into == nil || from == nil || !into.Active() || !from.Active() {
			return errors.New("xinli: merge project is unavailable")
		}
		for j := range u.Exchanges {
			if u.Exchanges[j].Project == from.ID {
				u.Exchanges[j].Project = into.ID
			}
		}
		for j := range u.Commitments {
			if u.Commitments[j].Project == from.ID {
				u.Commitments[j].Project = into.ID
			}
		}
		from.MergedInto, m.Status = into.ID, "accepted"
		return nil
	})
}

// Week 保留开发部署的业务端编排入口；调度与推送仍由真实业务端负责。
func (x *Server) Week(ctx context.Context, bl, eu string) (string, error) {
	if x.Business == nil {
		return "", errors.New("xinli: business submission is not configured")
	}
	x.businessMu.Lock()
	defer x.businessMu.Unlock()
	if _, err := x.Archive(ctx, bl, eu); err != nil {
		return "", err
	}
	week := x.now().AddDate(0, 0, -weekDays+1).Format(time.DateOnly)
	d, err := x.Store.Read(ctx, Owner{bl, eu})
	if err != nil {
		return "", err
	}
	sid := d.WeekSessions[week]
	if sid == "" {
		sid, err = x.Business.CreateSession(ctx, bl, eu, WeekAgent)
		if err != nil {
			return "", err
		}
		if err = x.write(ctx, Owner{bl, eu}, sid, func(d *Data) error { d.Init(); d.WeekSessions[week] = sid; return nil }); err != nil {
			return "", err
		}
	}
	if err = x.Business.Submit(ctx, sid, "xinli_week_"+week, "回顾本周"); err != nil {
		return "", err
	}
	d, err = x.Store.Read(ctx, Owner{bl, eu})
	if err != nil {
		return "", err
	}
	u := user(d)
	for _, p := range u.Projects {
		if p.Active() && p.Session != "" && u.lastActive(p.ID) >= week {
			if err = x.Business.Submit(ctx, p.Session, "xinli_rewrite_"+week+"_"+p.ID, "重写现状"); err != nil {
				x.logger().Warn("xinli: project rewrite submission failed", "session_id", p.Session)
			}
		}
	}
	return sid, nil
}
