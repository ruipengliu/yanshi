package xinli

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"yanshi/internal/lifecycle"
	"yanshi/internal/mcpcap"
)

func New(store Store) *Server { return &Server{Store: store, ctx: context.Background()} }

// RegisterDay 由业务端在首批 Capture 前登记当地日期，深夜补跑不随服务器当前日期漂移。
func (x *Server) RegisterDay(ctx context.Context, bl, eu, sid, date string) error {
	if _, err := time.Parse(time.DateOnly, date); err != nil || sid == "" {
		return errors.New("xinli: a session and YYYY-MM-DD date are required")
	}
	return x.write(ctx, Owner{bl, eu}, sid, func(d *Data) error {
		d.Init()
		if old := d.SessionDates[sid]; old != "" && old != date {
			return errors.New("xinli: daily session date cannot change")
		}
		d.SessionDates[sid] = date
		return nil
	})
}

func (x *Server) date(u *user, sid string) string {
	if date := u.SessionDates[sid]; date != "" {
		return date
	}
	return x.now().Format(time.DateOnly)
}

type Request struct {
	Owner
	SessionID string
	CallID    string
	Tool      string
	Arguments json.RawMessage
	Citations []mcpcap.Citation
}

type collection struct {
	date     string
	projects []string
}

// Invoke 与 HTTP MCP 走同一个入口。读不创建行；写的结果与去重回执原子提交。
func (x *Server) Invoke(ctx context.Context, req Request) (string, error) {
	if err := req.Owner.Validate(); err != nil {
		return "", err
	}
	if len(req.Arguments) == 0 {
		req.Arguments = json.RawMessage(`{}`)
	}
	if !json.Valid(req.Arguments) || !strings.HasPrefix(strings.TrimSpace(string(req.Arguments)), "{") {
		return "", errors.New("xinli: tool arguments must be a JSON object")
	}
	for _, t := range tools {
		if t.tool.Name != req.Tool {
			continue
		}
		c := &call{x: x, businessLine: req.BusinessLine, endUser: req.EndUser, session: req.SessionID, args: req.Arguments, cites: map[string]mcpcap.Citation{}}
		for _, cite := range req.Citations {
			c.cites[cite.Ref] = cite
		}
		var out string
		apply := func(d *Data) error {
			d.Init()
			c.u = (*user)(d)
			h := sha256.Sum256(append([]byte(req.Tool+"\x00"), req.Arguments...))
			hash := hex.EncodeToString(h[:])
			key := ReceiptKey(req.SessionID, req.CallID)
			if r, ok := d.Receipts[key]; req.CallID != "" && ok {
				if r.Session != req.SessionID || r.Hash != hash {
					return errors.New("xinli: call id was reused for another request")
				}
				out = r.Text
				return nil
			}
			out = t.handler(c)
			if req.CallID != "" {
				d.Receipts[key] = Receipt{Session: req.SessionID, Hash: hash, Text: out}
			}
			return nil
		}
		if a := t.tool.Annotations; a != nil && a.ReadOnlyHint {
			d, err := x.Store.Read(ctx, req.Owner)
			if err != nil {
				return "", err
			}
			d.Init()
			c.u = (*user)(&d)
			return t.handler(c), nil
		}
		if req.SessionID == "" {
			return "", errors.New("xinli: session identity is required for writes")
		}
		if err := x.write(ctx, req.Owner, req.SessionID, apply); err != nil {
			return "", err
		}
		if c.after != nil && len(c.after.projects) > 0 && x.Business != nil {
			go x.collect(req.BusinessLine, req.EndUser, req.SessionID, c.after.date, c.after.projects)
		}
		return out, nil
	}
	return "", errors.New("xinli: unknown tool")
}

func (x *Server) write(ctx context.Context, o Owner, sid string, decide func(*Data) error) error {
	if x.Deletions != nil && sid != "" {
		deleted, err := lifecycle.Deleted(ctx, x.Deletions, sid)
		if err != nil {
			return err
		}
		if deleted {
			return errors.New("xinli: source session has been deleted")
		}
	}
	writeErr := x.Store.Update(ctx, o, decide)
	if x.Deletions != nil && sid != "" {
		// 提交响应可能丢失；即使 Update 报错或请求取消，也要完成复查并保留正常提交的回执。
		gone, err := lifecycle.Recheck(context.WithoutCancel(ctx), x.Deletions, sid, func(ctx context.Context) error { return x.Store.DeleteSession(ctx, sid) })
		if err != nil {
			if !gone {
				// 无法确认时先撤回运行时绑定，业务结果按 EndUser 的保留规则留下。
				err = errors.Join(err, x.Store.DeleteSession(context.WithoutCancel(ctx), sid))
			}
			return errors.Join(writeErr, err)
		}
		if gone {
			return errors.Join(writeErr, errors.New("xinli: source session has been deleted"))
		}
	}
	return writeErr
}

func (x *Server) State(ctx context.Context, bl, eu string) (State, error) {
	d, err := x.Store.Read(ctx, Owner{bl, eu})
	if err != nil {
		return State{}, err
	}
	u := user(d)
	st := d.State
	st.Days = u.sortedDays()
	slices.Reverse(st.Days)
	if st.Projects == nil {
		st.Projects = []Project{}
	}
	if st.Exchanges == nil {
		st.Exchanges = []Exchange{}
	}
	if st.Commitments == nil {
		st.Commitments = []Commitment{}
	}
	if st.Weeks == nil {
		st.Weeks = []Week{}
	}
	if st.Merges == nil {
		st.Merges = []Merge{}
	}
	return st, nil
}

func (x *Server) Bind(ctx context.Context, bl, eu, project, sid string) error {
	return x.write(ctx, Owner{bl, eu}, sid, func(d *Data) error {
		u := (*user)(d)
		p := u.project(project)
		if p == nil {
			return errors.New("xinli: project does not exist")
		}
		p.Session = sid
		return nil
	})
}

func (x *Server) Resolve(ctx context.Context, bl, eu, sid, exchange, project string) error {
	return x.write(ctx, Owner{bl, eu}, sid, func(d *Data) error {
		u := (*user)(d)
		e := u.exchange(sid, exchange)
		if e == nil || !e.Pending() {
			return errors.New("xinli: exchange is not pending")
		}
		if project == "" {
			name := e.Proposed
			if name == "" {
				name = e.Title
			}
			project = u.newProject(name)
		} else if u.project(project) == nil {
			return errors.New("xinli: project does not exist")
		}
		e.Project = project
		for i := range u.Commitments {
			m := &u.Commitments[i]
			if m.Session == sid && m.Exchange == exchange {
				m.Project = project
			}
		}
		return nil
	})
}

// Seed 只供测试替身和评测预置；HTTP MCP 不暴露这个操作。
func (x *Server) Seed(ctx context.Context, bl, eu string, in SeedData) error {
	return x.Store.Update(ctx, Owner{bl, eu}, func(d *Data) error {
		d.Init()
		u := (*user)(d)
		u.Projects = append(u.Projects, in.Projects...)
		for date, text := range in.Days {
			u.Seeded[date] = text
		}
		for _, m := range in.Commitments {
			if m.ID == "" {
				u.NextC++
				m.ID = fmt.Sprintf("C-%04d", u.NextC)
			}
			if m.Status == "" {
				m.Status = "open"
			}
			u.Commitments = append(u.Commitments, m)
		}
		for i, day := range in.Filed {
			day.Session = fmt.Sprintf("seed_day_%d", i)
			u.Days = append(u.Days, day)
		}
		for i, e := range in.Exchanges {
			if e.ID == "" {
				e.ID = fmt.Sprintf("x%d.0", i+1)
			}
			e.Session = "seed_" + e.Date
			if e.Match == "" && e.Project != "" {
				e.Match = "existing"
			}
			u.Exchanges = append(u.Exchanges, e)
		}
		return nil
	})
}

// collect 只用于现有开发部署扮演业务端；网络调用始终在存储事务之外。
func (x *Server) collect(bl, eu, daySID, date string, projects []string) {
	x.businessMu.Lock()
	defer x.businessMu.Unlock()
	for _, id := range projects {
		d, err := x.Store.Read(x.ctx, Owner{bl, eu})
		if err != nil {
			continue
		}
		u := user(d)
		p := u.project(id)
		if p == nil {
			continue
		}
		sid := p.Session
		if sid == "" {
			sid, err = x.Business.CreateSession(x.ctx, bl, eu, ProjectAgent)
			if err != nil {
				continue
			}
			if err = x.Bind(x.ctx, bl, eu, id, sid); err != nil {
				continue
			}
		}
		if err = x.Business.Submit(x.ctx, sid, "xinli_"+daySID+"_"+id, "整理 "+date); err != nil {
			x.logger().Warn("xinli: project submission failed", "session_id", sid)
		}
	}
}
