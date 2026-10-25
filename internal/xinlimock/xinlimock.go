// Package xinlimock 为开发部署与评测提供内存替身，MCP 契约与业务规则共用 xinli 实现。
package xinlimock

import (
	"context"
	"yanshi/internal/xinli"
)

type Project = xinli.Project
type Exchange = xinli.Exchange
type Commitment = xinli.Commitment
type Day = xinli.Day
type Awareness = xinli.Awareness
type State = xinli.State
type SeedData = xinli.SeedData
type Week = xinli.Week
type Habit = xinli.Habit
type Merge = xinli.Merge
type Business = xinli.Business

const ProjectAgent = xinli.ProjectAgent
const WeekAgent = xinli.WeekAgent
const ArchiveAfter = xinli.ArchiveAfter
const NewProject = xinli.NewProject

type Server struct{ *xinli.Server }

func Start(ctx context.Context, businessLines ...string) (*Server, error) {
	x, err := xinli.Start(ctx, xinli.NewMemStore(), businessLines...)
	if err != nil {
		return nil, err
	}
	return &Server{x}, nil
}

// 内存替身不会遇到持久层错误；保留原来的简洁预置与读取接口。
func must(err error) {
	if err != nil {
		panic(err)
	}
}
func (x *Server) Seed(bl, eu string, d SeedData) {
	must(x.Server.Seed(context.Background(), bl, eu, d))
}
func (x *Server) Bind(bl, eu, project, sid string) {
	must(x.Server.Bind(context.Background(), bl, eu, project, sid))
}
func (x *Server) State(bl, eu string) State {
	st, err := x.Server.State(context.Background(), bl, eu)
	must(err)
	return st
}
func (x *Server) Resolve(bl, eu, sid, exchange, project string) error {
	return x.Server.Resolve(context.Background(), bl, eu, sid, exchange, project)
}
func (x *Server) ResolveMerge(bl, eu, id string, accept bool) error {
	return x.Server.ResolveMerge(context.Background(), bl, eu, id, accept)
}
func (x *Server) Archive(bl, eu string) []string {
	ids, err := x.Server.Archive(context.Background(), bl, eu)
	must(err)
	return ids
}
