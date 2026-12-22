package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync/atomic"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/effect"
	"yanshi/internal/eventlog"
	"yanshi/internal/model"
	"yanshi/internal/notify"
	"yanshi/internal/outbox"
	"yanshi/internal/service"
	"yanshi/internal/usage"
	"yanshi/internal/workqueue"
)

// shadowExits 复用在线出口的签名。影子装配只提供拒绝实现，禁止接入写客户端。
type shadowExits interface {
	Transaction(context.Context, string, func(context.Context, service.ExecutionStores) error) error
	eventlog.WakingLog
	Enqueue(context.Context, string, workqueue.Class) error
	model.Provider
	effect.AdapterClient
	notify.Pusher
	Record(context.Context, *usage.Entry) error
	attempted() bool
}

type shadowProgram struct {
	exits        shadowExits
	initialStage func(effect.DispatchPlan) effect.DispatchStage
}

func newShadowProgram(exits shadowExits) shadowProgram {
	return shadowProgram{exits: exits, initialStage: effect.InitialDispatchStage}
}

// runCLI 是两个影子命令共用的 CLI 入口。即使调用方吸收拒绝错误，也要使本次运行失败。
func (p shadowProgram) runCLI(ctx context.Context, args []string, out, stderr io.Writer) int {
	var err error
	switch args[0] {
	case "replay-observe":
		err = p.observe(ctx, args[1:], out)
	case "replay-shadow":
		err = replayShadowCmd(args[1:], out)
	}
	if p.exits.attempted() && !errors.Is(err, errShadowWrite) {
		err = errors.Join(err, errShadowWrite)
	}
	if err != nil {
		fmt.Fprintln(stderr, "yanshi-eval:", err)
		return 1
	}
	return 0
}

type shadowExit int

const (
	shadowTransaction shadowExit = iota
	shadowAppendAndEnqueue
	shadowEnqueue
	shadowModel
	shadowAdapter
	shadowPush
	shadowUsage
	shadowExitCount
)

var errShadowWrite = errors.New("replay: online side effect denied")

type deniedShadowExits struct {
	calls [shadowExitCount]atomic.Uint64
}

func (d *deniedShadowExits) deny(exit shadowExit) error {
	d.calls[exit].Add(1)
	return errShadowWrite
}

func (d *deniedShadowExits) attempted() bool {
	for i := range d.calls {
		if d.calls[i].Load() != 0 {
			return true
		}
	}
	return false
}

func (d *deniedShadowExits) Transaction(context.Context, string, func(context.Context, service.ExecutionStores) error) error {
	return d.deny(shadowTransaction)
}

func (d *deniedShadowExits) AppendAndEnqueue(context.Context, string, uint64, workqueue.Class, []outbox.Envelope, ...*v1.Event) (uint64, error) {
	return 0, d.deny(shadowAppendAndEnqueue)
}

func (d *deniedShadowExits) Enqueue(context.Context, string, workqueue.Class) error {
	return d.deny(shadowEnqueue)
}

func (d *deniedShadowExits) Generate(context.Context, *model.Request, func(model.Delta)) (*model.Response, error) {
	return nil, d.deny(shadowModel)
}

func (d *deniedShadowExits) Dispatch(context.Context, effect.Effect) (*effect.Evidence, error) {
	return nil, d.deny(shadowAdapter)
}

func (d *deniedShadowExits) Reconcile(context.Context, effect.Effect) (*effect.Evidence, error) {
	return nil, d.deny(shadowAdapter)
}

func (d *deniedShadowExits) Cancel(context.Context, effect.Effect) (*effect.Evidence, error) {
	return nil, d.deny(shadowAdapter)
}

func (d *deniedShadowExits) Push(context.Context, *notify.Device, notify.Message) error {
	return d.deny(shadowPush)
}

func (d *deniedShadowExits) Record(context.Context, *usage.Entry) error {
	return d.deny(shadowUsage)
}
