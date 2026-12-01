package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"path/filepath"
	"testing"

	"yanshi/internal/effect"
	"yanshi/internal/model"
	"yanshi/internal/notify"
	"yanshi/internal/service"
	"yanshi/internal/usage"
	"yanshi/internal/workqueue"
)

func TestReplayShadowZeroWrites(t *testing.T) {
	// 走完整的 CLI 观察与比较。两个样本分别覆盖请求构造和效果投影。
	c := requestCase(t)
	c.ForceCompact = true
	fx := c
	fx.Events = fx.Events[:fx.ThroughSeq]
	fx = withDispatchFacts(appendEffectFacts(t, fx, ""), true, false, true, "verified")
	args := append(observationArgs(t, c, fx), "-agents", writeAgents(t, "v1", "clock_now"))
	base, candidate := filepath.Join(t.TempDir(), "base.json"), filepath.Join(t.TempDir(), "candidate.json")
	exits := &deniedShadowExits{}
	p := newShadowProgram(exits)
	for _, path := range []string{base, candidate} {
		var out, stderr bytes.Buffer
		if code := p.runCLI(t.Context(), append([]string{"replay-observe"}, args...), &out, &stderr); code != 0 {
			t.Fatalf("observe exit = %d: %s", code, stderr.String())
		}
		writeTestFile(t, path, out.Bytes())
	}
	var stderr bytes.Buffer
	if code := p.runCLI(t.Context(), []string{"replay-shadow", "-baseline", base, "-candidate", candidate}, io.Discard, &stderr); code != 0 {
		t.Fatalf("compare exit = %d: %s", code, stderr.String())
	}
	assertShadowCalls(t, exits, shadowExitCount)
}

func TestReplayShadowExitGuards(t *testing.T) {
	c := withDispatchFacts(effectCase(t), true, true, false, "none")
	args := append([]string{"replay-observe"}, observationArgs(t, c)...)
	args = append(args, "-agents", writeAgents(t, "v1"))
	for _, tc := range []struct {
		name string
		kind shadowExit
		call func(context.Context, shadowExits) error
	}{
		{"transaction", shadowTransaction, func(ctx context.Context, e shadowExits) error {
			return e.Transaction(ctx, "fixture", func(context.Context, service.ExecutionStores) error {
				t.Error("shadow transaction ran its write callback")
				return nil
			})
		}},
		{"append_and_enqueue", shadowAppendAndEnqueue, func(ctx context.Context, e shadowExits) error {
			_, err := e.AppendAndEnqueue(ctx, "fixture", 1, workqueue.Class{}, nil)
			return err
		}},
		{"enqueue", shadowEnqueue, func(ctx context.Context, e shadowExits) error {
			return e.Enqueue(ctx, "fixture", workqueue.Class{})
		}},
		{"model", shadowModel, func(ctx context.Context, e shadowExits) error {
			_, err := e.Generate(ctx, &model.Request{}, nil)
			return err
		}},
		{"adapter", shadowAdapter, func(ctx context.Context, e shadowExits) error {
			_, err := e.Dispatch(ctx, effect.Effect{})
			return err
		}},
		{"push", shadowPush, func(ctx context.Context, e shadowExits) error {
			return e.Push(ctx, &notify.Device{}, notify.Message{})
		}},
		{"usage", shadowUsage, func(ctx context.Context, e shadowExits) error {
			return e.Record(ctx, &usage.Entry{})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exits := &deniedShadowExits{}
			p := newShadowProgram(exits)
			p.initialStage = func(plan effect.DispatchPlan) effect.DispatchStage {
				// 模拟观察逻辑误用已注入的出口，故意吸收拒绝错误。
				if err := tc.call(t.Context(), p.exits); !errors.Is(err, errShadowWrite) {
					t.Errorf("exit did not reject the call: %v", err)
				}
				return effect.InitialDispatchStage(plan)
			}
			var out, stderr bytes.Buffer
			if code := p.runCLI(t.Context(), args, &out, &stderr); code != 1 || out.Len() != 0 ||
				!bytes.Contains(stderr.Bytes(), []byte(errShadowWrite.Error())) {
				t.Fatalf("guard exit = %d: %s %s", code, out.String(), stderr.String())
			}
			assertShadowCalls(t, exits, tc.kind)
		})
	}
}

func assertShadowCalls(t *testing.T, exits *deniedShadowExits, triggered shadowExit) {
	t.Helper()
	for i := range exits.calls {
		want := uint64(0)
		if shadowExit(i) == triggered {
			want = 1
		}
		if got := exits.calls[i].Load(); got != want {
			t.Fatalf("exit %d attempts = %d, want %d", i, got, want)
		}
	}
}
