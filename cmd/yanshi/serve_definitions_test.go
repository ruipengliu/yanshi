package main

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

func TestServeWorkerUsesPinnedTargetAfterReload(t *testing.T) {
	for _, retired := range []bool{false, true} {
		t.Run(fmt.Sprintf("retired=%t", retired), func(t *testing.T) {
			ctx := t.Context()
			const srvV1 = "https://v1.invalid"
			const srvV2 = "https://v2.invalid"
			dir := t.TempDir()
			path := filepath.Join(dir, "assistant.yaml")
			v1 := "business_line: bl\nid: assistant\nversion: v1\ndecider: {url: " + srvV1 + "}\n"
			if err := os.WriteFile(path, []byte(v1), 0o600); err != nil {
				t.Fatal(err)
			}
			initial, err := loadServeTargets(dir, true)
			if err != nil {
				t.Fatal(err)
			}
			stores := wiring.Memory(clock.Real{})
			before := wiring.New(stores, wiring.Options{Targets: initial})
			create := service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "assistant"}
			sid, err := before.Service.Create(ctx, create)
			if err != nil {
				t.Fatal(err)
			}
			sub, err := before.Service.Submit(ctx, sid, []*v2.ContentBlock{{
				Kind: &v2.ContentBlock_Text{Text: &v2.Text{Text: "hello"}},
			}})
			if err != nil {
				t.Fatal(err)
			}

			// 复用日志和队列，模拟发布 v2 后服务重启。
			if err := os.WriteFile(path, []byte(v1+fmt.Sprintf("retired: %t\n", retired)), 0o600); err != nil {
				t.Fatal(err)
			}
			v2Config := "business_line: bl\nid: assistant\nversion: v2\ndefault: true\ndecider: {url: " + srvV2 + "}\n"
			if err := os.WriteFile(filepath.Join(dir, "new.yaml"), []byte(v2Config), 0o600); err != nil {
				t.Fatal(err)
			}
			reg, err := loadServeTargets(dir, true)
			if err != nil {
				t.Fatal(err)
			}
			if def, err := reg.DefaultVersion("bl", "assistant"); err != nil || def != "v2" {
				t.Fatalf("default = %q, %v", def, err)
			}

			// 通过进程内 HTTP 传输统计两个端点的请求，包括协商。
			var v1Decisions, v2Requests int
			mux := http.NewServeMux()
			mux.Handle("/negotiate", decider.StandardProfile(decider.TierL0Mediated).HTTPHandler())
			mux.HandleFunc("/decide", func(w http.ResponseWriter, r *http.Request) {
				v1Decisions++
				servePinnedDecision(t, w, r)
			})
			client := &http.Client{Transport: adapterTransport(func(r *http.Request) (*http.Response, error) {
				defer r.Body.Close()
				w := httptest.NewRecorder()
				switch r.URL.Scheme + "://" + r.URL.Host {
				case srvV1:
					mux.ServeHTTP(w, r)
				case srvV2:
					v2Requests++
					w.WriteHeader(http.StatusForbidden)
				default:
					t.Fatalf("unexpected URL %s", r.URL)
				}
				return w.Result(), nil
			})}
			after := wiring.New(stores, wiring.Options{Targets: reg, HTTPClient: client})
			if retired {
				if _, err := after.Service.Targets.SelectTarget("bl", "assistant", "v1"); !errors.Is(err, target.ErrNotFound) {
					t.Fatalf("SelectTarget retired v1: %v", err)
				}
				create.TargetVersion = "v1"
				if _, err := after.Service.Create(ctx, create); !errors.Is(err, service.ErrInvalid) {
					t.Fatalf("Create retired v1: %v", err)
				}
			}
			worker := runtime.New(after.WorkerConfig("worker", workqueue.Pool{}, nil))
			// 第一步取得执行权，第二步调用 Decider。
			for step := range 2 {
				if worked, err := worker.Step(ctx); err != nil || !worked {
					t.Fatalf("step %d: worked=%t err=%v v1 decisions=%d v2 requests=%d", step+1, worked, err, v1Decisions, v2Requests)
				}
			}
			if v1Decisions != 1 || v2Requests != 0 {
				t.Fatalf("v1 decisions=%d v2 requests=%d", v1Decisions, v2Requests)
			}
			st, err := after.Service.Load(ctx, sid)
			if err != nil {
				t.Fatal(err)
			}
			if exec := st.Executions[sub.ExecID]; st.Target.GetVersion() != "v1" || exec == nil || exec.Status != session.ExecutionDone {
				t.Fatalf("target=%v execution=%+v", st.Target, exec)
			}
		})
	}
}

func servePinnedDecision(t *testing.T, w http.ResponseWriter, r *http.Request) {
	t.Helper()
	body, err := io.ReadAll(r.Body)
	if err != nil {
		t.Fatal(err)
	}
	var req v2.DecideRequest
	if err := protojson.Unmarshal(body, &req); err != nil {
		t.Fatal(err)
	}
	resp, err := protojson.Marshal(&v2.Proposal{
		ProposalId: "p1", ExecId: req.ExecId, ExecEpoch: req.ExecEpoch,
		ExpectedStateRev: req.StateRev, ConsumedSeq: req.FactsThrough,
		Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Control: &v2.WaitOrDone{Kind: v2.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
	})
	if err != nil {
		t.Fatal(err)
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(resp)
}
