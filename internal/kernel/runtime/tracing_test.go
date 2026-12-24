package runtime_test

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// 进程内处理协商与决策，移交测试不依赖监听端口。
type tracingDecider struct{ http.Handler }

func (d tracingDecider) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body != nil {
		defer req.Body.Close()
	}
	rec := httptest.NewRecorder()
	d.ServeHTTP(rec, req)
	resp := rec.Result()
	resp.Request = req
	return resp, nil
}

func TestExecutionTracing(t *testing.T) {
	for _, tc := range []string{"complete", "handoff", "interrupt", "close"} {
		t.Run(tc, func(t *testing.T) {
			ctx := t.Context()
			tracer, recorder := tracing.NewRecorder()
			clk := clock.NewFake(time.Date(2026, 11, 27, 0, 0, 0, 0, time.UTC))
			start := clk.Now()

			negotiate := decider.StandardProfile(decider.TierL0Mediated).HTTPHandler()
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/negotiate" {
					negotiate.ServeHTTP(w, r)
					return
				}
				body, _ := io.ReadAll(r.Body)
				var req v2.DecideRequest
				if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(body, &req); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				raw, err := protojson.Marshal(&v2.Proposal{
					ProposalId: "p1", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
					ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
					Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
					Control: &v2.WaitOrDone{Kind: v2.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
				})
				if err != nil {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write(raw)
			})

			reg, err := target.NewRegistry(&target.Target{
				BusinessLine: "bl", ID: "test", Version: "1", Default: true,
				Decider: target.DeciderEndpoint{URL: "http://decider.test"},
			})
			if err != nil {
				t.Fatal(err)
			}
			core := wiring.New(wiring.Memory(clk), wiring.Options{
				Clock: clk, Targets: reg, HTTPClient: &http.Client{Transport: tracingDecider{handler}},
				IDs: ids.Sequential, Blobs: artifact.NewMemBlobs(),
				Security:      wiring.SecurityOptions{NodeAuth: node.InsecureDevAuth{}},
				Observability: wiring.ObservabilityOptions{Tracer: tracer},
			})
			sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "test"})
			if err != nil {
				t.Fatal(err)
			}
			input := model.TextBlocks("private text")
			res, err := core.Service.SubmitWithID(ctx, sid, "input1", input)
			if err != nil {
				t.Fatal(err)
			}
			if duplicate, err := core.Service.SubmitWithID(ctx, sid, "input1", input); err != nil || !duplicate.Duplicate {
				t.Fatalf("duplicate Submit = %v, %v", duplicate, err)
			}

			step := func(w *runtime.Worker) {
				t.Helper()
				if did, err := w.Step(ctx); err != nil || !did {
					t.Fatalf("Step = %v, %v", did, err)
				}
			}
			worker := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
			clk.Advance(10 * time.Millisecond)
			step(worker)
			switch tc {
			case "handoff":
				if err := worker.Stop(ctx); err != nil {
					t.Fatal(err)
				}
				st, err := core.Store.Load(ctx, sid)
				if err != nil {
					t.Fatal(err)
				}
				if exec := st.Active(); exec == nil || exec.SuspendReason != "handoff" {
					t.Fatalf("missing handoff before reclaim: %+v", exec)
				}
				worker = runtime.New(core.WorkerConfig("w2", workqueue.Pool{}, nil))
				step(worker)
			case "interrupt":
				if err := core.Service.InterruptExecution(ctx, sid, res.ExecID, "user"); err != nil {
					t.Fatal(err)
				}
			case "close":
				if err := core.Service.Close(ctx, sid, "user", "private reason"); err != nil {
					t.Fatal(err)
				}
			}
			step(worker)

			fields := tracedFields(t, recorder.Records(), sid, res.ExecID)
			var got []string
			for _, f := range fields {
				got = append(got, f[tracing.FieldName].String()+"/"+f[tracing.FieldOutcome].String())
			}
			want := []string{"run.submit/ok", "queue.claim/ok"}
			switch tc {
			case "handoff":
				want = append(want, "run.attempt/handoff", "queue.claim/ok", "proposal.commit/ok", "run.attempt/done")
			case "interrupt", "close":
				want = append(want, "run.end/interrupted", "run.attempt/lost")
			default:
				want = append(want, "proposal.commit/ok", "run.attempt/done")
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("spans = %v, want %v", got, want)
			}
			if fields[1][tracing.FieldQueueWait].Float64() != 10 || fields[1][tracing.FieldWorker].String() != "w1" {
				t.Fatalf("first claim = %v", fields[1])
			}
			if tc == "interrupt" || tc == "close" {
				checkRunEnd(t, fields[len(fields)-2], start)
			}
		})
	}
}

func checkRunEnd(t *testing.T, f map[string]slog.Value, start time.Time) {
	t.Helper()
	if f[tracing.FieldStart].String() != start.Format(time.RFC3339Nano) || f[tracing.FieldDuration].Float64() != 10 {
		t.Fatalf("execution duration = %v", f)
	}
}

func tracedFields(t *testing.T, records []slog.Record, sid, execID string) []map[string]slog.Value {
	t.Helper()
	allowed := map[string]bool{
		tracing.FieldTraceID: true, tracing.FieldSpanID: true, tracing.FieldParentSpanID: true, tracing.FieldName: true,
		tracing.FieldStart: true, tracing.FieldDuration: true, tracing.FieldOutcome: true, tracing.FieldSession: true,
		tracing.FieldRun: true, tracing.FieldAttempt: true, tracing.FieldWorker: true, tracing.FieldQueueWait: true,
		tracing.FieldFirstToken: true, tracing.FieldRetries: true, tracing.FieldKind: true, tracing.FieldCall: true,
		tracing.FieldLinkTraceID: true, tracing.FieldTurn: true, tracing.FieldFirstDelta: true, tracing.FieldDeltas: true,
		tracing.FieldExecEpoch: true, tracing.FieldBizVersion: true,
	}
	var fields []map[string]slog.Value
	for _, rec := range records {
		if rec.Message != "span" {
			t.Fatalf("unexpected log message %q", rec.Message)
		}
		f := make(map[string]slog.Value)
		rec.Attrs(func(a slog.Attr) bool {
			if _, dup := f[a.Key]; dup || !allowed[a.Key] {
				t.Fatalf("unexpected span field %q", a.Key)
			}
			f[a.Key] = a.Value
			return true
		})
		if f[tracing.FieldSession].String() != sid {
			t.Fatalf("unexpected Session in %v", f)
		}
		if f[tracing.FieldName].String() == "queue.claim" {
			if _, hasRun := f[tracing.FieldRun]; hasRun {
				t.Fatalf("claim has a Run ID: %v", f)
			}
			if _, hasTrace := f[tracing.FieldTraceID]; hasTrace {
				t.Fatalf("claim has a trace ID: %v", f)
			}
		} else if f[tracing.FieldRun].String() != execID || f[tracing.FieldTraceID].String() != tracing.TraceID(execID) {
			t.Fatalf("unexpected Run or trace ID in %v", f)
		}
		fields = append(fields, f)
	}
	return fields
}
