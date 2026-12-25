package k8s

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact/fsblob"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox/sandboxtest"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/memqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
)

// fakeExec 模拟 apiserver 的 exec（v5.channel.k8s.io）：把 stdin 原样写到 stdout，stderr 写 "e"，退出码 3。
func fakeExec(t *testing.T) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/pods/p1/exec") || r.Header.Get("Authorization") != "Bearer tok" {
			http.Error(w, "bad request", 400)
			return
		}
		if got := r.URL.Query()["command"]; strings.Join(got, " ") != "cat -" {
			http.Error(w, "bad command", 400)
			return
		}
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{execProtocol}})
		if err != nil {
			return
		}
		defer conn.CloseNow()
		ctx := r.Context()
		var in bytes.Buffer
		for {
			_, data, err := conn.Read(ctx)
			if err != nil {
				return
			}
			if data[0] == chClose && data[1] == chStdin {
				break
			}
			in.Write(data[1:])
		}
		_ = conn.Write(ctx, websocket.MessageBinary, append([]byte{chStdout}, in.Bytes()...))
		_ = conn.Write(ctx, websocket.MessageBinary, []byte{chStderr, 'e'})
		st, _ := json.Marshal(map[string]any{"status": "Failure", "reason": "NonZeroExitCode",
			"details": map[string]any{"causes": []any{map[string]any{"reason": "ExitCode", "message": "3"}}}})
		_ = conn.Write(ctx, websocket.MessageBinary, append([]byte{chError}, st...))
		conn.Close(websocket.StatusNormalClosure, "")
	}))
}

func TestExecProtocol(t *testing.T) {
	srv := fakeExec(t)
	defer srv.Close()
	tok := t.TempDir() + "/token"
	if err := os.WriteFile(tok, []byte("tok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := NewClient(Config{API: srv.URL, TokenFile: tok, Namespace: "ns"})
	if err != nil {
		t.Fatal(err)
	}
	in := bytes.Repeat([]byte("abc"), 100_000) // 跨越多个 stdin 分片
	var out, errb bytes.Buffer
	code, err := c.exec(context.Background(), "p1", "sandbox", []string{"cat", "-"}, bytes.NewReader(in), &out, &errb)
	if err != nil || code != 3 || !bytes.Equal(out.Bytes(), in) || errb.String() != "e" {
		t.Fatalf("code %d err %v out %d bytes stderr %q", code, err, out.Len(), errb.String())
	}
}

func TestExitCode(t *testing.T) {
	ok := &status{Status: "Success"}
	if n, err := exitCode(ok); n != 0 || err != nil {
		t.Fatal(n, err)
	}
	if _, err := exitCode(nil); err == nil {
		t.Fatal("missing status must be an error")
	}
	other := &status{Status: "Failure", Reason: "InternalError", Message: "container not found"}
	if _, err := exitCode(other); err == nil || !strings.Contains(err.Error(), "container not found") {
		t.Fatalf("err = %v", err)
	}
}

// 沙箱 Pod 的安全配置：不挂载令牌、不注入服务地址、非 root、只读根文件系统、丢弃全部 capability、按配置选运行时。
func TestPodSpec(t *testing.T) {
	p := &Provider{Image: "img", RuntimeClass: "gvisor"}
	p.defaults()
	b, _ := json.Marshal(p.podSpec("sbx_ses_ABC"))
	s := string(b)
	for _, want := range []string{
		`"automountServiceAccountToken":false`, `"enableServiceLinks":false`, `"runtimeClassName":"gvisor"`,
		`"runAsNonRoot":true`, `"readOnlyRootFilesystem":true`, `"allowPrivilegeEscalation":false`, `"drop":["ALL"]`,
		`"seccompProfile":{"type":"RuntimeDefault"}`, `"yanshi.io/sandbox-id":"sbx_ses_ABC"`, `"restartPolicy":"Never"`,
		`"terminationGracePeriodSeconds":0`,
	} {
		if !strings.Contains(s, want) {
			t.Errorf("pod spec missing %s:\n%s", want, s)
		}
	}
	if n := podName("sbx_ses_ABC"); len(n) > 63 || strings.ToLower(n) != n || n == podName("sbx_ses_abc") {
		t.Fatalf("pod name %q", n)
	}
}

func TestLimitReader(t *testing.T) {
	lr := &limitReader{r: strings.NewReader(strings.Repeat("x", 100)), left: 10}
	_, err := io.ReadAll(lr)
	if !errors.Is(err, sandbox.ErrWorkspaceTooLarge) || !lr.exceeded {
		t.Fatalf("err %v exceeded %v", err, lr.exceeded)
	}
	lr = &limitReader{r: strings.NewReader("short"), left: 10}
	if b, err := io.ReadAll(lr); err != nil || string(b) != "short" {
		t.Fatal(b, err)
	}
}

// 集成测试需要一个装有隔离运行时的集群：
//
//	YANSHI_TEST_K8S=1 YANSHI_TEST_K8S_API=https://127.0.0.1:6443 YANSHI_TEST_K8S_TOKEN_FILE=… YANSHI_TEST_K8S_CA_FILE=…
//	YANSHI_TEST_K8S_NAMESPACE=yanshi-sandbox YANSHI_TEST_K8S_RUNTIME_CLASS=gvisor go test ./internal/sandbox/k8s
func testProvider(t *testing.T, limit int64) *Provider {
	if os.Getenv("YANSHI_TEST_K8S") == "" {
		t.Skip("YANSHI_TEST_K8S not set")
	}
	env := func(k, def string) string {
		if v := os.Getenv(k); v != "" {
			return v
		}
		return def
	}
	c, err := NewClient(Config{API: os.Getenv("YANSHI_TEST_K8S_API"), TokenFile: os.Getenv("YANSHI_TEST_K8S_TOKEN_FILE"),
		CAFile: os.Getenv("YANSHI_TEST_K8S_CA_FILE"), Namespace: env("YANSHI_TEST_K8S_NAMESPACE", "yanshi-sandbox")})
	if err != nil {
		t.Fatal(err)
	}
	return &Provider{Client: c, Image: env("YANSHI_TEST_K8S_IMAGE", "python:3.12-slim"), RuntimeClass: os.Getenv("YANSHI_TEST_K8S_RUNTIME_CLASS"),
		MemoryMB: 256, CPUs: 0.5, WorkspaceLimit: limit, Blobs: fsblob.Store{Dir: t.TempDir()}}
}

func newID(t *testing.T) string {
	return "test-" + strings.ReplaceAll(t.Name(), "/", "-") + "-" + time.Now().Format("150405.000000")
}

func TestProvider(t *testing.T) {
	sandboxtest.RunProvider(t, testProvider(t, 0), newID)
}

func TestNetworkPolicyPresent(t *testing.T) {
	p := testProvider(t, 0)
	if err := p.Client.CheckNetworkPolicy(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// 工作区超过上限：Stop 不释放、不覆盖上一次保存，后续执行提示模型；清理后 Stop 正常。
func TestWorkspaceTooLarge(t *testing.T) {
	ctx := context.Background()
	p := testProvider(t, 256<<10)
	id := newID(t)
	t.Cleanup(func() { _ = p.Destroy(context.Background(), id) })
	run := func(script string) *sandbox.ExecResult {
		t.Helper()
		res, err := p.Exec(ctx, id, sandbox.ExecRequest{Argv: []string{"sh", "-c", script}})
		if err != nil || res.ExitCode != 0 {
			t.Fatalf("%s: %+v %v", script, res, err)
		}
		return res
	}
	if err := p.Ensure(ctx, id); err != nil {
		t.Fatal(err)
	}
	run("echo keep > keep.txt")
	if err := p.Stop(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := p.Ensure(ctx, id); err != nil {
		t.Fatal(err)
	}
	run("head -c 1048576 /dev/urandom > big.bin && echo changed > keep.txt")
	if err := p.Stop(ctx, id); !errors.Is(err, sandbox.ErrWorkspaceTooLarge) {
		t.Fatalf("stop = %v", err)
	}
	if err := p.Ensure(ctx, id); err != nil { // Pod 仍在运行，改动没有丢
		t.Fatal(err)
	}
	if res := run("cat keep.txt"); string(res.Stdout) != "changed\n" || !strings.Contains(string(res.Stderr), "工作区超过") {
		t.Fatalf("after oversize: %+v", res)
	}
	run("rm big.bin")
	if err := p.Stop(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := p.Ensure(ctx, id); err != nil {
		t.Fatal(err)
	}
	if res := run("cat keep.txt"); string(res.Stdout) != "changed\n" || strings.Contains(string(res.Stderr), "工作区超过") {
		t.Fatalf("after cleanup: %+v", res)
	}
}

// Pod 在 Stop 之外消失（驱逐、节点故障）：Ensure 重建并恢复上一次保存的工作区。
func TestPodLostRestoresLastSave(t *testing.T) {
	ctx := context.Background()
	p := testProvider(t, 0)
	id := newID(t)
	t.Cleanup(func() { _ = p.Destroy(context.Background(), id) })
	if err := p.Ensure(ctx, id); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Exec(ctx, id, sandbox.ExecRequest{Argv: []string{"sh", "-c", "echo saved > a.txt"}}); err != nil {
		t.Fatal(err)
	}
	if err := p.Stop(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := p.Ensure(ctx, id); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Exec(ctx, id, sandbox.ExecRequest{Argv: []string{"sh", "-c", "echo unsaved > b.txt"}}); err != nil {
		t.Fatal(err)
	}
	if err := p.delete(ctx, podName(id)); err != nil {
		t.Fatal(err)
	}
	if err := p.Ensure(ctx, id); err != nil {
		t.Fatal(err)
	}
	res, err := p.Exec(ctx, id, sandbox.ExecRequest{Argv: []string{"sh", "-c", "cat a.txt; ls"}})
	if err != nil || string(res.Stdout) != "saved\na.txt\n" {
		t.Fatalf("after pod loss: %q %v", res.Stdout, err)
	}
}

// gatedAPI 同时模拟资源版本条件写与 v5 流，便于检查 WebSocket 帧与 apiserver 写入的顺序。
type gatedAPI struct {
	t                 *testing.T
	mu                sync.Mutex
	po                pod
	version           int
	label             bool
	rejectStore       bool
	failControl       bool
	cutHandshake      bool
	waitForCancel     bool
	recreateOnControl bool
	launches          int
	controls          int
	kills             int
	deletes           []string
	beforeDelete      func(*gatedAPI)
	deleteStatus      int
	patchConflict     bool
	launch            chan struct{}
	clean             chan struct{}
	listed            chan struct{}
	execHandler       http.HandlerFunc
}

func newGatedAPI(t *testing.T) (*gatedAPI, *Provider) {
	t.Helper()
	return newExecAPI(t, nil)
}

func newExecAPI(t *testing.T, execHandler http.HandlerFunc) (*gatedAPI, *Provider) {
	t.Helper()
	f := &gatedAPI{t: t, version: 1, execHandler: execHandler,
		launch: make(chan struct{}, 1), clean: make(chan struct{}, 1), listed: make(chan struct{}, 1)}
	if err := json.Unmarshal([]byte(`{
		"metadata":{"uid":"pod-1","resourceVersion":"1","annotations":{"yanshi.io/restored":"true"}},
		"status":{"phase":"Running","containerStatuses":[{"name":"sandbox","containerID":"containerd://c1","state":{"running":{}}}]}
	}`), &f.po); err != nil {
		t.Fatal(err)
	}
	f.po.Metadata.Name = podName("sandbox-id")
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(srv.Close)
	c, err := NewClient(Config{API: srv.URL, Namespace: "ns"})
	if err != nil {
		t.Fatal(err)
	}
	return f, &Provider{Client: c, Clock: clock.NewFake(time.Now()), ScanInterval: 10 * time.Millisecond}
}

func (f *gatedAPI) serve(w http.ResponseWriter, r *http.Request) {
	if strings.HasSuffix(r.URL.Path, "/exec") {
		if f.execHandler != nil {
			f.execHandler(w, r)
		} else {
			f.exec(w, r)
		}
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	switch r.Method {
	case http.MethodGet:
		if strings.HasSuffix(r.URL.Path, "/pods") {
			if r.URL.Query().Get("labelSelector") != labelExec+"=true" {
				f.t.Error("expected label selector")
			}
			select {
			case f.listed <- struct{}{}:
			default:
			}
			var items []pod
			if f.label && f.po.Metadata.UID != "" {
				items = append(items, f.po)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
			return
		}
		if f.po.Metadata.UID == "" {
			http.NotFound(w, r)
			return
		}
	case http.MethodPatch:
		var body struct {
			Metadata struct {
				UID             string
				ResourceVersion string
				Annotations     map[string]*string
				Labels          map[string]*string
			}
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			f.t.Error(err)
			http.Error(w, "bad patch", 400)
			return
		}
		m := body.Metadata
		if f.patchConflict {
			f.patchConflict = false
			f.bumpVersion()
		}
		if m.UID != f.po.Metadata.UID || m.ResourceVersion != f.po.Metadata.ResourceVersion || f.rejectStore {
			http.Error(w, "stale patch", http.StatusConflict)
			return
		}
		if a := m.Annotations[annoExec]; a != nil {
			f.po.Metadata.Annotations[annoExec] = *a
		} else {
			delete(f.po.Metadata.Annotations, annoExec)
			select {
			case f.clean <- struct{}{}:
			default:
			}
		}
		f.label = m.Labels[labelExec] != nil && *m.Labels[labelExec] == "true"
		if f.label {
			f.po.Metadata.Labels = map[string]string{labelExec: "true"}
		} else {
			f.po.Metadata.Labels = nil
		}
		f.bumpVersion()
	case http.MethodDelete:
		var body struct {
			GracePeriodSeconds *int
			Preconditions      struct {
				UID             string
				ResourceVersion string
			}
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.GracePeriodSeconds == nil ||
			*body.GracePeriodSeconds != 0 || body.Preconditions.UID == "" || body.Preconditions.ResourceVersion == "" {
			f.t.Error("expected UID and resourceVersion delete preconditions", err)
			http.Error(w, "bad delete", 400)
			return
		}
		f.deletes = append(f.deletes, body.Preconditions.UID)
		if before := f.beforeDelete; before != nil {
			f.beforeDelete = nil
			before(f)
		}
		if f.deleteStatus != 0 {
			http.Error(w, "delete failed", f.deleteStatus)
			return
		}
		if body.Preconditions.UID != f.po.Metadata.UID || body.Preconditions.ResourceVersion != f.po.Metadata.ResourceVersion {
			http.Error(w, "stale delete", http.StatusConflict)
			return
		}
		f.po = pod{}
		f.label = false
	default:
		f.t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		http.Error(w, "unexpected request", 400)
		return
	}
	_ = json.NewEncoder(w).Encode(f.po)
}

func (f *gatedAPI) bumpVersion() {
	f.version++
	f.po.Metadata.ResourceVersion = strconv.Itoa(f.version)
}

func (f *gatedAPI) exec(w http.ResponseWriter, r *http.Request) {
	argv := r.URL.Query()["command"]
	main := argv[2] == startExec
	control := argv[2] == controlExec
	probe := argv[2] == idleCheck+"\nidle"
	if !main && !control && !probe {
		f.t.Error("unexpected exec command")
		http.Error(w, "unexpected exec", 400)
		return
	}
	f.mu.Lock()
	if control {
		f.controls++
		if f.recreateOnControl {
			f.po.Metadata.UID = "pod-2"
			f.po.Status.ContainerStatuses[0].ID = "containerd://c2"
			f.po.Metadata.Annotations[annoExec] = ""
			f.bumpVersion()
		}
	}
	fail := control && f.failControl
	cutHandshake, waitForCancel := f.cutHandshake, f.waitForCancel
	f.mu.Unlock()
	if fail {
		http.Error(w, "control unavailable", 500)
		return
	}
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{execProtocol}})
	if err != nil {
		return
	}
	defer conn.CloseNow()
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	send := func(ch byte, s string) {
		_ = conn.Write(ctx, websocket.MessageBinary, append([]byte{ch}, s...))
	}
	if main {
		send(chStderr, argv[7]+" ")
		if cutHandshake {
			return
		}
		send(chStderr, "42 1234\n")
	}
	if control {
		send(chStderr, "control\n")
	}
	if !probe {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return
		}
		if !bytes.Equal(data, []byte{chStdin, gateByte}) {
			f.t.Error("expected gate before stdin")
			return
		}
		f.mu.Lock()
		h, valid := decodeHandle(f.po.Metadata.Annotations[annoExec])
		if !valid || !f.label {
			f.t.Error("gate observed before persisting handle and label")
		}
		if main {
			f.launches++
			if h.PGID != 42 || h.StartTime != 1234 || h.ExecID != "call-1" || h.StartID != argv[7] {
				f.t.Errorf("unexpected handle %+v", h)
			}
		}
		if control && argv[6] != "" {
			f.kills++
			if !h.CancelRequested || strconv.Itoa(h.PGID) != argv[5] || strconv.FormatUint(h.StartTime, 10) != argv[6] {
				f.t.Error("control kill without matching cancellation record")
			}
		}
		f.mu.Unlock()
		if main {
			f.launch <- struct{}{}
		}
		var in bytes.Buffer
		for {
			_, data, err = conn.Read(ctx)
			if err != nil {
				return
			}
			if bytes.Equal(data, []byte{chClose, chStdin}) {
				break
			}
			in.Write(data[1:])
		}
		if main {
			if waitForCancel {
				_, _, _ = conn.Read(ctx)
				return
			}
			send(chStdout, in.String())
			send(chStderr, "user stderr\n")
		}
	}
	send(chError, `{"status":"Success"}`)
	_ = conn.Close(websocket.StatusNormalClosure, "")
}

func gateExec(ctx context.Context, p *Provider) (*sandbox.ExecResult, error) {
	return p.Exec(sandbox.WithSandbox(ctx, "sandbox-id", "call-1"), "sandbox-id",
		sandbox.ExecRequest{Argv: []string{"cat"}, Stdin: []byte("user input\n")})
}

func awaitGate(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for fake apiserver")
	}
}

func TestExecGate(t *testing.T) {
	f, p := newGatedAPI(t)
	res, err := gateExec(t.Context(), p)
	if err != nil || string(res.Stdout) != "user input\n" || string(res.Stderr) != "user stderr\n" || res.ExitCode != 0 {
		t.Fatalf("exec = %+v, %v", res, err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.launches != 1 || f.controls != 1 || f.kills != 0 || f.label || f.po.Metadata.Annotations[annoExec] != "" {
		t.Fatal("expected one verified execution and no remaining marker")
	}
}

func TestExecGateNeverRunsOnInterruptedHandshake(t *testing.T) {
	for _, scenario := range []string{"disconnected", "write-conflict"} {
		t.Run(scenario, func(t *testing.T) {
			f, p := newGatedAPI(t)
			f.mu.Lock()
			f.cutHandshake = scenario == "disconnected"
			f.rejectStore = scenario == "write-conflict"
			f.mu.Unlock()
			if _, err := gateExec(t.Context(), p); err == nil {
				t.Fatal("expected a handshake error")
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			if f.launches != 0 || f.label || f.po.Metadata.Annotations[annoExec] != "" {
				t.Fatal("interrupted handshake allowed execution")
			}
		})
	}
}

func unknownCount(t *testing.T) float64 {
	t.Helper()
	var m dto.Metric
	if err := metrics.SandboxTerminationUnknown.WithLabelValues().Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetCounter().GetValue()
}

func killHistogram(t *testing.T, outcome string) *dto.Histogram {
	t.Helper()
	var m dto.Metric
	h := metrics.SandboxExecKillDuration.WithLabelValues(outcome).(prometheus.Histogram)
	if err := h.Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetHistogram()
}

func TestExecCancel(t *testing.T) {
	for _, scenario := range []string{"verified", "control-failed", "uid-mismatch", "replaced-during-control"} {
		t.Run(scenario, func(t *testing.T) {
			f, p := newGatedAPI(t)
			p.Clock = nil
			f.mu.Lock()
			f.waitForCancel = true
			f.failControl = scenario == "control-failed"
			f.recreateOnControl = scenario == "replaced-during-control"
			f.mu.Unlock()
			before := unknownCount(t)
			verified, unknown := killHistogram(t, "verified"), killHistogram(t, "unknown")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				_, err := gateExec(ctx, p)
				done <- err
			}()
			awaitGate(t, f.launch)
			if scenario == "uid-mismatch" {
				f.mu.Lock()
				f.po.Metadata.UID = "pod-2"
				f.bumpVersion()
				f.mu.Unlock()
			}
			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("cancel error = %v", err)
			}
			for outcome, prev := range map[string]*dto.Histogram{"verified": verified, "unknown": unknown} {
				current := killHistogram(t, outcome)
				var want uint64
				if outcome == "verified" && scenario == "verified" ||
					outcome == "unknown" && (scenario == "control-failed" || scenario == "replaced-during-control") {
					want = 1
				}
				if current.GetSampleCount()-prev.GetSampleCount() != want ||
					(want == 1 && current.GetSampleSum() <= prev.GetSampleSum()) {
					t.Fatalf("expected %d control duration samples for %s", want, outcome)
				}
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			if scenario == "verified" {
				if f.controls != 1 || f.kills != 1 || f.label || len(f.deletes) != 0 || unknownCount(t) != before {
					t.Fatal("expected independent control connection and verified cleanup")
				}
				return
			}
			if f.kills != 0 || len(f.deletes) != 1 || f.deletes[0] != "pod-1" || unknownCount(t) != before+1 {
				t.Fatalf("expected unknown and conditional delete of original UID, deletes = %v", f.deletes)
			}
			if scenario == "control-failed" && f.po.Metadata.UID != "" {
				t.Fatal("expected deletion when control connection fails")
			}
			if scenario != "control-failed" && f.po.Metadata.UID != "pod-2" {
				t.Fatal("conditionally deleting the original UID removed its replacement")
			}
		})
	}
}

type disconnectTransport struct {
	http.RoundTripper
	down atomic.Bool
}

func (d *disconnectTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if d.down.Load() {
		return nil, errors.New("controller disconnected")
	}
	return d.RoundTripper.RoundTrip(r)
}

func TestExecRecoveryAfterControllerCrash(t *testing.T) {
	f, p1 := newGatedAPI(t)
	f.mu.Lock()
	f.waitForCancel = true
	f.mu.Unlock()
	p2 := &Provider{Client: p1.Client, Clock: p1.Clock, ScanInterval: p1.ScanInterval}
	tr := &disconnectTransport{RoundTripper: p1.Client.http.Transport}
	p1.Client = &Client{cfg: p1.Client.cfg, http: &http.Client{Transport: tr}}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := gateExec(ctx, p1)
		done <- err
	}()
	awaitGate(t, f.launch)
	tr.down.Store(true)
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}

	ctx2, stop := context.WithCancel(t.Context())
	clk := p2.Clock.(*clock.Fake)
	c2 := &sandbox.Controller{ID: "second", Provider: p2, Activity: sandbox.NewMemActivity(),
		Queue: memqueue.New(clk), Clock: clk}
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		c2.Run(ctx2)
	}()
	defer func() { stop(); <-exited }()
	awaitGate(t, f.listed)
	clk.Advance(2 * time.Minute)
	awaitGate(t, f.clean)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.controls != 1 || f.kills != 1 || f.label || f.po.Metadata.Annotations[annoExec] != "" {
		t.Fatal("second controller did not recover through background scanning")
	}
}

func TestExecLateRecoveryCannotKillReusedGroup(t *testing.T) {
	for _, marked := range []bool{false, true} {
		t.Run("marked="+strconv.FormatBool(marked), func(t *testing.T) {
			f, p := newGatedAPI(t)
			stale := seedExec(t, f, p, marked)
			fresh, _ := decodeHandle(stale.Metadata.Annotations[annoExec])
			fresh.ExecID, fresh.StartID, fresh.StartTime, fresh.CancelRequested = "new", "new-start", 2, false
			f.mu.Lock()
			f.po.Metadata.Annotations[annoExec] = encodeHandle(fresh)
			f.bumpVersion()
			f.mu.Unlock()
			before := unknownCount(t)
			if recycled, err := p.recoverExec(t.Context(), stale); recycled || !errors.Is(err, errExecChanged) {
				t.Fatalf("stale recovery = %v, %v", recycled, err)
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			wantDeletes := 0
			if marked {
				wantDeletes = 1 // 旧版本的条件删除返回 409。
			}
			if f.controls != 0 || f.kills != 0 || len(f.deletes) != wantDeletes ||
				f.po.Metadata.Annotations[annoExec] != encodeHandle(fresh) || unknownCount(t) != before {
				t.Fatal("late controller touched the new exec with the same PGID")
			}
		})
	}
}

func seedExec(t *testing.T, f *gatedAPI, p *Provider, marked bool) *pod {
	t.Helper()
	old := execHandle{ExecID: "old", PGID: 42, PodUID: "pod-1", ContainerID: "containerd://c1",
		StartID: "old-start", StartTime: 1, Deadline: p.now(), CancelRequested: marked}
	f.mu.Lock()
	f.po.Metadata.Annotations[annoExec] = encodeHandle(old)
	f.label = true
	f.mu.Unlock()
	po, err := p.get(t.Context(), podName("sandbox-id"))
	if err != nil {
		t.Fatal(err)
	}
	return po
}

func TestExecRecoveryRetriesVersionConflict(t *testing.T) {
	f, p := newGatedAPI(t)
	po := seedExec(t, f, p, false)
	f.mu.Lock()
	f.patchConflict = true
	f.mu.Unlock()
	if recycled, err := p.recoverExec(t.Context(), po); recycled || err != nil {
		t.Fatalf("verified recovery = %v, %v", recycled, err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.controls != 1 || f.kills != 1 || f.label || len(f.deletes) != 0 {
		t.Fatal("retry must clean the exec with one control signal")
	}
}

func TestExecReclaimCountsConfirmedDeletion(t *testing.T) {
	f, p := newGatedAPI(t)
	po := seedExec(t, f, p, true)
	before := unknownCount(t)
	f.mu.Lock()
	f.deleteStatus = http.StatusInternalServerError
	f.mu.Unlock()
	if recycled, err := p.recoverExec(t.Context(), po); recycled || !isStatus(err, 500) || unknownCount(t) != before {
		t.Fatalf("failed deletion = %v, %v, metric delta %v", recycled, err, unknownCount(t)-before)
	}
	f.mu.Lock()
	f.deleteStatus = 0
	f.beforeDelete = (*gatedAPI).bumpVersion
	f.mu.Unlock()
	if recycled, err := p.recoverExec(t.Context(), po); !recycled || err != nil || unknownCount(t) != before+1 {
		t.Fatalf("retried deletion = %v, %v, metric delta %v", recycled, err, unknownCount(t)-before)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.po.Metadata.UID != "" || len(f.deletes) != 3 || f.controls != 0 {
		t.Fatal("expected 500, then 409, then successful deletion without signalling")
	}
}

func TestExecRecoveryBeforeEnsureOrStop(t *testing.T) {
	for _, stop := range []bool{false, true} {
		name := "ensure"
		if stop {
			name = "stop"
		}
		t.Run(name, func(t *testing.T) {
			f, p := newGatedAPI(t)
			f.mu.Lock()
			h := execHandle{ExecID: "orphan", PGID: 42, PodUID: f.po.Metadata.UID,
				ContainerID: containerID(&f.po), StartID: "start", StartTime: 1234, Deadline: p.now().Add(time.Minute)}
			if stop {
				h.PodUID = "inconsistent-uid"
			}
			f.po.Metadata.Annotations[annoExec] = encodeHandle(h)
			f.label = true
			f.mu.Unlock()

			before := unknownCount(t)
			var err error
			if stop {
				err = p.Stop(t.Context(), "sandbox-id")
			} else {
				err = p.Ensure(t.Context(), "sandbox-id")
			}
			if err != nil {
				t.Fatal(err)
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			if stop {
				if f.controls != 0 || f.kills != 0 || f.po.Metadata.UID != "" || len(f.deletes) != 1 || unknownCount(t) != before+1 {
					t.Fatal("expected UID-bound reclamation without kill or workspace save")
				}
			} else if f.kills != 1 || f.label || len(f.deletes) != 0 || unknownCount(t) != before {
				t.Fatal("ensure did not clean the workspace before returning")
			}
		})
	}
}

func TestExecStopRetriesVersionConflict(t *testing.T) {
	for _, scenario := range []string{"status-update", "gone", "replacement", "new-exec", "always-conflicts"} {
		t.Run(scenario, func(t *testing.T) {
			f, p := newExecAPI(t, func(w http.ResponseWriter, r *http.Request) {
				conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{execProtocol}})
				if err != nil {
					return
				}
				defer conn.CloseNow()
				_ = conn.Write(r.Context(), websocket.MessageBinary, append([]byte{chStdout}, "workspace archive"...))
				_ = conn.Write(r.Context(), websocket.MessageBinary, append([]byte{chError}, `{"status":"Success"}`...))
				_ = conn.Close(websocket.StatusNormalClosure, "")
			})
			p.Blobs = fsblob.Store{Dir: t.TempDir()}
			f.mu.Lock()
			var beforeDelete func(*gatedAPI)
			beforeDelete = func(f *gatedAPI) {
				f.bumpVersion()
				switch scenario {
				case "gone":
					f.po = pod{}
				case "replacement":
					f.po.Metadata.UID = "pod-2"
				case "new-exec":
					f.po.Metadata.Annotations[annoExec] = "new-handle"
				case "always-conflicts":
					f.beforeDelete = beforeDelete
				}
			}
			f.beforeDelete = beforeDelete
			f.mu.Unlock()
			err := p.Stop(t.Context(), "sandbox-id")
			if scenario == "always-conflicts" {
				if !errors.Is(err, sandbox.ErrStopConflict) {
					t.Fatalf("expected exhausted stop retries, got %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			archive, err := p.Blobs.Get(t.Context(), blobKey("sandbox-id"))
			if err != nil {
				t.Fatal(err)
			}
			defer archive.Close()
			if data, err := io.ReadAll(archive); err != nil || string(data) != "workspace archive" {
				t.Fatalf("saved workspace = %q, %v", data, err)
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			wantUID, wantDeletes := "", 1
			switch scenario {
			case "status-update":
				wantDeletes = 2
			case "replacement":
				wantUID = "pod-2"
			case "new-exec":
				wantUID = "pod-1"
			case "always-conflicts":
				wantUID, wantDeletes = "pod-1", podWriteAttempts
			}
			if f.po.Metadata.UID != wantUID || len(f.deletes) != wantDeletes {
				t.Fatalf("remaining UID=%q delete attempts=%v", f.po.Metadata.UID, f.deletes)
			}
		})
	}
}

// archiveCommitGate 先消费完整归档，再在对象提交前让 Janitor 完成删除。
type archiveCommitGate struct {
	artifact.BlobStore
	beforeCommit func()
	result       error
}

func (b archiveCommitGate) Put(ctx context.Context, key string, r io.Reader) error {
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	b.beforeCommit()
	if err := b.BlobStore.Put(ctx, key, bytes.NewReader(data)); err != nil {
		return err
	}
	return b.result
}

func TestReapArchiveAfterFinalDestroy(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{{"success", nil}, {"conflict", sandbox.ErrStopConflict}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			const sid = "ses_v1_000_000_archive"
			id := sandbox.NodeID(sid)
			clk := clock.NewFake(time.Unix(1000, 0))
			stores := wiring.Memory(clk)
			core := wiring.New(stores, wiring.Options{Clock: clk})
			var destroyed atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasSuffix(r.URL.Path, "/exec"):
					conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{execProtocol}})
					if err != nil {
						t.Error(err)
						return
					}
					defer conn.CloseNow()
					if err := conn.Write(r.Context(), websocket.MessageBinary, []byte{chStdout, 'x'}); err != nil {
						t.Error(err)
						return
					}
					_ = conn.Write(r.Context(), websocket.MessageBinary, append([]byte{chError}, []byte(`{"status":"Success"}`)...))
					_ = conn.Close(websocket.StatusNormalClosure, "")
				case r.Method == http.MethodDelete:
					if destroyed.Swap(true) {
						http.NotFound(w, r)
					}
				case destroyed.Load():
					http.NotFound(w, r)
				default:
					_, _ = io.WriteString(w, `{"metadata":{"name":"`+podName(id)+`","uid":"pod","resourceVersion":"1","annotations":{"yanshi.io/restored":"true"}},"status":{"phase":"Running","containerStatuses":[{"name":"sandbox","state":{"running":{}}}]}}`)
				}
			}))
			defer server.Close()
			client, err := NewClient(Config{API: server.URL, Namespace: "ns"})
			if err != nil {
				t.Fatal(err)
			}
			blobs := artifact.NewMemBlobs()
			provider := &Provider{Client: client}
			j := core.Janitor("j", provider, nil, 0)
			committed := false
			provider.Blobs = archiveCommitGate{BlobStore: blobs, result: tc.err, beforeCommit: func() {
				if _, err := stores.Deletions.Mark(ctx, &lifecycle.Tombstone{SessionID: sid, BusinessLine: "bl", RequestedAt: clk.Now()}); err != nil {
					t.Fatal(err)
				}
				if err := stores.JanitorQueue.Enqueue(ctx, sid, workqueue.Class{}); err != nil {
					t.Fatal(err)
				}
				if did, err := j.Step(ctx); err != nil || !did {
					t.Fatalf("Janitor Step = %v, %v", did, err)
				}
				if tomb, err := stores.Deletions.Get(ctx, sid); err != nil || tomb.CompletedAt.IsZero() || !destroyed.Load() {
					t.Fatalf("Janitor did not finish Destroy before commit: %v, %v", tomb, err)
				}
				committed = true
			}}
			if err := stores.Activity.Touch(ctx, id, clk.Now()); err != nil {
				t.Fatal(err)
			}
			clk.Advance(time.Hour)
			c := &sandbox.Controller{Hub: core.Hub, Provider: provider, Activity: stores.Activity, Clock: clk}
			if err := c.Reap(ctx); err != nil {
				t.Fatal(err)
			}
			if !committed {
				t.Fatal("archive never reached the commit gate")
			}
			if r, err := blobs.Get(ctx, blobKey(id)); !errors.Is(err, artifact.ErrNotFound) {
				if r != nil {
					r.Close()
				}
				t.Errorf("late workspace archive survived: %v", err)
			}
			if has, err := stores.Activity.(*sandbox.MemActivity).Contains(ctx, id); has || err != nil {
				t.Errorf("sandbox activity survived: %v, %v", has, err)
			}
		})
	}
}

func TestCheckNetworkPolicyAdditiveBypass(t *testing.T) {
	denyAll := `{"metadata":{"name":"deny-all"},"spec":{"podSelector":{},"policyTypes":["Ingress","Egress"]}}`
	cases := []struct {
		name    string
		items   string
		wantErr bool
	}{
		{"valid_deny_all", denyAll, false},
		{"valid_with_extra_deny", denyAll + `,{"metadata":{"name":"extra-deny"},"spec":{"podSelector":{"matchLabels":{"app":"sbx"}},"policyTypes":["Egress"],"egress":[]}}`, false},
		{"empty_list", "", true},
		{"missing_egress", `{"metadata":{"name":"in-only"},"spec":{"podSelector":{},"policyTypes":["Ingress"]}}`, true},
		{"scoped_selector", `{"metadata":{"name":"scoped"},"spec":{"podSelector":{"matchLabels":{"app":"sbx"}},"policyTypes":["Ingress","Egress"]}}`, true},
		{"additive_ingress_allow", denyAll + `,{"metadata":{"name":"allow-in"},"spec":{"podSelector":{},"policyTypes":["Ingress"],"ingress":[{}]}}`, true},
		{"additive_egress_allow", denyAll + `,{"metadata":{"name":"allow-out"},"spec":{"podSelector":{},"policyTypes":["Egress"],"egress":[{"to":[]}]}}`, true},
		{"deny_all_with_egress_rule", `{"metadata":{"name":"bad-deny"},"spec":{"podSelector":{},"policyTypes":["Ingress","Egress"],"egress":[{}]}}`, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || !strings.HasSuffix(r.URL.Path, "/networkpolicies") {
					http.NotFound(w, r)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"items":[`+tc.items+`]}`)
			}))
			defer srv.Close()
			c, err := NewClient(Config{API: srv.URL, Namespace: "sandbox-ns"})
			if err != nil {
				t.Fatal(err)
			}
			err = c.CheckNetworkPolicy(context.Background())
			if (err != nil) != tc.wantErr {
				t.Fatalf("CheckNetworkPolicy err=%v, wantErr=%v", err, tc.wantErr)
			}
		})
	}
}
