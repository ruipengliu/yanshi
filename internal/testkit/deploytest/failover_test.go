package deploytest

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

type loadReport struct {
	Attempts            int `json:"attempts"`
	Acknowledged        int `json:"acknowledged"`
	Replayed            int `json:"replayed"`
	RecoveredWithoutAck int `json:"recovered_without_ack"`
	Verified            int `json:"verified"`
}

type failoverReport struct {
	FaultDelayMS       int64          `json:"fault_delay_ms"`
	StableServiceMS    int64          `json:"stable_service_ms,omitempty"`
	ConfirmedPrefix    int            `json:"confirmed_prefix,omitempty"`
	ConfirmedEnvelopes int            `json:"confirmed_envelopes,omitempty"`
	VerifiedEffects    int            `json:"verified_effects,omitempty"`
	Load               loadReport     `json:"load"`
	Kind               string         `json:"kind"`
	Passed             bool           `json:"passed"`
	ElapsedMS          int64          `json:"elapsed_ms"`
	WindowMS           int64          `json:"switch_window_ms"`
	RecoveryMS         int64          `json:"recovery_ms"`
	Requests           map[string]int `json:"window_requests"`
	MaxRequestMS       int64          `json:"max_request_ms"`
	mu                 sync.Mutex
	active             bool
}

func (r *failoverReport) record(kind string, duration time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.active {
		return
	}
	r.Requests[kind]++
	r.MaxRequestMS = max(r.MaxRequestMS, duration.Milliseconds())
}

func writeResult(t *testing.T, name string, result any) {
	t.Helper()
	switch rows := result.(type) {
	case *failoverReport:
		rows.mu.Lock()
		defer rows.mu.Unlock()
	case []*failoverReport:
		for _, row := range rows {
			row.mu.Lock()
			defer row.mu.Unlock()
		}
	}
	dir := os.Getenv("YANSHI_FAILOVER_RESULTS")
	if !filepath.IsAbs(dir) {
		t.Fatal("missing isolated drill results directory")
	}
	path := filepath.Join(dir, name+".json")
	must(t, os.MkdirAll(filepath.Dir(path), 0700))
	raw, err := json.MarshalIndent(result, "", "  ")
	must(t, err)
	must(t, os.WriteFile(path, append(raw, '\n'), 0600))
	t.Logf("result=%s", path)
}

func failoverDSNs(t *testing.T) (string, string) {
	t.Helper()
	if os.Getenv("YANSHI_TEST_FAILOVER") != "1" && os.Getenv("YANSHI_TEST_CAPACITY") != "1" {
		t.Skip("use make failover or make shard-capacity; never uses shared PostgreSQL")
	}
	drillProject(t)
	primary, standby := os.Getenv("YANSHI_FAILOVER_PRIMARY"), os.Getenv("YANSHI_FAILOVER_STANDBY")
	// 防止直接 go test 继承共享开发地址；控制命令只能操作本文件对应的项目。
	for i, dsn := range []string{primary, standby, os.Getenv("YANSHI_TEST_PG")} {
		cfg, err := pgx.ParseConfig(dsn)
		must(t, err)
		if cfg.Host != "127.0.0.1" || cfg.Port != uint16(55430+i) || cfg.Database != "yanshi" {
			t.Fatal("failover requires isolated loopback ports 55430/55431/55432")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, primary)
	must(t, err)
	defer conn.Close(context.Background())
	for {
		var ready bool
		must(t, conn.QueryRow(ctx, `SELECT current_setting('synchronous_commit')='on'
			AND current_setting('synchronous_standby_names')='FIRST 1 (failover_standby)'
			AND EXISTS (SELECT 1 FROM pg_stat_replication WHERE application_name='failover_standby' AND sync_state='sync' AND state='streaming')`).Scan(&ready))
		if ready {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("synchronous standby not ready")
		case <-time.After(100 * time.Millisecond):
		}
	}
	return primary, standby
}

var drillName = regexp.MustCompile(`^yanshi-failover-[a-z0-9]{12}$`)

func drillProject(t *testing.T) string {
	t.Helper()
	name := os.Getenv("YANSHI_FAILOVER_PROJECT")
	if !drillName.MatchString(name) {
		t.Fatal("use scripts/failover.sh to create an isolated drill project")
	}
	return name
}

// 管理连接和真实业务写入池可以有不同的 GUC。必须通过代理后的写入池核验。
func requireDurableWriter(t *testing.T, pool *pgxpool.Pool, standby string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var ready bool
	must(t, pool.QueryRow(ctx, `SELECT current_setting('synchronous_commit') = 'on'
		AND current_setting('fsync') = 'on' AND NOT pg_is_in_recovery()
		AND ($1::text = '' OR (current_setting('synchronous_standby_names') = 'FIRST 1 (' || $1 || ')'
			AND EXISTS (SELECT 1 FROM pg_stat_replication
				WHERE application_name=$1 AND sync_state='sync' AND state='streaming')))`, standby).Scan(&ready))
	if !ready || pool.Config().ConnConfig.RuntimeParams["synchronous_commit"] != "on" {
		t.Fatal("application writer is missing synchronous durability")
	}
}

func composeFailover(t *testing.T, args ...string) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", append([]string{"compose", "-p", drillProject(t), "-f", "../../../deploy/failover/compose.yaml"}, args...)...)
	raw, err := cmd.Output()
	if err != nil {
		t.Fatal("isolated Compose operation failed")
	}
	return raw
}

// 在持续输入、未提交事务和未回写效果同时存在时改变断开时点。保留毫秒值供重现。
func faultDelay(t *testing.T) int64 {
	t.Helper()
	if configured := os.Getenv("YANSHI_FAILOVER_DELAY_MS"); configured != "" {
		ms, err := strconv.ParseInt(configured, 10, 64)
		if err != nil || ms < 0 || ms > 1000 {
			t.Fatal("YANSHI_FAILOVER_DELAY_MS must be in [0,1000]")
		}
		return ms
	}
	ms, err := rand.Int(rand.Reader, big.NewInt(401))
	must(t, err)
	return ms.Int64()
}

// 切断代理并强制终止旧主，确认旧主已停机后才允许提升。故障窗口内健康片仍可运行。
func switchDatabase(t *testing.T, proxy *tcpProxy, standby string, during func(), report *failoverReport) {
	t.Helper()
	started := time.Now()
	report.mu.Lock()
	report.active = true
	report.mu.Unlock()
	proxy.cut(true)
	composeFailover(t, "kill", "-s", "SIGKILL", "primary")
	if len(composeFailover(t, "ps", "--status", "running", "-q", "primary")) != 0 {
		t.Fatal("old primary still running")
	}
	// during 中的 Fatal/Goexit 也要先完成提升与 fencing，随后 schema 清理才能通过原代理到新主。
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		conn, err := pgx.Connect(ctx, standby)
		must(t, err)
		defer conn.Close(context.Background())
		var promoted bool
		must(t, conn.QueryRow(ctx, `SELECT pg_promote(true, 20)`).Scan(&promoted))
		if !promoted {
			t.Fatal("standby not promoted")
		}
		var recovery bool
		must(t, conn.QueryRow(ctx, `SELECT pg_is_in_recovery()`).Scan(&recovery))
		if recovery {
			t.Fatal("new primary remains in recovery")
		}
		proxy.switchTo(t, standby)
		report.mu.Lock()
		report.active = false
		report.mu.Unlock()
		report.WindowMS = time.Since(started).Milliseconds()
	}()
	during()
}

// FileLedger 在本次真实 Worker 调用中使用；恢复后重新构造 Executor 再投同一调用。
// 适配器只替代设备传输，不替代 Executor 的 started/done 持久顺序。
type effectProbe struct {
	ledger   nodesdk.FileLedger
	executor *nodesdk.Executor
	mu       sync.Mutex
	calls    map[string]*v2.Invoke
	counts   map[string]int
	entered  chan struct{}
	release  chan struct{}
	once     sync.Once
}

func newEffectProbe(t *testing.T) *effectProbe {
	p := &effectProbe{ledger: nodesdk.FileLedger{Dir: t.TempDir()}, calls: map[string]*v2.Invoke{}, counts: map[string]int{}}
	p.executor = p.newExecutor()
	return p
}
func (p *effectProbe) newExecutor() *nodesdk.Executor {
	return nodesdk.NewExecutor(p.ledger, nodesdk.Capability{Spec: &v2.CapabilitySpec{Name: "failover_probe", Risk: v2.Risk_RISK_LOW}, Handler: func(ctx context.Context, _ string) ([]*v2.ContentBlock, error) {
		inv := nodesdk.Invocation(ctx)
		record, err := p.ledger.Get(inv.GetCallId())
		if err != nil || record.State != nodesdk.StateStarted {
			return nil, fmt.Errorf("ledger must persist started before effect")
		}
		p.mu.Lock()
		p.calls[inv.GetCallId()] = proto.Clone(inv).(*v2.Invoke)
		p.counts[inv.GetCallId()]++
		p.mu.Unlock()
		return model.TextBlocks("done"), nil
	}})
}
func (p *effectProbe) capability() capability.Capability {
	return capability.Func{S: capability.Spec{Name: "failover_probe", Risk: v2.Risk_RISK_LOW, Idempotent: true, InputSchema: json.RawMessage(`{"type":"object"}`)}, Fn: func(ctx context.Context, inv capability.Invocation) ([]*v2.ContentBlock, error) {
		res, err := p.executor.Execute(ctx, &v2.Invoke{SessionId: inv.SessionID, ExecId: inv.ExecID, CallId: inv.CallID, Capability: "failover_probe", ArgumentsJson: inv.Arguments})
		if err != nil {
			return nil, err
		}
		if p.entered != nil {
			p.once.Do(func() { close(p.entered) })
			select {
			case <-p.release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if res == nil || res.GetIsError() {
			return nil, fmt.Errorf("executor result unavailable")
		}
		return res.GetContent(), nil
	}}
}
func (p *effectProbe) verify(t *testing.T) {
	p.mu.Lock()
	calls := make([]*v2.Invoke, 0, len(p.calls))
	for _, inv := range p.calls {
		calls = append(calls, inv)
	}
	p.mu.Unlock()
	if len(calls) == 0 {
		t.Fatal("no side effect executed")
	}
	restarted := p.newExecutor()
	for _, inv := range calls {
		res, err := restarted.Execute(context.Background(), inv)
		must(t, err)
		if res == nil || res.GetIsError() {
			t.Fatal("ledger replay failed")
		}
		p.mu.Lock()
		n := p.counts[inv.GetCallId()]
		p.mu.Unlock()
		if n != 1 {
			t.Fatal("side effect executed more than once")
		}
	}
}

func (e *environment) kernelRequest(method, path string, body any, report *failoverReport) (int, json.RawMessage) {
	ctx, cancel := context.WithTimeout(e.ctx, 3*time.Second)
	defer cancel()
	phase := e.move.requestPhase()
	start := time.Now()
	code, raw := observedRequest(ctx, e.kernel.URL+path, method, e.serviceToken, body, report)
	if e.move != nil {
		e.move.recordHTTP(phase, method, code, raw, time.Since(start))
	}
	return code, raw
}
func (e *environment) createOnShard(owner string, wanted int) string {
	for range 64 {
		code, raw := e.kernelRequest("POST", "/v2/sessions", map[string]string{"end_user": owner, "target_id": "drill-agent"}, nil)
		if code == 503 {
			continue
		}
		if code != 201 {
			e.t.Fatalf("create Session: %d", code)
		}
		var created struct {
			ID string `json:"session_id"`
		}
		must(e.t, json.Unmarshal(raw, &created))
		id, err := e.locator.Locate(shard.Target{Kind: shard.SessionData, Key: created.ID})
		must(e.t, err)
		if id == wanted {
			return created.ID
		}
	}
	e.t.Fatal("Session distribution did not cover shard")
	return ""
}

func TestFailoverKernel(t *testing.T) {
	if os.Getenv("YANSHI_TEST_FAILOVER") != "1" {
		t.Skip("set YANSHI_TEST_FAILOVER=1; use make failover")
	}
	primary, standby := failoverDSNs(t)
	report := &failoverReport{Kind: "kernel", Requests: map[string]int{}}
	started := time.Now()
	t.Cleanup(func() {
		report.ElapsedMS = time.Since(started).Milliseconds()
		report.Passed = !t.Failed()
		writeResult(t, "kernel", report)
	})
	e := newKernel(t, []string{pgtest.Database(t), primary}, nil)
	bad := e.createOnShard(e.endUser, 1)
	owner := ""
	for i := 0; owner == ""; i++ {
		candidate := fmt.Sprintf("healthy-%d", i)
		if shard.Hash(candidate) < 512 {
			owner = candidate
		}
	}
	good := e.createOnShard(owner, 0)
	healthyCursor, err := e.core.Stores.Outbox.Head(e.ctx, outbox.Request{BusinessLine: businessLine, Shard: 0})
	must(t, err)
	pool := e.shardPools[1]
	requireDurableWriter(t, pool, "failover_standby")
	identity, schema, err := pg.DatabaseIdentity(e.ctx, pool)
	must(t, err)
	var epoch string
	must(t, pool.QueryRow(e.ctx, `SELECT stream_epoch FROM outbox_stream`).Scan(&epoch))
	// 先保留已确认 Event/信封，再让一个真实工具在结果写日志前跨越切换。
	run := e.kernelInput(bad, "call clock_now {}")
	e.waitExecutionDone(bad, run)
	e.waitCompletion(bad, run, "")
	_, err = eventlog.ReadAll(e.ctx, e.core.Stores.Log, bad, 0)
	must(t, err)
	envelopes, err := e.core.Stores.Outbox.List(e.ctx, businessLine)
	must(t, err)
	head, err := e.core.Stores.Outbox.Head(e.ctx, outbox.Request{BusinessLine: businessLine, Shard: 1})
	must(t, err)
	blocker, err := pool.Begin(e.ctx)
	must(t, err)
	defer blocker.Rollback(context.Background())
	_, err = blocker.Exec(e.ctx, `SELECT pg_current_xact_id()`)
	must(t, err)
	blockedRun := e.kernelInput(bad, "call clock_now {}")
	e.waitExecutionDone(bad, blockedRun)
	page, err := e.core.Stores.Outbox.Read(e.ctx, outbox.Request{BusinessLine: businessLine, Shard: 1, After: head})
	must(t, err)
	if len(page.Events) != 0 {
		t.Fatal("cursor crossed an open transaction")
	}
	probe := e.effects
	probe.entered, probe.release = make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-probe.release:
		default:
			close(probe.release)
		}
	}()
	inflight := e.kernelInput(bad, "call failover_probe {}")
	select {
	case <-probe.entered:
	case <-time.After(15 * time.Second):
		t.Fatal("effect not reached")
	}
	n := e.shardNotifiers[1]
	ch, unsubscribe := n.Subscribe(pg.TopicEvents, "failover-listen-probe")
	defer unsubscribe()
	eventually(t, "LISTEN active", n.Ready)
	eventually(t, "initial LISTEN receives notification", func() bool {
		_, err := pool.Exec(e.ctx, `SELECT pg_notify($1,$2)`, n.Channel(pg.TopicEvents, "failover-listen-probe"), "failover-listen-probe")
		must(t, err)
		select {
		case <-ch:
			return true
		default:
			return false
		}
	})
	generation := n.Generation()
	prefix, err := eventlog.ReadAll(e.ctx, e.core.Stores.Log, bad, 0)
	must(t, err)
	// 排空初次 LISTEN 的提示；重连必须补提示，不能只等后续写入。
	for len(ch) > 0 {
		<-ch
	}
	unknownID := rand.Text()
	loadSession := e.createOnShard(e.endUser, 1)
	probeSession := e.createOnShard(e.endUser, 1)
	report.FaultDelayMS = faultDelay(t)
	stopLoad := e.startInputLoad(loadSession, report)
	defer stopLoad()
	select {
	case <-time.After(time.Duration(report.FaultDelayMS) * time.Millisecond):
	case <-t.Context().Done():
		t.Fatal("interrupted before failover")
	}
	requireDurableWriter(t, pool, "failover_standby")
	faultAt := time.Now()
	switchDatabase(t, e.shardProxies[1], standby, func() {
		for range 3 {
			code, _ := e.kernelRequest("POST", "/v2/sessions/"+bad+"/inputs", map[string]string{"input_id": unknownID, "text": "切换期间输入"}, report)
			if code != 503 {
				t.Fatalf("unavailable input must return retryable 503: %d", code)
			}
			code, raw := e.kernelRequest("POST", "/v2/sessions/"+good+"/inputs", map[string]string{"input_id": rand.Text(), "text": "call clock_now {}"}, report)
			if code != 202 {
				t.Fatalf("healthy shard input: %d", code)
			}
			var submitted struct {
				ID string `json:"exec_id"`
			}
			must(t, json.Unmarshal(raw, &submitted))
			e.waitExecutionDone(good, submitted.ID)
			eventually(t, "healthy shard consumes completion during outage", func() bool {
				page, err := e.core.Stores.Outbox.Read(e.ctx, outbox.Request{BusinessLine: businessLine, Shard: 0, After: healthyCursor, Limit: 1000})
				must(t, err)
				healthyCursor = page.Next
				for _, envelope := range page.Events {
					if envelope.ExecID == submitted.ID && envelope.Kind == outbox.ExecutionCompleted {
						return true
					}
				}
				return false
			})
			fresh := e.createOnShard(owner, 0)
			code, _ = e.kernelRequest("DELETE", "/v2/sessions/"+fresh, nil, report)
			if code < 200 || code >= 300 {
				t.Fatalf("healthy delete: %d", code)
			}
		}
	}, report)
	recovery := time.Now()
	eventually(t, "pool and LISTEN reconnect", func() bool {
		ctx, cancel := context.WithTimeout(e.ctx, time.Second)
		defer cancel()
		return pool.Ping(ctx) == nil && n.Generation() > generation && n.Ready()
	})
	requireDurableWriter(t, pool, "")
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("reconnected LISTEN did not wake subscriber")
	}
	for len(ch) > 0 {
		<-ch
	}
	_, err = pool.Exec(e.ctx, `SELECT pg_notify($1,$2)`, n.Channel(pg.TopicEvents, "failover-listen-probe"), "failover-listen-probe")
	must(t, err)
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("new primary NOTIFY not delivered")
	}
	report.RecoveryMS = time.Since(recovery).Milliseconds()
	attempts := stopLoad()
	gotID, gotSchema, err := pg.DatabaseIdentity(e.ctx, pool)
	must(t, err)
	var gotEpoch string
	must(t, pool.QueryRow(e.ctx, `SELECT stream_epoch FROM outbox_stream`).Scan(&gotEpoch))
	if identity != gotID || schema != gotSchema || epoch != gotEpoch {
		t.Fatal("replication changed shard identity/schema/epoch")
	}
	close(probe.release)
	// 单次连接恢复不足以证明业务已恢复。复核在途执行及同分片连续三次新请求的终态与信封。
	e.waitExecutionDone(bad, inflight)
	e.waitCompletion(bad, inflight, "")
	for range 3 {
		check := e.kernelInput(probeSession, "call clock_now {}")
		e.waitExecutionDone(probeSession, check)
		e.waitCompletion(probeSession, check, "")
	}
	report.StableServiceMS = time.Since(faultAt).Milliseconds()
	if report.StableServiceMS > 60_000 {
		t.Fatal("affected shard did not resume stable service within one minute")
	}
	code, raw := e.kernelRequest("POST", "/v2/sessions/"+bad+"/inputs", map[string]string{"input_id": unknownID, "text": "切换期间输入"}, nil)
	if code != 202 {
		t.Fatalf("retry input: %d", code)
	}
	code2, raw2 := e.kernelRequest("POST", "/v2/sessions/"+bad+"/inputs", map[string]string{"input_id": unknownID, "text": "切换期间输入"}, nil)
	var repeated struct {
		ID        string `json:"exec_id"`
		Duplicate bool   `json:"duplicate"`
	}
	must(t, json.Unmarshal(raw2, &repeated))
	var initial struct {
		ID string `json:"exec_id"`
	}
	must(t, json.Unmarshal(raw, &initial))
	if code2 != 202 || repeated.ID != initial.ID || !repeated.Duplicate {
		t.Fatal("input retry changed identity")
	}
	var submitted struct {
		ID string `json:"exec_id"`
	}
	must(t, json.Unmarshal(raw, &submitted))
	e.waitExecutionDone(bad, submitted.ID)
	after := e.verifyPrefix(bad, prefix, envelopes)
	eventually(t, "old cursor reaches formerly blocked envelope", func() bool {
		page, err := e.core.Stores.Outbox.Read(e.ctx, outbox.Request{BusinessLine: businessLine, Shard: 1, After: head, Limit: 1000})
		must(t, err)
		for _, row := range page.Events {
			if row.ExecID == blockedRun {
				return true
			}
		}
		return false
	})
	e.waitCompletion(bad, blockedRun, "")
	probe.verify(t)
	probe.mu.Lock()
	calls := make([]string, 0, len(probe.calls))
	for id := range probe.calls {
		calls = append(calls, id)
	}
	probe.mu.Unlock()
	for _, id := range calls {
		results := 0
		for _, event := range after {
			if result := event.GetEffectEvidenceRecorded(); result != nil && result.GetEffectId() == id {
				if result.GetOutcomeKnowledge() != v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED {
					t.Fatal("recovered effect did not succeed")
				}
				results++
			}
		}
		if results != 1 {
			t.Fatal("effect evidence was lost or duplicated")
		}
	}
	report.ConfirmedPrefix = len(prefix)
	report.ConfirmedEnvelopes = len(envelopes)
	report.VerifiedEffects = len(calls)
	report.Load = e.verifyInputLoad(loadSession, attempts)
	e.verifyServeIdentity()
	code, _ = e.kernelRequest("DELETE", "/v2/sessions/"+bad, nil, nil)
	if code < 200 || code >= 300 {
		t.Fatal("delete after failover failed")
	}
	eventually(t, "Janitor resumes cleanup", func() bool {
		events, err := eventlog.ReadAll(e.ctx, e.core.Stores.Log, bad, 0)
		return err == nil && len(events) == 0
	})
}

// 同步切换与整片搬迁都要逐项核对入口已确认的日志前缀与出站信封。
func (e *environment) verifyPrefix(sid string, prefix []*v2.Event, envelopes []outbox.Envelope) []*v2.Event {
	t := e.t
	t.Helper()
	if len(prefix) == 0 || len(envelopes) == 0 {
		t.Fatal("no confirmed prefix or outbox envelopes")
	}
	after, err := eventlog.ReadAll(e.ctx, e.core.Stores.Log, sid, 0)
	must(t, err)
	if len(after) < len(prefix) {
		t.Fatal("confirmed events lost")
	}
	for i, event := range after {
		if event.GetSeq() != uint64(i+1) {
			t.Fatal("seq is not contiguous")
		}
		if i < len(prefix) && !proto.Equal(event, prefix[i]) {
			t.Fatal("confirmed event changed")
		}
	}
	rows, err := e.core.Stores.Outbox.List(e.ctx, businessLine)
	must(t, err)
	for _, old := range envelopes {
		found := false
		for _, current := range rows {
			if reflect.DeepEqual(old, current) {
				found = true
			}
		}
		if !found {
			t.Fatal("confirmed envelope lost")
		}
	}
	return after
}

// 使用生产 serve 的只读身份/迁移核对与 /readyz，不以测试自己的 SELECT 替代启动核对。
func (e *environment) verifyServeIdentity() {
	path := filepath.Join(e.t.TempDir(), "shards.json")
	dbs := []map[string]any{}
	for id := range 2 {
		cfg := e.shardPools[id].Config().ConnConfig
		u, err := url.Parse(cfg.ConnString())
		must(e.t, err)
		q := u.Query()
		q.Set("search_path", cfg.RuntimeParams["search_path"])
		u.RawQuery = q.Encode()
		dbs = append(dbs, map[string]any{"id": id, "sql_dsn": u.String(), "direct_dsn": u.String()})
	}
	raw, err := json.Marshal(map[string]any{"table": map[string]any{"shards": []int{0, 1}, "ranges": []map[string]int{{"first": 0, "last": 511, "shard": 0}, {"first": 512, "last": 1023, "shard": 1}}}, "version": "drill-dual", "databases": dbs})
	must(e.t, err)
	must(e.t, os.WriteFile(path, raw, 0600))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	must(e.t, err)
	address := listener.Addr().String()
	must(e.t, listener.Close())
	ctx, cancel := context.WithCancel(e.ctx)
	defer cancel()
	targetDir := filepath.Join(e.t.TempDir(), "targets")
	must(e.t, os.MkdirAll(targetDir, 0755))
	binary := filepath.Join(e.t.TempDir(), "yanshi")
	build := exec.CommandContext(ctx, "go", "build", "-o", binary, "./cmd/yanshi")
	build.Dir = e.root
	if output, err := build.CombinedOutput(); err != nil {
		e.t.Fatalf("build drill gateway: %v\n%s", err, output)
	}
	cfgPath := filepath.Join(e.t.TempDir(), "serve.yaml")
	serveYAML := fmt.Sprintf(`version: 2
profile: local
roles: [gateway]
runtime:
  addr: %q
sources:
  targets:
    provider: file
    config:
      dirs: [%q]
  shards:
    provider: file
    config:
      path: %q
  mcp:
    provider: file
    config:
      dir: %q
      optional: true
strategies:
  storage:
    provider: postgres
    config:
      migrate_on_start: false
  auth:
    provider: none
`, address, targetDir, path, filepath.Join(e.t.TempDir(), "absent"))
	must(e.t, os.WriteFile(cfgPath, []byte(serveYAML), 0600))
	cmd := exec.CommandContext(ctx, binary, "serve", "-config", cfgPath)
	cmd.Stdout, cmd.Stderr = io.Discard, io.Discard
	must(e.t, cmd.Start())
	done := make(chan struct{})
	go func() { _ = cmd.Wait(); close(done) }()
	defer func() { cancel(); <-done }()
	eventually(e.t, "serve identity verification", func() bool {
		select {
		case <-done:
			e.t.Fatal("serve exited before identity verification")
		default:
		}
		ctx, cancel := context.WithTimeout(e.ctx, time.Second)
		defer cancel()
		code, raw := request(ctx, "http://"+address+"/readyz", "GET", "", nil)
		if code != 200 {
			return false
		}
		var state struct {
			Shards []struct {
				Identity   bool `json:"identity"`
				SQL        bool `json:"sql"`
				Migrations bool `json:"migrations"`
				Listen     bool `json:"listen"`
			} `json:"shards"`
		}
		if json.Unmarshal(raw, &state) != nil || len(state.Shards) != 2 {
			return false
		}
		for _, s := range state.Shards {
			if !s.Identity || !s.SQL || !s.Migrations || !s.Listen {
				return false
			}
		}
		return true
	})
}

func (e *environment) kernelInput(sid, text string) string {
	e.t.Helper()
	id, err := e.submitInput(sid, text)
	must(e.t, err)
	return id
}

func (e *environment) submitInput(sid, text string) (string, error) {
	code, raw := e.kernelRequest(http.MethodPost, "/v2/sessions/"+sid+"/inputs", map[string]string{"input_id": rand.Text(), "text": text}, nil)
	if code != http.StatusAccepted {
		return "", fmt.Errorf("kernel input: %d", code)
	}
	var submitted struct {
		ID string `json:"exec_id"`
	}
	if err := json.Unmarshal(raw, &submitted); err != nil {
		return "", err
	}
	if submitted.ID == "" {
		return "", errors.New("kernel input missing execution ID")
	}
	return submitted.ID, nil
}

type inputAttempt struct {
	ID, Run string
	Status  int
}

// 相同 ID 的未知结果留给恢复后对账；负载线程只收集状态，不在后台调用 Fatal。
func (e *environment) startInputLoad(sid string, report *failoverReport) func() []inputAttempt {
	stop, done := make(chan struct{}), make(chan struct{})
	var once sync.Once
	submit := func(i int) inputAttempt {
		id := fmt.Sprintf("failover-load-%d", i)
		code, raw := e.kernelRequest("POST", "/v2/sessions/"+sid+"/inputs", map[string]string{"input_id": id, "text": "持续输入"}, report)
		var reply struct {
			Run string `json:"exec_id"`
		}
		_ = json.Unmarshal(raw, &reply)
		return inputAttempt{id, reply.Run, code}
	}
	// 防止在一个成功回包都没有的空窗口里给出已确认写入不丢的结论。
	first := submit(0)
	if first.Status != http.StatusAccepted || first.Run == "" {
		e.t.Fatalf("load preflight: status=%d", first.Status)
	}
	attempts := []inputAttempt{first}
	go func() {
		defer close(done)
		for i := 1; ; i++ {
			attempts = append(attempts, submit(i))
			select {
			case <-stop:
				return
			case <-time.After(30 * time.Millisecond):
			}
		}
	}()
	return func() []inputAttempt { once.Do(func() { close(stop) }); <-done; return attempts }
}

// 重试之前先查原始日志，区分已确认、已提交但没有回包、确实需要补交三种情况。
func (r *loadReport) checkInput(attempt inputAttempt, stored string) (replay bool, err error) {
	switch attempt.Status {
	case http.StatusAccepted:
		if stored == "" || attempt.Run != stored {
			return false, errors.New("confirmed input lost or execution changed")
		}
		r.Acknowledged++
	case http.StatusServiceUnavailable, 0:
		if stored == "" {
			return true, nil
		}
		r.RecoveredWithoutAck++
	default:
		return false, fmt.Errorf("unexpected load status: %d", attempt.Status)
	}
	return false, nil
}

func (e *environment) verifyInputLoad(sid string, attempts []inputAttempt) loadReport {
	report := loadReport{Attempts: len(attempts)}
	if len(attempts) == 0 {
		e.t.Fatal("no continuous load")
	}
	before, err := eventlog.ReadAll(e.ctx, e.core.Stores.Log, sid, 0)
	must(e.t, err)
	known := map[string]string{}
	for _, event := range before {
		if input := event.GetInputAccepted(); input != nil {
			if input.GetInputId() == "" || input.GetExecId() == "" {
				e.t.Fatal("incomplete input identity before replay")
			}
			known[input.GetInputId()] = input.GetExecId()
		}
	}
	for _, attempt := range attempts {
		replay, err := report.checkInput(attempt, known[attempt.ID])
		must(e.t, err)
		if !replay {
			continue
		}
		code, _ := e.kernelRequest("POST", "/v2/sessions/"+sid+"/inputs", map[string]string{"input_id": attempt.ID, "text": "持续输入"}, nil)
		report.Replayed++
		if code != 202 {
			e.t.Fatal("input replay did not recover")
		}
	}
	events, err := eventlog.ReadAll(e.ctx, e.core.Stores.Log, sid, 0)
	must(e.t, err)
	counts := map[string]int{}
	for _, event := range events {
		if input := event.GetInputAccepted(); input != nil {
			counts[input.GetInputId()]++
		}
	}
	for _, attempt := range attempts {
		if counts[attempt.ID] != 1 {
			e.t.Fatal("input replay duplicated or lost event")
		}
		report.Verified++
	}
	if report.Acknowledged+report.RecoveredWithoutAck+report.Replayed != report.Verified {
		e.t.Fatal("unclassified input after recovery")
	}
	if report.Acknowledged == 0 {
		e.t.Fatal("continuous load did not confirm any input")
	}
	return report
}

// 将传输断开与截止分别计数；正文只在内存中用于断言，报告不保存。
func observedRequest(ctx context.Context, address, method, token string, in any, report *failoverReport) (int, json.RawMessage) {
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return 0, nil
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, address, body)
	if err != nil {
		return 0, nil
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	at := time.Now()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		kind := "network"
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
			kind = "timeout"
		}
		if report != nil {
			report.record(kind, time.Since(at))
		}
		return 0, nil
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		if report != nil {
			kind := "network"
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				kind = "timeout"
			}
			report.record(kind, time.Since(at))
		}
		return 0, nil
	}
	if report != nil {
		report.record("http_"+strconv.Itoa(resp.StatusCode), time.Since(at))
	}
	return resp.StatusCode, raw
}

func TestFailoverInputAccounting(t *testing.T) {
	for _, tc := range []struct {
		name             string
		status           int
		reply, stored    string
		replay, rejected bool
	}{
		{"acknowledged", 202, "run", "run", false, false},
		{"disconnect_after_commit", 0, "", "run", false, false},
		{"unavailable_after_commit", 503, "", "run", false, false},
		{"disconnect_before_commit", 0, "", "", true, false},
		{"unavailable_before_commit", 503, "", "", true, false},
		{"ack_lost", 202, "run", "", false, true},
		{"invalid_ack", 202, "", "", false, true},
		{"different_run", 202, "run", "different", false, true},
		{"unexpected_status", 400, "", "run", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var load loadReport
			replay, err := load.checkInput(inputAttempt{Status: tc.status, Run: tc.reply}, tc.stored)
			if (err != nil) != tc.rejected || replay != tc.replay {
				t.Fatalf("replay=%v err=%v", replay, err)
			}
			if err != nil {
				return
			}
			if (load.Acknowledged == 1) != (tc.status == 202) || (load.RecoveredWithoutAck == 1) != (tc.status != 202 && !replay) {
				t.Fatalf("load=%+v", load)
			}
		})
	}
}
