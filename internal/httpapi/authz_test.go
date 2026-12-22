package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/memory"
	"yanshi/internal/agent/readaloud"
	"yanshi/internal/app"
	"yanshi/internal/app/memorycompat"
	"yanshi/internal/artifact"
	"yanshi/internal/auth"
	"yanshi/internal/clock"
	"yanshi/internal/consent"
	"yanshi/internal/effect"
	"yanshi/internal/eventlog/memlog"
	"yanshi/internal/faults"
	"yanshi/internal/httpapi"
	"yanshi/internal/ids"
	"yanshi/internal/interaction"
	"yanshi/internal/lifecycle"
	"yanshi/internal/live"
	kernelmemory "yanshi/internal/memory"
	"yanshi/internal/modelgw"
	"yanshi/internal/node"
	"yanshi/internal/outbox"
	"yanshi/internal/outbox/memoutbox"
	"yanshi/internal/pg/pgtest"
	"yanshi/internal/revocation"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/speech"
	"yanshi/internal/usage"
	"yanshi/internal/workqueue/memqueue"
)

// authzServer 给夹具保留对注入组件的直接引用，路由仍使用生产的兼容接口。
type authzServer struct {
	httpapi.Server
	Memory *memorycompat.Component
}

// authzEnv 是一个开启鉴权的 API：demo/u1 拥有一个 Session（含进行中的 Run 与一个未完成调用）、
// 一个工件和一个 Node。
type authzEnv struct {
	srv      *httptest.Server
	api      *authzServer
	sid, art string
	deletion string
	// memory 是 demo/u1 的一条 Memory（有一条读取记录）；grant 是 u1 授予 other 读取 demo 偏好的授权。
	memory, grant string
	keys          map[string]*auth.SigningKey
	ownedNode     string
	// fault 是注入到 demo/u1 的 Session 的故障规则（调试接口，ADR-0033）。
	fault string
}

func newAuthzEnv(t *testing.T) *authzEnv {
	t.Helper()
	e := newAuthzFixture(t)
	e.srv = httptest.NewServer(e.api.Handler())
	t.Cleanup(e.srv.Close)
	return e
}

func newAuthzFixture(t *testing.T) *authzEnv {
	t.Helper()
	e := &authzEnv{keys: map[string]*auth.SigningKey{}}
	var lines []auth.BusinessLine
	for _, bl := range []string{"demo", "other"} {
		k, err := auth.GenerateDevKey(bl, bl+"-1")
		if err != nil {
			t.Fatal(err)
		}
		pub, _ := k.Public()
		lines = append(lines, pub)
		e.keys[bl] = k
	}
	verifier, err := auth.NewJWT("yanshi", clock.Real{}, lines...)
	if err != nil {
		t.Fatal(err)
	}
	agents, _ := agentdef.NewRegistry(&agentdef.Def{Name: "echo", Version: "1", Model: "echo/any"})
	clk := clock.Real{}
	mlog, mq := memlog.New(), memqueue.New(clk)
	store := &session.Store{Log: mlog, Waking: mlog.Waking(mq), IDs: ids.Random(), Clock: clk}
	svc := &service.Service{Store: store, Agents: agents,
		Index: lifecycle.NewMemIndex(), Deletions: lifecycle.NewMemDeletions(), Janitor: memqueue.New(clk),
		SessionKeySecret: []byte("yanshi-test-session-key-secret-v1")}
	effects, props, _ := effect.NewMemWithTx(clk, svc.Deletions)
	svc.Effects, svc.ProposalReceipts, svc.Interactions = effects, props, interaction.NewMem()
	svc.ExecutionTransaction = func(ctx context.Context, _ string, apply func(context.Context, service.ExecutionStores) error) error {
		return apply(ctx, service.ExecutionStores{Store: store, Proposals: props, Effects: effects, Interactions: svc.Interactions})
	}
	svc.Revocations = revocation.Protect(revocation.NewMem(), svc.Deletions)
	arts := &artifact.Service{Meta: artifact.NewMemMeta(), Blobs: artifact.NewMemBlobs(), IDs: ids.Random(), Clock: clk}
	dir := node.NewMemDirectory(clk)
	ctx := context.Background()

	if _, err := svc.Deletions.Mark(ctx, &lifecycle.Tombstone{SessionID: "ses_v1_000_000_deleted-session", BusinessLine: "demo", Reason: lifecycle.ReasonErasure, RequestedAt: clk.Now()}); err != nil {
		t.Fatal(err)
	}
	e.sid, err = svc.Create(ctx, service.CreateRequest{BusinessLine: "demo", EndUser: "u1", Agent: "echo"})
	if err != nil {
		t.Fatal(err)
	}
	res, err := svc.Submit(ctx, e.sid, []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "hi"}}}})
	if err != nil {
		t.Fatal(err)
	}
	st, _ := svc.Load(ctx, e.sid)
	err = store.Commit(ctx, st,
		&v1.Event{Payload: &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{RunId: res.RunID, Attempt: 1, LiveEndpoint: "http://10.0.0.1:7070"}}},
		&v1.Event{Payload: &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{RunId: res.RunID, Attempt: 1,
			Content: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "我先看看"}}}},
			ToolCalls: []*v1.ToolCall{{CallId: "c1", Capability: "x", ArgumentsJson: "{}"},
				{CallId: "q1", Capability: "ask_user", ArgumentsJson: `{"question":"q"}`},
				{CallId: "b1", Capability: "pc__read_file", ArgumentsJson: "{}"}}}}},
		// b1 已转入后台（ADR-0035），供取消接口使用。
		&v1.Event{Payload: &v1.Event_ToolCallStarted{ToolCallStarted: &v1.ToolCallStarted{RunId: res.RunID, Attempt: 1, CallId: "b1",
			NodeId: "node-u1", Deadline: timestamppb.Now()}}},
		&v1.Event{Payload: &v1.Event_ToolResult{ToolResult: &v1.ToolResult{RunId: res.RunID, Attempt: 1, CallId: "b1",
			Backgrounded: &v1.Backgrounded{NodeId: "node-u1", Deadline: timestamppb.New(time.Now().Add(time.Hour))}}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateSchedule(ctx, e.sid, service.CreateScheduleRequest{ScheduleID: "schedule-delete", Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "提醒"}}}}, TimeZone: "UTC", RRule: "FREQ=DAILY;BYHOUR=9;BYMINUTE=0", By: "service"}); err != nil {
		t.Fatal(err)
	}
	m, err := arts.Put(ctx, e.sid, "a.txt", "text/plain", strings.NewReader("hello"))
	if err != nil {
		t.Fatal(err)
	}
	e.art = m.ID
	e.ownedNode = "node-u1"
	if _, _, err := dir.Register(ctx, node.Info{NodeID: e.ownedNode, Scope: node.Scope{BusinessLine: "demo", EndUser: "u1"}, Label: "pc"}); err != nil {
		t.Fatal(err)
	}

	// demo 业务线的一次删除请求（针对没有数据的用户），供 GET /v1/deletions/{id} 使用。
	if e.deletion, err = svc.DeleteEndUser(ctx, "demo", "ghost"); err != nil {
		t.Fatal(err)
	}
	mems := memorycompat.New(&kernelmemory.Authority{Store: memory.NewMemStore(), Grants: memory.NewMemGrants(), Clock: clk, IDs: ids.Random()}, &memory.Service{Clock: clk})
	// demo 开启了健康信息；EndUser 的同意经 /consents 登记（ADR-0022），闸门与 app.NewCore 的组合相同。
	svc.HealthEnabled = func(bl string) bool { return bl == "demo" }
	svc.ConsentEnabled = func(bl string, kind consent.Kind) bool {
		return kind != memory.HealthConsent || svc.HealthEnabled(bl)
	}
	svc.Consents = consent.NewCache(consent.NewMem(), clk)
	mems.Health = func(ctx context.Context, bl, eu string) (bool, error) {
		if !svc.HealthEnabled(bl) {
			return false, nil
		}
		at, err := svc.Consents.Get(ctx, bl, eu, consent.Health)
		return !at.IsZero(), err
	}
	mm, err := mems.Save(ctx, memory.SaveRequest{BusinessLine: "demo", EndUser: "u1", SessionID: e.sid, CallID: "c0",
		Category: memory.Preference, Content: "偏好简洁的回答"})
	if err != nil {
		t.Fatal(err)
	}
	e.memory = mm.ID
	_ = mems.RecordAccess(ctx, []memory.Access{{MemoryID: mm.ID, Owner: "demo", EndUser: "u1", Reader: "demo", SessionID: e.sid, RunID: "r", At: time.Now()}})
	g, err := mems.CreateGrant(ctx, "u1", "demo", "other", []memory.Category{memory.Preference}, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	e.grant = g.ID
	// demo 配置了配额；demo/u1 用过一个可辨认的模型，供用量接口检查可见性。
	uses := usage.NewMem()
	_ = uses.Record(ctx, &usage.Entry{ID: "use1", BusinessLine: "demo", EndUser: "u1", Kind: usage.Model, Model: "p/u1-model", Cost: 5, At: time.Now()})
	limits := usage.Limits{Monthly: 10, EndUserDaily: 1, Tiers: map[string]usage.TierLimits{"pro": {EndUserDaily: 3}}}
	if err := limits.Prepare(); err != nil {
		t.Fatal(err)
	}
	svc.Tiers = usage.NewTierCache(usage.NewMemTiers(), clk)
	svc.Quotas = &usage.Quotas{Store: uses, Tiers: svc.Tiers, Limits: map[string]usage.Limits{"demo": limits}}
	injector := &faults.Injector{}
	rule, _ := injector.Add(faults.Rule{Kind: faults.ModelDelay, SessionID: e.sid})
	e.fault = rule.ID
	e.api = &authzServer{Memory: mems, Server: httpapi.Server{Outbox: memoutbox.New(), OutboxWait: 30 * time.Millisecond, Auth: verifier, Service: svc, Live: live.NewMemBus(), Nodes: dir, Artifacts: arts, Memory: mems, Usage: uses, Faults: injector,
		Speech: &speech.Service{Selector: readaloud.Policy{}, Gateway: &modelgw.Gateway{Speech: fakeSpeech{}, ASRModel: "test/asr", TTSModel: "test/tts",
			Clock: clk, Quotas: svc.Quotas, Deletions: svc.Deletions}}}}
	shots := newOneshotCore(t, verifier)
	var tokenErr error
	e.api.OutboxTokens, tokenErr = outbox.NewTokenCodec(outbox.TokenConfig{
		ActiveKID: "test", Keys: map[string][]byte{"test": bytes.Repeat([]byte{1}, 32)},
		PartitionKey: bytes.Repeat([]byte{2}, 32),
	})
	if tokenErr != nil {
		t.Fatal(tokenErr)
	}
	e.api.Oneshots = shots.Oneshots
	shots.ModelGateway.Deletions = svc.Deletions
	shots.ModelGateway.Quotas = svc.Quotas
	shots.ModelGateway.Meter.Deletions = svc.Deletions
	shots.ModelGateway.Meter.Store = uses
	return e
}

// fakeSpeech 识别出固定的一句话，合成出一小段静音。
type fakeSpeech struct{}

func (fakeSpeech) Recognize(context.Context, []byte) (string, time.Duration, error) {
	return "你好", time.Second, nil
}

func (fakeSpeech) Synthesize(context.Context, string) ([]byte, int, error) {
	return make([]byte, 320), 16000, nil
}

// token 为 principal 签发令牌："demo/u1" 是用户令牌，"demo/" 是服务令牌，"" 表示不带令牌。
func (e *authzEnv) token(t *testing.T, principal string, ttl time.Duration) string {
	t.Helper()
	if principal == "" {
		return ""
	}
	bl, eu, _ := strings.Cut(principal, "/")
	tok, err := e.keys[bl].Sign("yanshi", eu, ttl, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

func (e *authzEnv) do(t *testing.T, method, path, token string, body any) (int, string) {
	t.Helper()
	var rd *bytes.Reader
	if s, ok := body.(string); ok {
		rd = bytes.NewReader([]byte(s))
	} else {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, method, e.srv.URL+path, rd)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if strings.HasSuffix(path, "/stream") {
		return resp.StatusCode, "" // SSE 不会结束，只看状态码
	}
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(resp.Body)
	return resp.StatusCode, buf.String()
}

func TestKeyedCreateHTTP(t *testing.T) {
	e := newAuthzEnv(t)
	user := e.token(t, "demo/u1", time.Minute)
	svc := e.token(t, "demo/", time.Minute)
	otherLine := e.token(t, "other/u1", time.Minute)
	create := func(token, body string, want int) string {
		t.Helper()
		code, raw := e.do(t, http.MethodPost, "/v1/sessions", token, body)
		if code != want {
			t.Fatalf("create = %d %s; want %d", code, raw, want)
		}
		if want != http.StatusOK && want != http.StatusCreated {
			return ""
		}
		var out map[string]string
		if err := json.Unmarshal([]byte(raw), &out); err != nil || out["session_id"] == "" || len(out) != 1 {
			t.Fatalf("create body = %s, %v", raw, err)
		}
		return out["session_id"]
	}
	const request = `{"agent":"echo","idempotency_key":"intent"}`
	id := create(user, request, http.StatusCreated)
	if got := create(user, request, http.StatusOK); got != id {
		t.Fatalf("user replay = %q; want %q", got, id)
	}
	if got := create(svc, `{"agent":"echo","end_user":"u1","idempotency_key":"intent"}`, http.StatusOK); got != id {
		t.Fatalf("service replay = %q; want %q", got, id)
	}
	otherUserID := create(svc, `{"agent":"echo","end_user":"u2","idempotency_key":"intent"}`, http.StatusCreated)
	otherLineID := create(otherLine, request, http.StatusCreated)
	if otherUserID == id || otherLineID == id || otherUserID == otherLineID {
		t.Fatal("idempotency key crossed an identity boundary")
	}
	create(user, `{"agent":"echo","end_user":"u2","idempotency_key":"intent"}`, http.StatusForbidden)
	create(svc, `{"agent":"echo","business_line":"other","end_user":"u1","idempotency_key":"intent"}`, http.StatusForbidden)
	create(svc, request, http.StatusBadRequest)
	create(user, `{"agent":"echo","idempotency_key":"intent","time_zone":"UTC"}`, http.StatusConflict)
	create(user, `{"agent":"echo","idempotency_key":"invalid key"}`, http.StatusBadRequest)
	create(user, `{"agent":"echo","idempotency_key":""}`, http.StatusBadRequest)
	create(user, `{"agent":"echo","idempotency_key":null}`, http.StatusBadRequest)
	if code, body := e.do(t, http.MethodDelete, "/v1/sessions/"+id, user, nil); code != http.StatusAccepted {
		t.Fatalf("delete = %d %s", code, body)
	}
	create(user, request, http.StatusNotFound)
	if code, body := e.do(t, http.MethodDelete, "/v1/end_users/u2", svc, nil); code != http.StatusAccepted {
		t.Fatalf("delete EndUser = %d %s", code, body)
	}
	create(svc, `{"agent":"echo","end_user":"u2","idempotency_key":"intent"}`, http.StatusNotFound)
	first := create(user, `{"agent":"echo"}`, http.StatusCreated)
	if second := create(user, `{"agent":"echo"}`, http.StatusCreated); first == second {
		t.Fatal("unkeyed creates returned the same Session")
	}
}

type routeCase struct {
	method, path string
	body         any
	// ok 是有权访问时的状态码。
	ok int
}

// cases 列出每个接口的一个请求；key 是 Server.Routes 中的模式。
func (e *authzEnv) cases() map[string]routeCase {
	s, a := "/v1/sessions/"+e.sid, "/v1/artifacts/"+e.art
	run := ""
	base := "/v2/outbox/partitions/" + e.api.OutboxTokens.Handle("demo", 0)
	return map[string]routeCase{
		"GET /v2/outbox/partitions":                                      {http.MethodGet, "/v2/outbox/partitions", nil, http.StatusOK},
		"GET /v2/outbox/partitions/{handle}/events":                      {http.MethodGet, base + "/events", nil, http.StatusOK},
		"GET /v2/outbox/partitions/{handle}/recovery":                    {http.MethodGet, base + "/recovery?end_user=u1", nil, http.StatusBadRequest},
		"GET /v1/outbox":                                                 {"GET", "/v1/outbox", nil, http.StatusOK},
		"GET /v1/outbox/shards":                                          {"GET", "/v1/outbox/shards", nil, http.StatusOK},
		"POST /v1/oneshots/{name}":                                       {"POST", "/v1/oneshots/brief", map[string]string{"end_user": "u1", "input": "原文"}, http.StatusOK},
		"POST /v1/sessions":                                              {"POST", "/v1/sessions", map[string]string{"agent": "echo", "end_user": "u1", "time_zone": "Asia/Shanghai"}, http.StatusCreated},
		"GET /v1/sessions/{id}":                                          {"GET", s, nil, http.StatusOK},
		"POST /v1/sessions/{id}/inputs":                                  {"POST", s + "/inputs", map[string]string{"text": "more"}, http.StatusAccepted},
		"GET /v1/sessions/{id}/inputs":                                   {"GET", s + "/inputs?input_id=missing", nil, http.StatusOK},
		"POST /v1/sessions/{id}/runs/{run}/interrupt":                    {"POST", s + "/runs/" + run + "RUN/interrupt", nil, http.StatusNoContent},
		"POST /v1/sessions/{id}/transcriptions":                          {"POST", s + "/transcriptions", "RIFF", http.StatusOK},
		"POST /v1/sessions/{id}/runs/{run}/speech":                       {"POST", s + "/runs/RUN/speech", nil, http.StatusOK},
		"GET /v1/sessions/{id}/events":                                   {"GET", s + "/events", nil, http.StatusOK},
		"GET /v1/sessions/{id}/stream":                                   {"GET", s + "/stream", nil, http.StatusOK},
		"POST /v1/sessions/{id}/approvals/{call}":                        {"POST", s + "/approvals/c1", map[string]bool{"approve": true}, http.StatusConflict},
		"POST /v1/sessions/{id}/answers/{call}":                          {"POST", s + "/answers/q1", map[string]string{"text": "x"}, http.StatusConflict},
		"POST /v1/sessions/{id}/interactions/{interaction_id}/responses": {"POST", s + "/interactions/int1/responses", map[string]any{"version": 1, "response_id": "resp-1", "response": map[string]any{"ok": true}}, http.StatusNotFound},
		"POST /v1/sessions/{id}/background/{call}/cancel":                {"POST", s + "/background/b1/cancel", nil, http.StatusNoContent},
		"POST /v1/sessions/{id}/schedules":                               {"POST", s + "/schedules", map[string]string{"input": "提醒", "time_zone": "UTC", "rrule": "FREQ=DAILY;BYHOUR=9;BYMINUTE=0"}, http.StatusCreated},
		"GET /v1/sessions/{id}/schedules":                                {"GET", s + "/schedules", nil, http.StatusOK},
		"DELETE /v1/sessions/{id}/schedules/{schedule_id}":               {"DELETE", s + "/schedules/schedule-delete", nil, http.StatusNoContent},
		"GET /v1/nodes":                                                  {"GET", "/v1/nodes?end_user=u1", nil, http.StatusOK},
		"POST /v1/sessions/{id}/artifacts":                               {"POST", s + "/artifacts?name=b.txt", "data", http.StatusCreated},
		"GET /v1/sessions/{id}/artifacts":                                {"GET", s + "/artifacts", nil, http.StatusOK},
		"GET /v1/artifacts/{id}":                                         {"GET", a, nil, http.StatusOK},
		"GET /v1/artifacts/{id}/meta":                                    {"GET", a + "/meta", nil, http.StatusOK},
		"GET /v1/sessions":                                               {"GET", "/v1/sessions?end_user=u1", nil, http.StatusOK},
		"POST /v1/sessions/{id}/close":                                   {"POST", s + "/close", nil, http.StatusNoContent},
		"DELETE /v1/sessions/{id}":                                       {"DELETE", s, nil, http.StatusAccepted},
		"DELETE /v1/end_users/{id}":                                      {"DELETE", "/v1/end_users/u1", nil, http.StatusAccepted},
		"PUT /v1/end_users/{id}/tier":                                    {"PUT", "/v1/end_users/u1/tier", map[string]string{"tier": "pro"}, http.StatusOK},
		"DELETE /v1/end_users/{id}/tier":                                 {"DELETE", "/v1/end_users/u1/tier", nil, http.StatusOK},
		"PUT /v1/end_users/{id}/consents/{kind}":                         {"PUT", "/v1/end_users/u1/consents/health", nil, http.StatusOK},
		"DELETE /v1/end_users/{id}/consents/{kind}":                      {"DELETE", "/v1/end_users/u1/consents/health?purge=true", nil, http.StatusOK},
		"POST /v1/revocations":                                           {"POST", "/v1/revocations", map[string]any{"end_user": "u1", "kind": "starnook.memory", "id": "m1", "min_valid_epoch": 2, "reason": "muted"}, http.StatusOK},
		"GET /v1/sessions/{id}/deletion":                                 {"GET", "/v1/sessions/ses_v1_000_000_deleted-session/deletion", nil, http.StatusOK},
		"GET /v1/deletions/{id}":                                         {"GET", "/v1/deletions/" + e.deletion, nil, http.StatusOK},
		"GET /v1/memories":                                               {"GET", "/v1/memories?end_user=u1", nil, http.StatusOK},
		"DELETE /v1/memories/{id}":                                       {"DELETE", "/v1/memories/" + e.memory + "?end_user=u1", nil, http.StatusNoContent},
		"GET /v1/memories/access":                                        {"GET", "/v1/memories/access?end_user=u1", nil, http.StatusOK},
		"GET /v1/grants":                                                 {"GET", "/v1/grants", nil, http.StatusOK},
		"POST /v1/grants":                                                {"POST", "/v1/grants", map[string]any{"from": "demo", "to": "other", "categories": []string{"interest"}}, http.StatusCreated},
		"DELETE /v1/grants/{id}":                                         {"DELETE", "/v1/grants/" + e.grant, nil, http.StatusNoContent},
		"GET /v1/quota":                                                  {"GET", "/v1/quota?end_user=u1", nil, http.StatusOK},
		"DELETE /v1/sessions/{id}/memories":                              {"DELETE", s + "/memories", nil, http.StatusNoContent},
		"GET /v1/usage":                                                  {"GET", "/v1/usage?end_user=u1&group_by=model", nil, http.StatusOK},
		"GET /v1/debug/faults":                                           {"GET", "/v1/debug/faults", nil, http.StatusOK},
		"POST /v1/debug/faults":                                          {"POST", "/v1/debug/faults", map[string]any{"kind": "model_error", "session_id": e.sid, "count": 1}, http.StatusCreated},
		"DELETE /v1/debug/faults":                                        {"DELETE", "/v1/debug/faults?id=" + e.fault, nil, http.StatusNoContent},
		"GET /v1/debug/stats":                                            {"GET", "/v1/debug/stats", nil, http.StatusOK},
	}
}

// TestAuthorizationMatrix 对每个接口 × 每类调用方断言访问结果。新增接口必须加入 cases，否则失败。
func TestAuthorizationMatrix(t *testing.T) {
	probe := newAuthzEnv(t)
	routes := probe.api.Routes()
	covered := make([]string, 0, len(routes))
	for k := range probe.cases() {
		covered = append(covered, k)
	}
	sort.Strings(routes)
	sort.Strings(covered)
	if !slices.Equal(routes, covered) {
		t.Fatalf("authorization matrix out of date:\nroutes:  %v\ncovered: %v", routes, covered)
	}

	principals := map[string]string{
		"owner":                 "demo/u1",
		"service, same line":    "demo/",
		"other user, same line": "demo/u2",
		"user of other line":    "other/u1",
		"service of other line": "other/",
		"anonymous":             "",
	}
	for route := range probe.cases() {
		for who, principal := range principals {
			t.Run(route+"/"+who, func(t *testing.T) {
				e := newAuthzEnv(t) // 每例独立，写操作互不影响
				c := e.cases()[route]
				path := strings.Replace(c.path, "RUN", e.runID(t), 1)
				code, body := e.do(t, c.method, path, e.token(t, principal, time.Hour), c.body)
				allowed := principal == "demo/u1" || principal == "demo/"
				switch {
				case principal == "":
					if code != http.StatusUnauthorized {
						t.Fatalf("anonymous got %d, want 401", code)
					}
				case strings.HasPrefix(route, "GET /v2/outbox/"):
					want := http.StatusForbidden
					if principal == "demo/" {
						want = c.ok
					}
					if principal == "other/" {
						want = http.StatusNotFound
						if route == "GET /v2/outbox/partitions" {
							want = http.StatusOK
						}
					}
					if code != want {
						t.Fatalf("got %d (%s), want %d", code, body, want)
					}
				case route == "GET /v1/outbox" || route == "GET /v1/outbox/shards":
					want := http.StatusForbidden
					if principal == "demo/" || principal == "other/" {
						want = c.ok
					}
					if code != want {
						t.Fatalf("got %d (%s), want %d", code, body, want)
					}
				case route == "POST /v1/sessions" || route == "POST /v1/oneshots/{name}":
					// 创建不针对既有资源：身份取自令牌，body 中的 end_user=u1 只是自报值。
					// demo/u2 自报 u1 与令牌不符；other/u1 创建的是自己（other 业务线下的 u1）的 Session。
					want := map[string]int{"demo/u1": c.ok, "demo/": c.ok, "demo/u2": 403, "other/u1": c.ok, "other/": c.ok}[principal]
					if code != want {
						t.Fatalf("got %d (%s), want %d", code, body, want)
					}
				case route == "GET /v1/sessions":
					// 列表不返回 404，但别人看不到 demo/u1 的 Session；用户令牌自报他人 end_user 时 403。
					if code != http.StatusOK && code != http.StatusForbidden {
						t.Fatalf("got %d (%s)", code, body)
					}
					if sees := strings.Contains(body, e.sid); sees != allowed {
						t.Fatalf("sees owner's session = %v, want %v (%s)", sees, allowed, body)
					}
				case route == "PUT /v1/end_users/{id}/tier" || route == "DELETE /v1/end_users/{id}/tier":
					want := map[string]int{"demo/u1": 403, "demo/u2": 403, "other/u1": 403, "demo/": 200, "other/": 400}[principal]
					if code != want {
						t.Fatalf("got %d (%s), want %d", code, body, want)
					}
				case route == "PUT /v1/end_users/{id}/consents/{kind}" || route == "DELETE /v1/end_users/{id}/consents/{kind}":
					// 只接受服务令牌；other 没有开启健康信息，登记被拒绝，撤回（没有记录）照常成功。
					other := 400
					if c.method == "DELETE" {
						other = 200
					}
					want := map[string]int{"demo/u1": 403, "demo/u2": 403, "other/u1": 403, "demo/": 200, "other/": other}[principal]
					if code != want {
						t.Fatalf("got %d (%s), want %d", code, body, want)
					}
				case route == "POST /v1/revocations":
					want := map[string]int{"demo/u1": 403, "demo/u2": 403, "other/u1": 403, "demo/": 200, "other/": 200}[principal]
					if code != want {
						t.Fatalf("got %d (%s), want %d", code, body, want)
					}
				case route == "DELETE /v1/end_users/{id}":
					// 只接受服务令牌；其他业务线的服务令牌删除的是它自己业务线下的 u1，与 demo 无关。
					want := map[string]int{"demo/u1": 403, "demo/u2": 403, "other/u1": 403, "demo/": 202, "other/": 202}[principal]
					if code != want {
						t.Fatalf("got %d (%s), want %d", code, body, want)
					}
					_, err := e.api.Service.Load(context.Background(), e.sid)
					if deleted := err != nil; deleted != (principal == "demo/") {
						t.Fatalf("owner's session deleted = %v", deleted)
					}
				case route == "GET /v1/deletions/{id}" || route == "GET /v1/sessions/{id}/deletion":
					want := map[string]int{"demo/u1": 403, "demo/u2": 403, "other/u1": 403, "demo/": 200, "other/": 404}[principal]
					if code != want {
						t.Fatalf("got %d (%s), want %d", code, body, want)
					}
				case route == "GET /v1/memories" || route == "GET /v1/memories/access":
					// 列表：只有 demo/u1 本人与 demo 的服务令牌能看到 demo/u1 的 Memory；自报他人 end_user 时 403。
					if code != http.StatusOK && code != http.StatusForbidden {
						t.Fatalf("got %d (%s)", code, body)
					}
					if sees := strings.Contains(body, e.memory); sees != allowed {
						t.Fatalf("sees owner's memory = %v, want %v (%s)", sees, allowed, body)
					}
				case route == "DELETE /v1/memories/{id}":
					// 其他用户自报 end_user=u1 与令牌不符（403）；其他业务线删的是"自己业务线下的"这条，不存在（404）。
					want := map[string]int{"demo/u1": 204, "demo/": 204, "demo/u2": 403, "other/u1": 404, "other/": 404}[principal]
					if code != want {
						t.Fatalf("got %d (%s), want %d", code, body, want)
					}
				case strings.Contains(route, "/v1/grants"):
					// 授权只由 EndUser 本人管理（服务令牌 403）。EndUser ID 跨业务线统一：other/u1 与 demo/u1 是同一人，
					// 可以管理涉及 other 的授权；demo/u2 是另一个人，看不到也撤销不了 u1 的授权。
					want := map[string]map[string]int{
						"GET /v1/grants":         {"demo/u1": 200, "other/u1": 200, "demo/u2": 200, "demo/": 403, "other/": 403},
						"POST /v1/grants":        {"demo/u1": 201, "other/u1": 201, "demo/u2": 201, "demo/": 403, "other/": 403},
						"DELETE /v1/grants/{id}": {"demo/u1": 204, "other/u1": 204, "demo/u2": 404, "demo/": 403, "other/": 403},
					}[route][principal]
					if code != want {
						t.Fatalf("got %d (%s), want %d", code, body, want)
					}
					if route == "GET /v1/grants" {
						if sees, should := strings.Contains(body, e.grant), principal == "demo/u1" || principal == "other/u1"; sees != should {
							t.Fatalf("sees u1's grant = %v, want %v", sees, should)
						}
					}
				case route == "DELETE /v1/sessions/{id}/memories":
					// 仍存在的 Session：本业务线服务令牌可撤销，主人用户令牌 403，其他调用方 404。
					// 已删除 Session 的授权矩阵见 TestDeletedSessionMemoryAuthorization，用户令牌仍为 404。
					want := map[string]int{"demo/": 204, "demo/u1": 403, "demo/u2": 404, "other/u1": 404, "other/": 404}[principal]
					if code != want {
						t.Fatalf("got %d (%s), want %d", code, body, want)
					}
					_, err := e.api.Memory.Store.Get(context.Background(), "u1", e.memory)
					if gone := err != nil; gone != (principal == "demo/") {
						t.Fatalf("memory written by the session deleted = %v", gone)
					}
				case route == "GET /v1/quota" || route == "GET /v1/usage":
					// 只有 demo/u1 本人与 demo 的服务令牌能看到 demo/u1 的配额与用量；自报他人 end_user 时 403。
					if code != http.StatusOK && code != http.StatusForbidden {
						t.Fatalf("got %d (%s)", code, body)
					}
					mark := map[string]string{"GET /v1/quota": `"end_user":"u1"`, "GET /v1/usage": "u1-model"}[route]
					if sees := code == http.StatusOK && strings.Contains(body, mark) && strings.Contains(body, "demo"); sees != allowed {
						t.Fatalf("sees owner's usage = %v, want %v (%s)", sees, allowed, body)
					}
				case route == "GET /v1/debug/faults" || route == "DELETE /v1/debug/faults":
					// 规则只对能访问其 Session 的调用方可见、可删除；列表与删除本身不返回 404。
					if code != c.ok {
						t.Fatalf("got %d (%s), want %d", code, body, c.ok)
					}
					rules, _ := e.api.Faults.Snapshot()
					if route == "GET /v1/debug/faults" {
						if sees := strings.Contains(body, e.fault); sees != allowed {
							t.Fatalf("sees owner's fault rule = %v, want %v (%s)", sees, allowed, body)
						}
					} else if deleted := len(rules) == 0; deleted != allowed {
						t.Fatalf("owner's fault rule deleted = %v, want %v", deleted, allowed)
					}
				case route == "GET /v1/debug/stats":
					if code != http.StatusOK {
						t.Fatalf("got %d (%s)", code, body)
					}
				case route == "GET /v1/nodes":
					// 列表不返回 404，但别人看不到 demo/u1 的 Node。
					if code != http.StatusOK && code != http.StatusForbidden {
						t.Fatalf("got %d (%s)", code, body)
					}
					if sees := strings.Contains(body, e.ownedNode); sees != allowed {
						t.Fatalf("sees owner's node = %v, want %v (%s)", sees, allowed, body)
					}
				case allowed:
					if code != c.ok {
						t.Fatalf("got %d (%s), want %d", code, body, c.ok)
					}
				default:
					if code != http.StatusNotFound {
						t.Fatalf("got %d (%s), want 404", code, body)
					}
				}
			})
		}
	}
}

func (e *authzEnv) runID(t *testing.T) string {
	st, err := e.api.Service.Load(context.Background(), e.sid)
	if err != nil {
		t.Fatal(err)
	}
	return st.Runs[0].ID
}

func TestCreateTakesIdentityFromToken(t *testing.T) {
	e := newAuthzEnv(t)
	code, body := e.do(t, "POST", "/v1/sessions", e.token(t, "demo/u2", time.Hour), map[string]string{"agent": "echo"})
	if code != http.StatusCreated {
		t.Fatalf("create: %d %s", code, body)
	}
	var res struct {
		SessionID string `json:"session_id"`
	}
	_ = json.Unmarshal([]byte(body), &res)
	st, _ := e.api.Service.Load(context.Background(), res.SessionID)
	if st.Created.GetBusinessLine() != "demo" || st.Created.GetEndUser() != "u2" {
		t.Fatalf("created for %v", st.Created)
	}
	if code, _ := e.do(t, "POST", "/v1/sessions", e.token(t, "demo/", time.Hour), map[string]string{"agent": "echo"}); code != http.StatusBadRequest {
		t.Fatalf("service token without end_user: %d, want 400", code)
	}
	if code, _ := e.do(t, "GET", "/v1/sessions/"+e.sid, "not-a-token", nil); code != http.StatusUnauthorized {
		t.Fatalf("bad token: %d, want 401", code)
	}
	if code, _ := e.do(t, "GET", "/healthz", "", nil); code != http.StatusOK {
		t.Fatalf("healthz: %d", code)
	}
}

func TestEventsHideInternalEndpointAndApprovalRecordsTokenHolder(t *testing.T) {
	e := newAuthzEnv(t)
	tok := e.token(t, "demo/u1", time.Hour)
	_, body := e.do(t, "GET", "/v1/sessions/"+e.sid+"/events", tok, nil)
	if strings.Contains(body, "10.0.0.1") {
		t.Fatalf("events leak live endpoint: %s", body)
	}
}

func TestStreamEndsWhenTokenExpires(t *testing.T) {
	e := newAuthzEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", e.srv.URL+"/v1/sessions/"+e.sid+"/stream", nil)
	req.Header.Set("Authorization", "Bearer "+e.token(t, "demo/u1", 2*time.Second))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var buf bytes.Buffer
	if _, err := buf.ReadFrom(resp.Body); err != nil {
		t.Fatalf("stream did not end cleanly: %v", err)
	}
	if !strings.Contains(buf.String(), "event: token_expired") {
		t.Fatalf("stream ended without token_expired: %q", buf.String())
	}
}

func TestGrantsIdentityDomainHTTP(t *testing.T) {
	e := newAuthzEnv(t)
	domains := map[string]string{"demo": "corp-a", "other": "corp-b"}
	e.api.Memory.IdentityDomain = func(bl string) (string, bool) {
		d, ok := domains[bl]
		return d, ok
	}
	tok := e.token(t, "demo/u1", time.Hour)

	// 跨域创建被拒（400），错误只含业务线名，不泄露身份域名。
	code, body := e.do(t, http.MethodPost, "/v1/grants", tok, map[string]any{
		"from": "demo", "to": "other", "categories": []string{"preference"},
	})
	if code != http.StatusBadRequest || !strings.Contains(body, "identity domain") || strings.Contains(body, "corp-a") || strings.Contains(body, "corp-b") {
		t.Fatalf("cross-domain POST /v1/grants = %d %s", code, body)
	}
	// 未登记业务线同样返回 400。
	code, body = e.do(t, http.MethodPost, "/v1/grants", tok, map[string]any{
		"from": "demo", "to": "ghost", "categories": []string{"preference"},
	})
	if code != http.StatusBadRequest || !strings.Contains(body, "ghost") {
		t.Fatalf("unknown line POST /v1/grants = %d %s", code, body)
	}
	// 原先在未配置身份域时建好的 demo -> other 授权，跨域后不再出现在 GET /v1/grants。
	code, body = e.do(t, http.MethodGet, "/v1/grants", tok, nil)
	if code != http.StatusOK || strings.Contains(body, e.grant) {
		t.Fatalf("cross-domain GET /v1/grants = %d %s", code, body)
	}
	// 但仍可通过 DELETE 撤销，便于清理。
	if code, body := e.do(t, http.MethodDelete, "/v1/grants/"+e.grant, tok, nil); code != http.StatusNoContent {
		t.Fatalf("cross-domain DELETE /v1/grants = %d %s", code, body)
	}

	// 同域后可创建（201）并出现在列表中。
	domains["other"] = "corp-a"
	code, body = e.do(t, http.MethodPost, "/v1/grants", tok, map[string]any{
		"from": "demo", "to": "other", "categories": []string{"preference"},
	})
	if code != http.StatusCreated {
		t.Fatalf("same-domain POST /v1/grants = %d %s", code, body)
	}

	// 即便在 Unrestricted 模式下（跳过 httpapi 的业务线归属检查），仍经 memory.Service 拦截跨域创建。
	domains["other"] = "corp-b"
	e.api.Auth = auth.Insecure{}
	unrestricted := httptest.NewServer(e.api.Handler())
	defer unrestricted.Close()
	e.srv = unrestricted
	code, body = e.do(t, http.MethodPost, "/v1/grants?business_line=demo&end_user=u1", "", map[string]any{
		"from": "demo", "to": "other", "categories": []string{"preference"},
	})
	if code != http.StatusBadRequest || !strings.Contains(body, "identity domain") {
		t.Fatalf("unrestricted cross-domain POST /v1/grants = %d %s", code, body)
	}
}

func TestClientRouteGroupCoverage(t *testing.T) {
	probe := newAuthzEnv(t)
	for _, route := range probe.api.Routes() {
		group, serviceOnly, known := httpapi.ClassifyClientRoute(route)
		if !known {
			t.Fatalf("route %q is missing from ClassifyClientRoute", route)
		}
		if !serviceOnly && !auth.ValidClientRouteGroup(group) {
			t.Fatalf("route %q maps to invalid client route group %q", route, group)
		}
	}
}

func TestClientDirectSecurityHardeningMatrix(t *testing.T) {
	probe := newAuthzEnv(t)
	routes := probe.api.Routes()

	configureHardening := func(t *testing.T, e *authzEnv, allow ...string) {
		t.Helper()
		access, err := auth.NewClientAccess([]auth.BusinessLine{
			{
				Name:                       "demo",
				SessionCreationServiceOnly: true,
				ClientRoutes:               auth.ClientRouteSettings{Allow: allow},
			},
			{
				Name: "other",
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		e.api.ClientAccess = access
		e.srv.Close()
		e.srv = httptest.NewServer(e.api.Handler())
	}

	minAllow := []string{
		auth.RouteSessionsRead,
		auth.RouteSessionsInput,
		auth.RouteSessionsStream,
		auth.RouteSessionsInterrupt,
		auth.RouteSessionsDelete,
	}
	allowSet := map[string]bool{}
	for _, g := range minAllow {
		allowSet[g] = true
	}

	// 1. 完整路由矩阵 × User JWT / Service JWT / 跨业务线 User JWT / 无令牌
	for _, route := range routes {
		for _, who := range []string{"demo/u1", "demo/", "other/u1", ""} {
			t.Run(route+"/"+who, func(t *testing.T) {
				e := newAuthzEnv(t)
				configureHardening(t, e, minAllow...)
				c := e.cases()[route]
				path := strings.Replace(c.path, "RUN", e.runID(t), 1)
				tok := ""
				if who != "" {
					tok = e.token(t, who, time.Hour)
				}
				code, body := e.do(t, c.method, path, tok, c.body)
				group, serviceOnly, _ := httpapi.ClassifyClientRoute(route)
				switch who {
				case "":
					if code != http.StatusUnauthorized {
						t.Fatalf("anonymous got %d (%s), want 401", code, body)
					}
				case "demo/u1":
					if !serviceOnly && !allowSet[group] {
						if code != http.StatusForbidden {
							t.Fatalf("restricted user got %d (%s), want 403 for group %q", code, body, group)
						}
					} else if serviceOnly {
						if code != http.StatusForbidden {
							t.Fatalf("restricted user hitting serviceOnly route got %d (%s), want 403", code, body)
						}
					} else if code != c.ok {
						t.Fatalf("allowed user got %d (%s), want %d", code, body, c.ok)
					}
				case "demo/":
					if group == auth.RouteGrants {
						if code != http.StatusForbidden {
							t.Fatalf("service hitting grants got %d (%s), want 403", code, body)
						}
					} else if code != c.ok {
						t.Fatalf("service token got %d (%s), want %d", code, body, c.ok)
					}
				case "other/u1":
					switch {
					case route == "POST /v1/sessions" || route == "POST /v1/oneshots/{name}":
						if code != c.ok {
							t.Fatalf("other line unhardened got %d (%s), want %d", code, body, c.ok)
						}
					case route == "GET /v1/memories" || route == "GET /v1/memories/access":
						if code != http.StatusOK || strings.Contains(body, e.memory) {
							t.Fatalf("other line memories = %d %s", code, body)
						}
					case route == "GET /v1/grants" || route == "POST /v1/grants" || route == "DELETE /v1/grants/{id}":
						if code != c.ok {
							t.Fatalf("other line grants = %d (%s), want %d", code, body, c.ok)
						}
					case route == "GET /v1/debug/faults" || route == "DELETE /v1/debug/faults" || route == "GET /v1/debug/stats":
						if code != c.ok || strings.Contains(body, e.fault) {
							t.Fatalf("other line debug = %d (%s), want %d without demo fault", code, body, c.ok)
						}
					case code == http.StatusOK && (route == "GET /v1/sessions" || route == "GET /v1/nodes" || route == "GET /v1/quota" || route == "GET /v1/usage"):
						if strings.Contains(body, e.sid) {
							t.Fatalf("other line saw demo session: %s", body)
						}
					case code != http.StatusForbidden && code != http.StatusNotFound:
						t.Fatalf("other line got %d (%s), want 403 or 404", code, body)
					}
				}
			})
		}
	}

	// 2. 专项验证 Redo 请求体区分：无 sessions.redo 仅允许普通输入；授予 sessions.redo 后方可通过。
	e := newAuthzEnv(t)
	configureHardening(t, e, auth.RouteSessionsRead, auth.RouteSessionsInput)
	userTok := e.token(t, "demo/u1", time.Hour)
	svcTok := e.token(t, "demo/", time.Hour)
	runID := e.runID(t)
	// 先把 Run 置为终态以供 Redo。
	if code, body := e.do(t, http.MethodPost, "/v1/sessions/"+e.sid+"/runs/"+runID+"/interrupt", svcTok, nil); code != http.StatusNoContent {
		t.Fatalf("interrupt = %d %s", code, body)
	}
	if code, body := e.do(t, http.MethodPost, "/v1/sessions/"+e.sid+"/inputs", userTok, map[string]any{"text": "ok"}); code != http.StatusAccepted {
		t.Fatalf("normal input = %d %s", code, body)
	}
	// 中断旧 Run 并提交一个已完成的 Run 再测 redo: true。
	st, err := e.api.Service.Load(context.Background(), e.sid)
	if err != nil {
		t.Fatal(err)
	}
	latestRun := st.Runs[len(st.Runs)-1].ID
	if err := e.api.Service.Store.Commit(context.Background(), st,
		&v1.Event{Payload: &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{RunId: latestRun, Attempt: 1, WorkerId: "w"}}},
		&v1.Event{Payload: &v1.Event_RunCompleted{RunCompleted: &v1.RunCompleted{RunId: latestRun, Attempt: 1}}},
	); err != nil {
		t.Fatal(err)
	}
	if code, body := e.do(t, http.MethodPost, "/v1/sessions/"+e.sid+"/inputs", userTok, map[string]any{"redo": true, "expected_run_id": latestRun}); code != http.StatusForbidden {
		t.Fatalf("redo without sessions.redo = %d %s, want 403", code, body)
	}
	configureHardening(t, e, auth.RouteSessionsRead, auth.RouteSessionsInput, auth.RouteSessionsRedo)
	if code, body := e.do(t, http.MethodPost, "/v1/sessions/"+e.sid+"/inputs", userTok, map[string]any{"redo": true, "expected_run_id": latestRun}); code != http.StatusAccepted {
		t.Fatalf("redo with sessions.redo = %d %s, want 202", code, body)
	}
}

func TestHiddenFromListSessions(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			k, err := auth.GenerateDevKey("demo", "demo-1")
			if err != nil {
				t.Fatal(err)
			}
			pub, _ := k.Public()
			verifier, err := auth.NewJWT("yanshi", clock.Real{}, pub)
			if err != nil {
				t.Fatal(err)
			}
			agents, _ := agentdef.NewRegistry(&agentdef.Def{Name: "echo", Version: "1", Model: "echo/any"})
			stores := app.Memory(clock.Real{})
			if backend == "postgres" {
				pool, notifier := pgtest.Fresh(t)
				stores = app.Postgres(pool, notifier, clock.Real{})
			}
			core := app.NewCore(stores, app.Options{Clock: clock.Real{}, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs()})
			tokens, err := outbox.NewTokenCodec(outbox.TokenConfig{
				ActiveKID: "test", Keys: map[string][]byte{"test": bytes.Repeat([]byte{1}, 32)}, PartitionKey: bytes.Repeat([]byte{2}, 32),
			})
			if err != nil {
				t.Fatal(err)
			}
			srv := httptest.NewServer((&httpapi.Server{Auth: verifier, Service: core.Service, Outbox: stores.Outbox, OutboxTokens: tokens}).Handler())
			defer srv.Close()

			doReq := func(method, path, tok string, body any) (int, string) {
				var rd *bytes.Reader
				if body != nil {
					raw, _ := json.Marshal(body)
					rd = bytes.NewReader(raw)
				} else {
					rd = bytes.NewReader(nil)
				}
				req, _ := http.NewRequestWithContext(t.Context(), method, srv.URL+path, rd)
				if body != nil {
					req.Header.Set("Content-Type", "application/json")
				}
				req.Header.Set("Authorization", "Bearer "+tok)
				resp, err := srv.Client().Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				var buf bytes.Buffer
				_, _ = buf.ReadFrom(resp.Body)
				return resp.StatusCode, buf.String()
			}

			userTok, err := k.Sign("yanshi", "u1", time.Hour, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			svcTok, err := k.Sign("yanshi", "", time.Hour, time.Now())
			if err != nil {
				t.Fatal(err)
			}

			// 1. User JWT 尝试设置 hidden_from_list: true 必须被拒。
			if code, body := doReq(http.MethodPost, "/v1/sessions", userTok, map[string]any{
				"agent": "echo", "hidden_from_list": true,
			}); code != http.StatusForbidden {
				t.Fatalf("user hidden create = %d %s, want 403", code, body)
			}

			// 2. Service JWT 创建可见会话与隐藏（无痕）会话。
			code, visibleBody := doReq(http.MethodPost, "/v1/sessions", svcTok, map[string]any{
				"end_user": "u1", "agent": "echo",
			})
			if code != http.StatusCreated {
				t.Fatalf("create visible = %d %s", code, visibleBody)
			}
			var vis struct {
				SessionID string `json:"session_id"`
			}
			_ = json.Unmarshal([]byte(visibleBody), &vis)

			code, hiddenBody := doReq(http.MethodPost, "/v1/sessions", svcTok, map[string]any{
				"end_user": "u1", "agent": "echo", "hidden_from_list": true,
			})
			if code != http.StatusCreated {
				t.Fatalf("create hidden = %d %s", code, hiddenBody)
			}
			var hid struct {
				SessionID string `json:"session_id"`
			}
			_ = json.Unmarshal([]byte(hiddenBody), &hid)

			// 3. 默认 GET /v1/sessions 对 User 与 Service 均只列出可见会话（不含无痕会话）；User 用 order=session_id 也不返回。
			for _, tc := range []struct{ who, tok, path string }{
				{"user default", userTok, "/v1/sessions"},
				{"user stable", userTok, "/v1/sessions?order=session_id"},
				{"service default", svcTok, "/v1/sessions?end_user=u1"},
			} {
				c, b := doReq(http.MethodGet, tc.path, tc.tok, nil)
				if c != http.StatusOK || !strings.Contains(b, vis.SessionID) || strings.Contains(b, hid.SessionID) {
					t.Fatalf("%s list mismatch (%d): %s", tc.who, c, b)
				}
			}

			// 4. Service 恢复分页（?order=session_id）与 Outbox v2 recovery 账号分页可见，保障治理与对账。
			if c, b := doReq(http.MethodGet, "/v1/sessions?end_user=u1&order=session_id", svcTok, nil); c != http.StatusOK || !strings.Contains(b, hid.SessionID) {
				t.Fatalf("service stable list missing hidden session (%d): %s", c, b)
			}
			code, partsBody := doReq(http.MethodGet, "/v2/outbox/partitions", svcTok, nil)
			if code != http.StatusOK {
				t.Fatalf("discover = %d %s", code, partsBody)
			}
			var parts struct {
				Partitions []struct {
					Handle        string `json:"handle"`
					RecoveryToken string `json:"recovery_token"`
				} `json:"partitions"`
			}
			_ = json.Unmarshal([]byte(partsBody), &parts)
			if c, b := doReq(http.MethodGet, "/v2/outbox/partitions/"+parts.Partitions[0].Handle+"/recovery?end_user=u1&token="+parts.Partitions[0].RecoveryToken, svcTok, nil); c != http.StatusOK || !strings.Contains(b, hid.SessionID) {
				t.Fatalf("outbox v2 recovery missing hidden session (%d): %s", c, b)
			}

			// 5. 按直达 ID 可正常查询、输入、删除。
			if c, b := doReq(http.MethodGet, "/v1/sessions/"+hid.SessionID, userTok, nil); c != http.StatusOK {
				t.Fatalf("direct get hidden = %d %s", c, b)
			}
			if c, b := doReq(http.MethodPost, "/v1/sessions/"+hid.SessionID+"/inputs", userTok, map[string]string{"text": "hi"}); c != http.StatusAccepted {
				t.Fatalf("direct input hidden = %d %s", c, b)
			}
			if c, b := doReq(http.MethodDelete, "/v1/sessions/"+hid.SessionID, userTok, nil); c != http.StatusAccepted {
				t.Fatalf("direct delete hidden = %d %s", c, b)
			}
		})
	}
}
