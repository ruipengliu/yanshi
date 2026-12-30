package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/gateway/speech"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/faults"
	"github.com/ruipengliu/yanshi/internal/kernel/grant"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

type authzEnv struct {
	srv       *httptest.Server
	api       *httpapi.Server
	sid, art  string
	deletion  string
	grant     string
	execID    string
	keys      map[string]*auth.SigningKey
	ownedNode string
	fault     string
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
	targets, err := target.NewRegistry(
		&target.Target{BusinessLine: "demo", ID: "echo", Version: "1", Default: true, Decider: target.DeciderEndpoint{URL: "http://decider.test"}},
		&target.Target{BusinessLine: "other", ID: "echo", Version: "1", Default: true, Decider: target.DeciderEndpoint{URL: "http://decider.test"}},
	)
	if err != nil {
		t.Fatal(err)
	}
	clk := clock.Real{}
	uses := usage.NewMem()
	limits := usage.Limits{Monthly: 10, EndUserDaily: 1, Tiers: map[string]usage.TierLimits{"pro": {EndUserDaily: 3}}}
	if err := limits.Prepare(); err != nil {
		t.Fatal(err)
	}
	quotas := &usage.Quotas{Store: uses, Limits: map[string]usage.Limits{"demo": limits}}
	injector := &faults.Injector{}
	stores := wiring.Memory(clk)
	k := wiring.New(stores, wiring.Options{
		Clock:   clk,
		Targets: targets,
		Blobs:   artifact.NewMemBlobs(),
		Security: wiring.SecurityOptions{
			Auth:             verifier,
			SessionKeySecret: []byte("yanshi-test-session-key-secret-v1"),
			IdentityDomain:   func(string) (string, bool) { return "demo-domain", true },
			ConsentEnabled:   func(bl string, kind consent.Kind) bool { return bl == "demo" || kind != consent.Kind("health") },
		},
		Limits: wiring.LimitOptions{
			Quotas: quotas,
		},
		Observability: wiring.ObservabilityOptions{
			Live:     live.NewMemBus(),
			Injector: injector,
		},
	})
	svc := k.Service
	ctx := context.Background()

	if _, err := svc.Deletions.Mark(ctx, &lifecycle.Tombstone{SessionID: "ses_v1_000_000_deleted-session", BusinessLine: "demo", Reason: lifecycle.ReasonErasure, RequestedAt: clk.Now()}); err != nil {
		t.Fatal(err)
	}
	e.sid, err = svc.Create(ctx, service.CreateRequest{BusinessLine: "demo", EndUser: "u1", TargetID: "echo"})
	if err != nil {
		t.Fatal(err)
	}
	res, err := svc.Submit(ctx, e.sid, []*v2.ContentBlock{{Kind: &v2.ContentBlock_Text{Text: &v2.Text{Text: "hi"}}}})
	if err != nil {
		t.Fatal(err)
	}
	e.execID = res.ExecID
	st, _ := svc.Load(ctx, e.sid)
	params := []byte(`{"text":"hello"}`)
	digest, _ := jcs.ParamsSHA256(params)
	effOut, err := effect.NewKey(ids.Random(), e.sid)
	if err != nil {
		t.Fatal(err)
	}
	effCancel, err := effect.NewKey(ids.Random(), e.sid)
	if err != nil {
		t.Fatal(err)
	}
	err = k.Store.Commit(ctx, st,
		&v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: e.execID, BizVersion: "1", ExecEpoch: 1, WorkerId: "w1", LiveEndpoint: "http://10.0.0.1:7070"}}},
		&v2.Event{Payload: &v2.Event_EffectDispatched{EffectDispatched: &v2.EffectDispatched{EffectId: effOut.EffectID, AdapterId: effect.OutputAdapterID, CapabilityVersion: "1"}}},
		&v2.Event{Payload: &v2.Event_OutputDelivered{OutputDelivered: &v2.OutputDelivered{ExecId: e.execID, ProposalId: "prop_1", EffectId: effOut.EffectID, ParamsJson: params, SpeechText: "hello"}}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := k.Stores.Effects.Create(ctx, effect.Effect{
		Key: effCancel, ExecID: e.execID, AdapterID: effect.CapabilityAdapterID, CapabilityID: "cap", CapabilityVersion: "1",
		IdempotencyMode:          v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY,
		IdempotencyWindowSeconds: 60,
		ReconcileMode:            v2.ReconcileMode_RECONCILE_MODE_NONE,
		CancelMode:               v2.CancelMode_CANCEL_MODE_REQUEST,
		DispatchStage:            effect.Planned, OutcomeKnowledge: effect.Pending, CancelDisposition: effect.CancelNone,
		ParamsSHA256: digest, ProjectionSHA256: digest, Recipient: "u1", Resource: "cap://u1/1",
		ReconcileUntil: clk.Now().Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateSchedule(ctx, e.sid, service.CreateScheduleRequest{
		ScheduleID: "schedule-delete",
		Input:      []*v2.ContentBlock{{Kind: &v2.ContentBlock_Text{Text: &v2.Text{Text: "提醒"}}}},
		TimeZone:   "UTC", RRule: "FREQ=DAILY;BYHOUR=9;BYMINUTE=0", By: "service",
	}); err != nil {
		t.Fatal(err)
	}
	m, err := k.Artifacts.Put(ctx, e.sid, "a.txt", "text/plain", strings.NewReader("hello"))
	if err != nil {
		t.Fatal(err)
	}
	e.art = m.ID
	e.ownedNode = "node-u1"
	if _, _, err := k.Stores.Dir.Register(ctx, node.Info{NodeID: e.ownedNode, Scope: node.Scope{BusinessLine: "demo", EndUser: "u1"}, Label: "pc"}); err != nil {
		t.Fatal(err)
	}
	if e.deletion, err = svc.DeleteEndUser(ctx, "demo", "ghost"); err != nil {
		t.Fatal(err)
	}
	g, err := k.Grants.Create(ctx, "u1", "demo", "other", []grant.Scope{"profile"}, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	e.grant = g.ID
	_ = uses.Record(ctx, &usage.Entry{ID: "use1", BusinessLine: "demo", EndUser: "u1", Kind: usage.Model, Model: "p/u1-model", Cost: 5, At: time.Now()})
	svc.Quotas.Tiers = svc.Tiers
	rule, _ := injector.Add(faults.Rule{Kind: faults.ModelDelay, SessionID: e.sid})
	e.fault = rule.ID
	tokens, err := outbox.NewTokenCodec(outbox.TokenConfig{
		ActiveKID: "test", Keys: map[string][]byte{"test": bytes.Repeat([]byte{1}, 32)},
		PartitionKey: bytes.Repeat([]byte{2}, 32),
	})
	if err != nil {
		t.Fatal(err)
	}
	e.api = &httpapi.Server{
		Outbox:       k.Stores.Outbox,
		OutboxTokens: tokens,
		OutboxWait:   30 * time.Millisecond,
		Auth:         verifier,
		Service:      svc,
		Targets:      targets,
		Grants:       k.Grants,
		Live:         live.NewMemBus(),
		Nodes:        k.Stores.Dir,
		Artifacts:    k.Artifacts,
		Usage:        uses,
		Faults:       injector,
		Speech: &speech.Service{
			Sessions: svc,
			Gateway: &modelgw.Gateway{
				Speech: fakeSpeech{}, ASRModel: "test/asr", TTSModel: "test/tts",
				Clock: clk, Quotas: svc.Quotas, Deletions: svc.Deletions,
			},
		},
	}
	return e
}

type fakeSpeech struct{}

func (fakeSpeech) Recognize(context.Context, []byte) (string, time.Duration, error) {
	return "你好", time.Second, nil
}

func (fakeSpeech) Synthesize(context.Context, string) ([]byte, int, error) {
	return make([]byte, 320), 16000, nil
}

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
		return resp.StatusCode, ""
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
		code, raw := e.do(t, http.MethodPost, "/v2/sessions", token, body)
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
	const request = `{"target_id":"echo","idempotency_key":"intent"}`
	id := create(user, request, http.StatusCreated)
	if got := create(user, request, http.StatusOK); got != id {
		t.Fatalf("user replay = %q; want %q", got, id)
	}
	if got := create(svc, `{"target_id":"echo","end_user":"u1","idempotency_key":"intent"}`, http.StatusOK); got != id {
		t.Fatalf("service replay = %q; want %q", got, id)
	}
	otherUserID := create(svc, `{"target_id":"echo","end_user":"u2","idempotency_key":"intent"}`, http.StatusCreated)
	otherLineID := create(otherLine, request, http.StatusCreated)
	if otherUserID == id || otherLineID == id || otherUserID == otherLineID {
		t.Fatal("idempotency key crossed an identity boundary")
	}
	create(user, `{"target_id":"echo","end_user":"u2","idempotency_key":"intent"}`, http.StatusForbidden)
	create(svc, `{"target_id":"echo","business_line":"other","end_user":"u1","idempotency_key":"intent"}`, http.StatusForbidden)
	create(svc, request, http.StatusBadRequest)
	create(user, `{"target_id":"echo","idempotency_key":"intent","time_zone":"UTC"}`, http.StatusConflict)
	create(user, `{"target_id":"echo","idempotency_key":"invalid key"}`, http.StatusBadRequest)
	create(user, `{"target_id":"echo","idempotency_key":""}`, http.StatusBadRequest)
	create(user, `{"target_id":"echo","idempotency_key":null}`, http.StatusBadRequest)
	if code, body := e.do(t, http.MethodDelete, "/v2/sessions/"+id, user, nil); code != http.StatusAccepted {
		t.Fatalf("delete = %d %s", code, body)
	}
	create(user, request, http.StatusNotFound)
	if code, body := e.do(t, http.MethodDelete, "/v2/end_users/u2", svc, nil); code != http.StatusAccepted {
		t.Fatalf("delete EndUser = %d %s", code, body)
	}
	create(svc, `{"target_id":"echo","end_user":"u2","idempotency_key":"intent"}`, http.StatusNotFound)
	first := create(user, `{"target_id":"echo"}`, http.StatusCreated)
	if second := create(user, `{"target_id":"echo"}`, http.StatusCreated); first == second {
		t.Fatal("unkeyed creates returned the same Session")
	}
}

type routeCase struct {
	method, path string
	body         any
	ok           int
}

func (e *authzEnv) cases() map[string]routeCase {
	s, a := "/v2/sessions/"+e.sid, "/v2/artifacts/"+e.art
	base := "/v2/outbox/partitions/" + e.api.OutboxTokens.Handle("demo", 0)
	return map[string]routeCase{
		"GET /v2/outbox/partitions":                                      {http.MethodGet, "/v2/outbox/partitions", nil, http.StatusOK},
		"GET /v2/outbox/partitions/{handle}/events":                      {http.MethodGet, base + "/events", nil, http.StatusOK},
		"GET /v2/outbox/partitions/{handle}/recovery":                    {http.MethodGet, base + "/recovery?end_user=u1", nil, http.StatusBadRequest},
		"GET /v2/targets":                                                {http.MethodGet, "/v2/targets", nil, http.StatusOK},
		"GET /v2/grants":                                                 {http.MethodGet, "/v2/grants?end_user=u1", nil, http.StatusOK},
		"POST /v2/grants":                                                {http.MethodPost, "/v2/grants", map[string]any{"business_line": "demo", "end_user": "u1", "to_line": "other", "scopes": []string{"profile"}}, http.StatusCreated},
		"DELETE /v2/grants/{id}":                                         {http.MethodDelete, "/v2/grants/" + e.grant + "?end_user=u1", nil, http.StatusNoContent},
		"POST /v2/sessions":                                              {http.MethodPost, "/v2/sessions", map[string]string{"target_id": "echo", "end_user": "u1", "time_zone": "Asia/Shanghai"}, http.StatusCreated},
		"GET /v2/sessions":                                               {http.MethodGet, "/v2/sessions?end_user=u1", nil, http.StatusOK},
		"GET /v2/sessions/{id}":                                          {http.MethodGet, s, nil, http.StatusOK},
		"POST /v2/sessions/{id}/inputs":                                  {http.MethodPost, s + "/inputs", map[string]string{"text": "more"}, http.StatusAccepted},
		"GET /v2/sessions/{id}/inputs":                                   {http.MethodGet, s + "/inputs?input_id=missing", nil, http.StatusOK},
		"POST /v2/sessions/{id}/executions/{exec_id}/interrupt":          {http.MethodPost, s + "/executions/" + e.execID + "/interrupt", nil, http.StatusNoContent},
		"POST /v2/sessions/{id}/transcriptions":                          {http.MethodPost, s + "/transcriptions", "RIFF", http.StatusOK},
		"POST /v2/sessions/{id}/executions/{exec_id}/speech":             {http.MethodPost, s + "/executions/" + e.execID + "/speech", nil, http.StatusOK},
		"GET /v2/sessions/{id}/events":                                   {http.MethodGet, s + "/events", nil, http.StatusOK},
		"GET /v2/sessions/{id}/stream":                                   {http.MethodGet, s + "/stream", nil, http.StatusOK},
		"POST /v2/sessions/{id}/approvals/{effect_id}":                   {http.MethodPost, s + "/approvals/missing_eff", map[string]bool{"approve": true}, http.StatusConflict},
		"POST /v2/sessions/{id}/effects/{effect_id}/cancel":              {http.MethodPost, s + "/effects/missing_eff/cancel", nil, http.StatusNotFound},
		"POST /v2/sessions/{id}/interactions/{interaction_id}/responses": {http.MethodPost, s + "/interactions/int1/responses", map[string]any{"version": 1, "response_id": "resp-1", "response": map[string]any{"ok": true}}, http.StatusNotFound},
		"POST /v2/sessions/{id}/schedules":                               {http.MethodPost, s + "/schedules", map[string]string{"input": "提醒", "time_zone": "UTC", "rrule": "FREQ=DAILY;BYHOUR=9;BYMINUTE=0"}, http.StatusCreated},
		"GET /v2/sessions/{id}/schedules":                                {http.MethodGet, s + "/schedules", nil, http.StatusOK},
		"DELETE /v2/sessions/{id}/schedules/{schedule_id}":               {http.MethodDelete, s + "/schedules/schedule-delete", nil, http.StatusNoContent},
		"GET /v2/nodes":                                                  {http.MethodGet, "/v2/nodes?end_user=u1", nil, http.StatusOK},
		"POST /v2/sessions/{id}/artifacts":                               {http.MethodPost, s + "/artifacts?name=b.txt", "data", http.StatusCreated},
		"GET /v2/sessions/{id}/artifacts":                                {http.MethodGet, s + "/artifacts", nil, http.StatusOK},
		"GET /v2/artifacts/{id}":                                         {http.MethodGet, a, nil, http.StatusOK},
		"GET /v2/artifacts/{id}/meta":                                    {http.MethodGet, a + "/meta", nil, http.StatusOK},
		"POST /v2/sessions/{id}/close":                                   {http.MethodPost, s + "/close", nil, http.StatusNoContent},
		"DELETE /v2/sessions/{id}":                                       {http.MethodDelete, s, nil, http.StatusAccepted},
		"DELETE /v2/end_users/{id}":                                      {http.MethodDelete, "/v2/end_users/u1", nil, http.StatusAccepted},
		"PUT /v2/end_users/{id}/tier":                                    {http.MethodPut, "/v2/end_users/u1/tier", map[string]string{"tier": "pro"}, http.StatusOK},
		"DELETE /v2/end_users/{id}/tier":                                 {http.MethodDelete, "/v2/end_users/u1/tier", nil, http.StatusOK},
		"PUT /v2/end_users/{id}/consents/{kind}":                         {http.MethodPut, "/v2/end_users/u1/consents/health", nil, http.StatusOK},
		"DELETE /v2/end_users/{id}/consents/{kind}":                      {http.MethodDelete, "/v2/end_users/u1/consents/health", nil, http.StatusOK},
		"POST /v2/revocations":                                           {http.MethodPost, "/v2/revocations", map[string]any{"end_user": "u1", "kind": "ext.source", "id": "m1", "min_valid_epoch": 2, "reason": "muted"}, http.StatusOK},
		"GET /v2/sessions/{id}/deletion":                                 {http.MethodGet, "/v2/sessions/ses_v1_000_000_deleted-session/deletion", nil, http.StatusOK},
		"GET /v2/deletions/{id}":                                         {http.MethodGet, "/v2/deletions/" + e.deletion, nil, http.StatusOK},
		"GET /v2/quota":                                                  {http.MethodGet, "/v2/quota?end_user=u1", nil, http.StatusOK},
		"GET /v2/usage":                                                  {http.MethodGet, "/v2/usage?end_user=u1&group_by=model", nil, http.StatusOK},
		"GET /v2/debug/faults":                                           {http.MethodGet, "/v2/debug/faults", nil, http.StatusOK},
		"POST /v2/debug/faults":                                          {http.MethodPost, "/v2/debug/faults", map[string]any{"kind": "model_error", "session_id": e.sid, "count": 1}, http.StatusCreated},
		"DELETE /v2/debug/faults":                                        {http.MethodDelete, "/v2/debug/faults?id=" + e.fault, nil, http.StatusNoContent},
		"GET /v2/debug/stats":                                            {http.MethodGet, "/v2/debug/stats", nil, http.StatusOK},
	}
}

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
				e := newAuthzEnv(t)
				c := e.cases()[route]
				code, body := e.do(t, c.method, c.path, e.token(t, principal, time.Hour), c.body)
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
				case route == "GET /v2/targets":
					want := http.StatusForbidden
					if principal == "demo/" || principal == "other/" {
						want = http.StatusOK
					}
					if code != want {
						t.Fatalf("got %d (%s), want %d", code, body, want)
					}
				case route == "POST /v2/sessions":
					want := map[string]int{"demo/u1": c.ok, "demo/": c.ok, "demo/u2": 403, "other/u1": c.ok, "other/": c.ok}[principal]
					if code != want {
						t.Fatalf("got %d (%s), want %d", code, body, want)
					}
				case route == "GET /v2/sessions":
					if code != http.StatusOK && code != http.StatusForbidden {
						t.Fatalf("got %d (%s)", code, body)
					}
					if sees := strings.Contains(body, e.sid); sees != allowed {
						t.Fatalf("sees owner's session = %v, want %v (%s)", sees, allowed, body)
					}
				case strings.Contains(route, "/v2/grants"):
					want := map[string]map[string]int{
						"GET /v2/grants":         {"demo/u1": 200, "demo/": 200, "demo/u2": 403, "other/u1": 200, "other/": 200},
						"POST /v2/grants":        {"demo/u1": 201, "demo/": 201, "demo/u2": 403, "other/u1": 403, "other/": 403},
						"DELETE /v2/grants/{id}": {"demo/u1": 204, "demo/": 204, "demo/u2": 403, "other/u1": 204, "other/": 204},
					}[route][principal]
					if code != want {
						t.Fatalf("got %d (%s), want %d", code, body, want)
					}
				case route == "PUT /v2/end_users/{id}/tier" || route == "DELETE /v2/end_users/{id}/tier":
					want := map[string]int{"demo/u1": 403, "demo/u2": 403, "other/u1": 403, "demo/": 200, "other/": 400}[principal]
					if code != want {
						t.Fatalf("got %d (%s), want %d", code, body, want)
					}
				case route == "PUT /v2/end_users/{id}/consents/{kind}" || route == "DELETE /v2/end_users/{id}/consents/{kind}":
					other := 400
					if c.method == "DELETE" {
						other = 200
					}
					want := map[string]int{"demo/u1": 403, "demo/u2": 403, "other/u1": 403, "demo/": 200, "other/": other}[principal]
					if code != want {
						t.Fatalf("got %d (%s), want %d", code, body, want)
					}
				case route == "POST /v2/revocations":
					want := map[string]int{"demo/u1": 403, "demo/u2": 403, "other/u1": 403, "demo/": 200, "other/": 200}[principal]
					if code != want {
						t.Fatalf("got %d (%s), want %d", code, body, want)
					}
				case route == "DELETE /v2/end_users/{id}":
					want := map[string]int{"demo/u1": 403, "demo/u2": 403, "other/u1": 403, "demo/": 202, "other/": 202}[principal]
					if code != want {
						t.Fatalf("got %d (%s), want %d", code, body, want)
					}
					_, err := e.api.Service.Load(context.Background(), e.sid)
					if deleted := err != nil; deleted != (principal == "demo/") {
						t.Fatalf("owner's session deleted = %v", deleted)
					}
				case route == "GET /v2/deletions/{id}" || route == "GET /v2/sessions/{id}/deletion":
					want := map[string]int{"demo/u1": 403, "demo/u2": 403, "other/u1": 403, "demo/": 200, "other/": 404}[principal]
					if code != want {
						t.Fatalf("got %d (%s), want %d", code, body, want)
					}
				case route == "GET /v2/quota" || route == "GET /v2/usage":
					if code != http.StatusOK && code != http.StatusForbidden {
						t.Fatalf("got %d (%s)", code, body)
					}
					mark := map[string]string{"GET /v2/quota": `"end_user":"u1"`, "GET /v2/usage": "u1-model"}[route]
					if sees := code == http.StatusOK && strings.Contains(body, mark) && strings.Contains(body, "demo"); sees != allowed {
						t.Fatalf("sees owner's usage = %v, want %v (%s)", sees, allowed, body)
					}
				case route == "GET /v2/debug/faults" || route == "DELETE /v2/debug/faults":
					if code != c.ok {
						t.Fatalf("got %d (%s), want %d", code, body, c.ok)
					}
					rules, _ := e.api.Faults.Snapshot()
					if route == "GET /v2/debug/faults" {
						if sees := strings.Contains(body, e.fault); sees != allowed {
							t.Fatalf("sees owner's fault rule = %v, want %v (%s)", sees, allowed, body)
						}
					} else if deleted := len(rules) == 0; deleted != allowed {
						t.Fatalf("owner's fault rule deleted = %v, want %v", deleted, allowed)
					}
				case route == "GET /v2/debug/stats":
					if code != http.StatusOK {
						t.Fatalf("got %d (%s)", code, body)
					}
				case route == "GET /v2/nodes":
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

func TestCreateTakesIdentityFromToken(t *testing.T) {
	e := newAuthzEnv(t)
	code, body := e.do(t, "POST", "/v2/sessions", e.token(t, "demo/u2", time.Hour), map[string]string{"target_id": "echo"})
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
	if code, _ := e.do(t, "POST", "/v2/sessions", e.token(t, "demo/", time.Hour), map[string]string{"target_id": "echo"}); code != http.StatusBadRequest {
		t.Fatalf("service token without end_user: %d, want 400", code)
	}
	if code, _ := e.do(t, "GET", "/v2/sessions/"+e.sid, "not-a-token", nil); code != http.StatusUnauthorized {
		t.Fatalf("bad token: %d, want 401", code)
	}
	if code, _ := e.do(t, "GET", "/healthz", "", nil); code != http.StatusOK {
		t.Fatalf("healthz: %d", code)
	}
}

func TestEventsHideInternalEndpoint(t *testing.T) {
	e := newAuthzEnv(t)
	tok := e.token(t, "demo/u1", time.Hour)
	_, body := e.do(t, "GET", "/v2/sessions/"+e.sid+"/events", tok, nil)
	if strings.Contains(body, "10.0.0.1") {
		t.Fatalf("events leak live endpoint: %s", body)
	}
}

func TestStreamEndsWhenTokenExpires(t *testing.T) {
	e := newAuthzEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", e.srv.URL+"/v2/sessions/"+e.sid+"/stream", nil)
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

func TestClientDirectSecurityHardeningRedo(t *testing.T) {
	e := newAuthzEnv(t)
	access, err := auth.NewClientAccess([]auth.BusinessLine{
		{Name: "demo", SessionCreationServiceOnly: true, ClientRoutes: auth.ClientRouteSettings{Allow: []string{auth.RouteSessionsRead, auth.RouteSessionsInput}}},
		{Name: "other"},
	})
	if err != nil {
		t.Fatal(err)
	}
	e.api.ClientAccess = access
	e.srv.Close()
	e.srv = httptest.NewServer(e.api.Handler())
	userTok := e.token(t, "demo/u1", time.Hour)
	svcTok := e.token(t, "demo/", time.Hour)
	if code, body := e.do(t, http.MethodPost, "/v2/sessions", userTok, map[string]any{"target_id": "echo"}); code != http.StatusForbidden {
		t.Fatalf("user create blocked = %d %s", code, body)
	}
	if code, body := e.do(t, http.MethodPost, "/v2/sessions/"+e.sid+"/executions/"+e.execID+"/interrupt", svcTok, nil); code != http.StatusNoContent {
		t.Fatalf("interrupt = %d %s", code, body)
	}
	if code, body := e.do(t, http.MethodPost, "/v2/sessions/"+e.sid+"/inputs", userTok, map[string]any{"text": "ok"}); code != http.StatusAccepted {
		t.Fatalf("normal input = %d %s", code, body)
	}
	if code, body := e.do(t, http.MethodPost, "/v2/sessions/"+e.sid+"/inputs", userTok, map[string]any{"redo": true, "expected_exec_id": e.execID}); code != http.StatusForbidden {
		t.Fatalf("redo without sessions.redo = %d %s", code, body)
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
			targets, _ := target.NewRegistry(&target.Target{BusinessLine: "demo", ID: "echo", Version: "1", Default: true, Decider: target.DeciderEndpoint{URL: "http://decider.test"}})
			stores := wiring.Memory(clock.Real{})
			if backend == "postgres" {
				pool, notifier := pgtest.Fresh(t)
				stores = pgwiring.Postgres(pool, notifier, clock.Real{})
			}
			krn := wiring.New(stores, wiring.Options{Clock: clock.Real{}, IDs: ids.Sequential, Targets: targets, Blobs: artifact.NewMemBlobs()})
			tokens, err := outbox.NewTokenCodec(outbox.TokenConfig{
				ActiveKID: "test", Keys: map[string][]byte{"test": bytes.Repeat([]byte{1}, 32)}, PartitionKey: bytes.Repeat([]byte{2}, 32),
			})
			if err != nil {
				t.Fatal(err)
			}
			srv := httptest.NewServer((&httpapi.Server{Auth: verifier, Service: krn.Service, Outbox: stores.Outbox, OutboxTokens: tokens}).Handler())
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
			userTok, _ := k.Sign("yanshi", "u1", time.Hour, time.Now())
			svcTok, _ := k.Sign("yanshi", "", time.Hour, time.Now())

			if code, body := doReq(http.MethodPost, "/v2/sessions", userTok, map[string]any{"target_id": "echo", "hidden_from_list": true}); code != http.StatusForbidden {
				t.Fatalf("user hidden create = %d %s", code, body)
			}
			var vis, hid struct {
				SessionID string `json:"session_id"`
			}
			_, vb := doReq(http.MethodPost, "/v2/sessions", svcTok, map[string]any{"end_user": "u1", "target_id": "echo"})
			_ = json.Unmarshal([]byte(vb), &vis)
			_, hb := doReq(http.MethodPost, "/v2/sessions", svcTok, map[string]any{"end_user": "u1", "target_id": "echo", "hidden_from_list": true})
			_ = json.Unmarshal([]byte(hb), &hid)
			for _, tc := range []struct{ who, tok, path string }{
				{"user default", userTok, "/v2/sessions"},
				{"user stable", userTok, "/v2/sessions?order=session_id"},
				{"service default", svcTok, "/v2/sessions?end_user=u1"},
			} {
				c, b := doReq(http.MethodGet, tc.path, tc.tok, nil)
				if c != http.StatusOK || !strings.Contains(b, vis.SessionID) || strings.Contains(b, hid.SessionID) {
					t.Fatalf("%s list mismatch (%d): %s", tc.who, c, b)
				}
			}
			if c, b := doReq(http.MethodGet, "/v2/sessions?end_user=u1&order=session_id", svcTok, nil); c != http.StatusOK || !strings.Contains(b, hid.SessionID) {
				t.Fatalf("service stable list missing hidden session (%d): %s", c, b)
			}
		})
	}
}

// 已有 demo 的交互工作正在排队。只暂拒同一业务线的新执行，保留插话与其他业务线的容量。
func TestAdmissionHTTP(t *testing.T) {
	e := newAuthzFixture(t)
	svc := e.api.Service
	svc.MaxReadyPerClass = 1
	h := e.api.Handler()
	create := func(line string) string {
		t.Helper()
		sid, err := svc.Create(t.Context(), service.CreateRequest{BusinessLine: line, EndUser: "u2", TargetID: "echo"})
		if err != nil {
			t.Fatal(err)
		}
		return sid
	}
	submit := func(sid, principal string, want int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/sessions/"+sid+"/inputs", strings.NewReader(`{"text":"hi","input_id":"retry"}`))
		req.Header.Set("Authorization", "Bearer "+e.token(t, principal, time.Hour))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("status = %d, want %d: %s", w.Code, want, w.Body.String())
		}
		return w
	}
	other := create("demo")
	denied := submit(other, "demo/u2", http.StatusServiceUnavailable)
	var info struct{ Code string }
	if err := json.Unmarshal(denied.Body.Bytes(), &info); err != nil || info.Code != "overloaded" || !slices.Contains([]string{"1", "2"}, denied.Header().Get("Retry-After")) {
		t.Fatalf("invalid overload response: %v, %v", denied.Header(), err)
	}
	submit(e.sid, "demo/u1", http.StatusAccepted)
	submit(create("other"), "other/u2", http.StatusAccepted)
	st, err := svc.Load(t.Context(), other)
	if err != nil || st.Active() != nil {
		t.Fatalf("rejected input started: %v", err)
	}
}

type unavailableCreateBarrier struct{ lifecycle.Deletions }

func (unavailableCreateBarrier) GetEndUser(context.Context, string, string) (*lifecycle.EndUserTombstone, error) {
	return nil, errors.New("private-authority")
}

func TestKeyedCreateMasksBarrierFailure(t *testing.T) {
	env := newAuthzEnv(t)
	token := env.token(t, "demo/u1", time.Minute)
	svc := env.api.Service
	original := svc.Deletions
	svc.Deletions = unavailableCreateBarrier{original}
	const request = `{"target_id":"echo","idempotency_key":"new-key"}`
	code, body := env.do(t, http.MethodPost, "/v2/sessions", token, request)
	if code != http.StatusNotFound || strings.Contains(body, "private-") {
		t.Errorf("compensation returned status=%d, private cause leaked=%t", code, strings.Contains(body, "private-"))
	}
	svc.Deletions = original
	again, replay := env.do(t, http.MethodPost, "/v2/sessions", token, request)
	if again != http.StatusNotFound || replay != body {
		t.Errorf("retry after withdrawal returned status=%d, same public error=%t", again, replay == body)
	}
}
