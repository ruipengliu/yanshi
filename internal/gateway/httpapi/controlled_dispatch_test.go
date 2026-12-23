package httpapi_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

type failedCheckLedger struct {
	effect.Effects
	fault error
}

func (l failedCheckLedger) Get(context.Context, effect.Key) (effect.Effect, error) {
	return effect.Effect{}, l.fault
}

func httpCheckRequest(t *testing.T, e *authzEnv, adapterID string) *v2.ExecutionCheckRequest {
	t.Helper()
	ctx, s := t.Context(), e.api.Service
	ring, err := auth.NewKernelKeyring(s.Store.Clock, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := ring.GenerateKey(auth.PurposeExecutionProof, "demo", "exec"); err != nil {
		t.Fatal(err)
	}
	s.KernelKeys = ring
	s.ResolveEffect = func(context.Context, *session.State, *v2.EffectIntent) (service.EffectPolicy, error) {
		return service.EffectPolicy{AdapterID: adapterID, AllowWithoutApproval: true, Capability: &v2.AdapterCapabilitySpec{CapabilityId: "send", CapabilityVersion: "1"}}, nil
	}
	key, err := effect.NewKey(ids.Random(), e.sid)
	if err != nil {
		t.Fatal(err)
	}
	params := []byte("{}")
	hash, err := jcs.ParamsSHA256(params)
	if err != nil {
		t.Fatal(err)
	}
	projection := &v2.SafetyProjection{PayloadSha256: hash, Recipient: "receiver"}
	binding, err := s.EffectApproval.Bind(ctx, effect.ApprovalInput{ApprovalTarget: effect.ApprovalTarget{Key: key, Recipient: "receiver", CapabilityID: "send"}, ParamsJSON: params, Projection: projection})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := proto.Marshal(projection)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.Effects.Create(ctx, effect.Effect{Key: key, ExecID: e.execID, AdapterID: adapterID, CapabilityID: "send", CapabilityVersion: "1",
		DispatchStage: effect.Ready, Recipient: "receiver", Resource: "resource", ReconcileUntil: s.Store.Clock.Now().Add(time.Minute),
		ParamsJSON: string(params), SafetyProjectionProto: string(raw), ParamsSHA256: binding.ParamsSHA256, ProjectionSHA256: binding.ProjectionSHA256})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.Effects.MarkDispatchStarted(ctx, key, effect.Dispatch{}); err != nil {
		t.Fatal(err)
	}
	d, err := s.BuildControlledDispatch(ctx, key, service.ControlledDispatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return &v2.ExecutionCheckRequest{RequestId: "r", SessionId: key.SessionID, EffectId: key.EffectID, ExecutionProof: d.Authorization.ExecutionProof, DispatchEpoch: d.Request.DispatchEpoch, DeliveryNo: d.Request.DeliveryNo}
}

func TestControlledHTTP(t *testing.T) {
	const path = "/v2/internal/effects/check-execution"
	const binary = "application/x-protobuf"
	if _, only, known := httpapi.ClassifyClientRoute("POST " + path); !only || !known {
		t.Fatal("复核路由必须仅允许服务主体")
	}
	for _, mime := range []string{"application/json", binary} {
		t.Run(mime, func(t *testing.T) {
			e := newAuthzFixture(t)
			req := httpCheckRequest(t, e, effect.CapabilityAdapterID)
			handler := e.api.Handler()
			marshal := protojson.Marshal
			if mime == binary {
				marshal = proto.Marshal
			}
			body, err := marshal(req)
			if err != nil {
				t.Fatal(err)
			}
			post := func(principal, receiver, accept string, data []byte, status int, code string) {
				t.Helper()
				r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, bytes.NewReader(data))
				if principal != "" {
					r.Header.Set("Authorization", "Bearer "+e.token(t, principal, time.Hour))
				}
				r.Header.Set("Content-Type", mime+"; charset=utf-8")
				r.Header.Set("Accept", accept)
				r.Header.Set("X-Yanshi-Receiver-ID", receiver)
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, r)
				if w.Code != status {
					t.Fatalf("status=%d want %d body=%s", w.Code, status, w.Body)
				}
				if status != http.StatusOK {
					return
				}
				want, decode := "application/json", v2.DecodeExecutionCheckResponseJSON
				if mime == binary || accept == binary {
					want, decode = binary, v2.DecodeExecutionCheckResponseProto
				}
				resp, err := decode(w.Body.Bytes())
				if err != nil || w.Header().Get("Content-Type") != want || resp.RequestId != req.RequestId || resp.Authorized != (code == "") || resp.RejectionCode != code {
					t.Fatalf("type=%q response=%v err=%v want %q", w.Header().Get("Content-Type"), resp, err, code)
				}
			}
			post("", "", "", body, 401, "")
			post("demo/u1", "", "", body, 403, "")
			post("demo/", "", "", []byte("{"), 400, "")
			post("demo/", "", "", append(body, bytes.Repeat([]byte(" "), 1<<20)...), 400, "")
			post("other/", "", "", body, 200, "caller_forbidden")
			post("other/", "receiver", binary, body, 200, "caller_forbidden")
			ledger := e.api.Service.Effects
			for _, fault := range []error{shard.ErrUnavailable, io.ErrUnexpectedEOF, errors.New("driver error")} {
				e.api.Service.Effects = failedCheckLedger{ledger, fault}
				post("demo/", "", "", body, 503, "")
			}
			e.api.Service.Effects = ledger
			resolve := e.api.Service.ResolveEffect
			e.api.Service.ResolveEffect = nil
			post("demo/", "", "", body, 503, "")
			e.api.Service.ResolveEffect = resolve
			// 未认证的请求头既不能冒充其他业务线，也不能改变已认证的服务身份。
			post("demo/", "wrong", "", body, 200, "")
			post("demo/", "", "", body, 200, "delivery_already_consumed")
		})
	}
}

func TestControlledHTTPRejectsNode(t *testing.T) {
	e := newAuthzFixture(t)
	req := httpCheckRequest(t, e, effect.NodeAdapterID)
	raw, err := protojson.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/internal/effects/check-execution", bytes.NewReader(raw))
	r.Header.Set("Authorization", "Bearer "+e.token(t, "demo/", time.Hour))
	r.Header.Set("X-Yanshi-Receiver-ID", "receiver")
	w := httptest.NewRecorder()
	e.api.Handler().ServeHTTP(w, r)
	resp, err := v2.DecodeExecutionCheckResponseJSON(w.Body.Bytes())
	if err != nil || w.Code != 200 || resp.GetRejectionCode() != "caller_forbidden" {
		t.Fatalf("status=%d response=%v err=%v", w.Code, resp, err)
	}
}

func TestControlledHTTPMediaTypes(t *testing.T) {
	const binary = "application/x-protobuf"
	const jsonType = "application/json"
	e := newAuthzFixture(t)
	req := httpCheckRequest(t, e, effect.CapabilityAdapterID)
	handler := e.api.Handler()
	for _, tc := range []struct {
		name, content, accept, want string
		binaryBody                  bool
	}{
		{"case", "Application/X-Protobuf; charset=utf-8", "", binary, true},
		{"json_parameter", jsonType + "; note=\"application/x-protobuf\"", "", jsonType, false},
		{"accept_parameter", jsonType, "text/plain; note=\"application/x-protobuf\"", jsonType, false},
		{"not_protobuf", jsonType, binary + "-other", jsonType, false},
		{"zero", jsonType, binary + ";q=0", jsonType, false},
		{"zero_with_wildcard", binary, "*/*, " + binary + ";q=0", jsonType, true},
		{"prefer_json", jsonType, binary + ";q=0.4, application/json;q=0.9", jsonType, false},
		{"prefer_protobuf", jsonType, "application/json;q=0.4, Application/X-Protobuf;q=0.9", binary, false},
		{"invalid_weight", jsonType, binary + ";q=no", jsonType, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			marshal := protojson.Marshal
			if tc.binaryBody {
				marshal = proto.Marshal
			}
			raw, err := marshal(req)
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/internal/effects/check-execution", bytes.NewReader(raw))
			// 已认证的异业务线服务获得拒绝，可复用同一投递验证响应编码。
			r.Header.Set("Authorization", "Bearer "+e.token(t, "other/", time.Hour))
			r.Header.Set("Content-Type", tc.content)
			r.Header.Set("Accept", tc.accept)
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			if got := w.Header().Get("Content-Type"); w.Code != 200 || got != tc.want {
				t.Fatalf("status=%d content type=%q want %q", w.Code, got, tc.want)
			}
		})
	}
}
