package yanshi

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

// 仅替换 HTTP 底层传输，保留真实 WebSocket 握手、二进制帧和客户端读写循环。
type pipeUpgrade struct {
	*httptest.ResponseRecorder
	conn net.Conn
}

func (w pipeUpgrade) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return w.conn, bufio.NewReadWriter(bufio.NewReader(w.conn), bufio.NewWriter(w.conn)), nil
}

type mobileTransport chan *websocket.Conn

func (m mobileTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	client, server := net.Pipe()
	w := pipeUpgrade{httptest.NewRecorder(), server}
	ws, err := websocket.Accept(w, r, nil)
	if err != nil {
		client.Close()
		server.Close()
		return nil, err
	}
	m <- ws
	resp := w.Result()
	resp.Body = client
	return resp, nil
}

type nativeProbe struct {
	count      atomic.Int32
	authorized atomic.Bool
	received   chan *v2.Invoke
}

func (p *nativeProbe) Execute(raw []byte) ([]byte, error) {
	p.count.Add(1)
	inv := &v2.Invoke{}
	if err := proto.Unmarshal(raw, inv); err != nil {
		return nil, err
	}
	if !p.authorized.Load() {
		inv.CallId = "premature"
	}
	p.received <- inv
	return proto.Marshal(&v2.InvokeResult{OutcomeKnowledge: v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED.Enum()})
}

func mobileFixture(t *testing.T) (string, func(string) *v2.ControlledInvoke) {
	t.Helper()
	encode := base64.RawURLEncoding.EncodeToString
	var keys adapter.JWKS
	key := func(purpose string) ed25519.PrivateKey {
		pub, priv, err := ed25519.GenerateKey(nil)
		if err != nil {
			t.Fatal(err)
		}
		keys.Keys = append(keys.Keys, adapter.JWK{Kty: "OKP", Crv: "Ed25519", Alg: "EdDSA", Use: "sig", KID: purpose, Domain: "bl", Purpose: purpose, X: encode(pub)})
		return priv
	}
	gateway, worker := key(adapter.PurposeApprovalProof), key(adapter.PurposeExecutionProof)
	raw := func(x any) []byte {
		b, err := json.Marshal(x)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	sign := func(priv ed25519.PrivateKey, claims map[string]any) string {
		header := map[string]string{"alg": "EdDSA", "kid": claims["purpose"].(string)}
		input := encode(raw(header)) + "." + encode(raw(claims))
		return input + "." + encode(ed25519.Sign(priv, []byte(input)))
	}
	return string(raw(keys)), func(id string) *v2.ControlledInvoke {
		params := []byte("{}")
		sha, err := jcs.ParamsSHA256(params)
		if err != nil {
			t.Fatal(err)
		}
		projection := &v2.SafetyProjection{Recipient: "phone", PayloadSha256: sha}
		dig, err := adapter.ComputeDigestBinding(adapter.CommandInput{SessionID: "s", EffectID: id, CapabilityID: "send", Recipient: "phone", ParamsJSON: params, Projection: projection})
		if err != nil {
			t.Fatal(err)
		}
		now := time.Now().Unix()
		deadline := now + 60
		labels, err := adapter.ComputeDataLabelsSHA256(nil)
		if err != nil {
			t.Fatal(err)
		}
		a := &v2.Authorization{}
		jti := ""
		if id == "exempt" {
			a.Approval = &v2.Authorization_Exempt{Exempt: &v2.ExemptExecution{}}
		} else {
			jti = "approval"
			proof := sign(gateway, map[string]any{"purpose": "approval_proof", "domain": "bl", "aud": "node", "jti": jti, "iat": now, "exp": deadline,
				"effect_id": id, "capability_version": "1", "resource": "target", "params_sha256": sha, "projection_sha256": dig.ProjectionSHA256, "approver": "user", "revocation_epoch": 0})
			a.Approval = &v2.Authorization_Approved{Approved: &v2.ApprovedExecution{ApprovalProof: proof, Approver: "user"}}
		}
		if id == "expired" {
			now -= 40
		}
		a.ExecutionProof = sign(worker, map[string]any{"purpose": "execution_proof", "domain": "bl", "aud": "node", "jti": "exec-" + id, "iat": now, "exp": now + 30,
			"protocol_version": 1, "business_line": "bl", "end_user": "u", "session_id": "s", "exec_id": "r", "effect_id": id, "adapter_id": "node", "receiver_id": "phone",
			"recipient": "phone", "resource": "target", "operation": "send", "capability_id": "send", "capability_version": "1", "canonicalizer_version": "jcs", "params_sha256": sha,
			"projection_sha256": dig.ProjectionSHA256, "policy_version": "p", "data_labels_sha256": labels, "dispatch_epoch": 1, "delivery_no": 1, "session_seq": 0,
			"revocation_epoch": 0, "deadline_seconds": deadline, "deadline_nanos": 0, "approval_required": jti != "", "approval_jti": jti})
		if id == "invalid" {
			a.ExecutionProof += "x"
		}
		if id == "tampered" {
			params = []byte("[]")
		}
		return &v2.ControlledInvoke{CallId: id, Dispatch: &v2.ControlledDispatch{ProtocolVersion: 1, Authorization: a,
			Request: &v2.DispatchRequest{EffectId: id, DeliveryNo: 1, DispatchEpoch: 1, CapabilityId: "send", CapabilityVersion: "1", ParamsSha256: sha, Deadline: &timestamppb.Timestamp{Seconds: deadline}},
			Command: &v2.BoundCommand{SessionId: "s", ExecId: "r", BusinessLine: "bl", EndUser: "u", AdapterId: "node", ReceiverId: "phone", Recipient: "phone", Resource: "target", Operation: "send",
				CanonicalizerVersion: "jcs", PolicyVersion: "p", ProjectionSha256: dig.ProjectionSHA256,
				Payload: &v2.BoundCommand_Json{Json: &v2.JsonCommand{ParamsJson: params, SafetyProjection: projection}}}}}
	}
}

func TestMobileControlled(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	transport := make(mobileTransport, 2)
	old := http.DefaultClient
	http.DefaultClient = &http.Client{Transport: transport}
	defer func() { http.DefaultClient = old }()
	keys, call := mobileFixture(t)
	cfg := &Config{URL: "ws://example.com/v2/connect", BusinessLine: "bl", EndUser: "u", NodeID: "phone", TrustedJWKSJSON: keys, LedgerDir: t.TempDir()}
	c := NewClient(cfg)
	probe := &nativeProbe{received: make(chan *v2.Invoke, 10)}
	if err := c.AddCapability(marshal(&v2.CapabilitySpec{Name: "send", Risk: v2.Risk_RISK_HIGH}), probe); err != nil {
		t.Fatal(err)
	}
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	defer c.Stop()
	ws := waitCall(t, ctx, transport)
	defer ws.CloseNow()
	read := func() *v2.NodeMessage {
		t.Helper()
		_, b, err := ws.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		m := &v2.NodeMessage{}
		if err := proto.Unmarshal(b, m); err != nil {
			t.Fatal(err)
		}
		return m
	}
	write := func(m *v2.GatewayMessage) {
		t.Helper()
		if err := ws.Write(ctx, websocket.MessageBinary, marshal(m)); err != nil {
			t.Fatal(err)
		}
	}
	f := read().GetHello().GetDispatchFeatures()
	if !f.GetApprovalProof() || !f.ExecutionProof || !f.OnlineExecutionCheck || len(f.SupportedVersions) != 1 || f.SupportedVersions[0] != 1 {
		t.Fatal(f)
	}
	sel := &v2.DispatchSelection{Version: 1, ApprovalProof: true, ExecutionProof: true, OnlineExecutionCheck: true}
	write(&v2.GatewayMessage{Msg: &v2.GatewayMessage_Welcome{Welcome: &v2.Welcome{NodeId: "phone", DispatchSelection: sel}}})
	write(&v2.GatewayMessage{Msg: &v2.GatewayMessage_Invoke{Invoke: &v2.Invoke{CallId: "bare", Capability: "send"}}})
	for _, id := range []string{"invalid", "tampered", "expired", "exempt", "denied", "valid"} {
		write(&v2.GatewayMessage{Msg: &v2.GatewayMessage_ControlledInvoke{ControlledInvoke: call(id)}})
		if id != "denied" && id != "valid" {
			continue
		}
		req := read().GetExecutionCheck()
		if req.GetEffectId() != id || req.RequestId == "" || probe.count.Load() != 0 {
			t.Fatalf("unexpected execution before check for %s", id)
		}
		resp := &v2.ExecutionCheckResponse{RequestId: req.RequestId, RejectionCode: "denied"}
		if id == "valid" {
			probe.authorized.Store(true)
			resp.Authorized = true
			resp.RejectionCode = ""
			resp.ValidUntil = timestamppb.New(time.Now().Add(time.Second))
		}
		write(&v2.GatewayMessage{Msg: &v2.GatewayMessage_ExecutionChecked{ExecutionChecked: resp}})
	}
	got := read().GetResult()
	if got.GetCallId() != "valid" || got.GetDispatchBinding().GetExecutionJti() != "exec-valid" || got.GetOutcomeKnowledge() != v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED {
		t.Fatal(got)
	}
	if inv := waitCall(t, ctx, probe.received); inv.CallId != "valid" || inv.Capability != "send" || inv.ArgumentsJson != "{}" || inv.SessionId != "s" || probe.count.Load() != 1 {
		t.Fatal(inv, probe.count.Load())
	}
	for _, id := range []string{"bare", "invalid", "tampered", "expired", "exempt", "denied"} {
		if r, err := (nodesdk.FileLedger{Dir: cfg.LedgerDir}).Get(id); err != nil || r.State != nodesdk.StateNew {
			t.Fatal(id, r, err)
		}
	}
}

func TestMobileInvalidTrust(t *testing.T) {
	for _, cfg := range []Config{{TrustedJWKSJSON: "{"}, {TrustedJWKSJSON: "{}"}, {TrustedJWKSJSON: "{\"keys\":[{}]}"}, {JWKSURL: "http://example.com"}} {
		c := NewClient(&cfg)
		if err := c.Start(); err == nil {
			c.Stop()
			t.Fatal("invalid trust accepted")
		}
	}
}
