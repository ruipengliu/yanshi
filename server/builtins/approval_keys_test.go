package builtins

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

type approvalPrincipal struct{}

func (approvalPrincipal) Verify(context.Context, string) (auth.Principal, error) {
	return auth.Principal{BusinessLine: "biz", EndUser: "user"}, nil
}

func TestServeApprovalKeys(t *testing.T) {
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	step, sign, verify := t.TempDir(), t.TempDir(), t.TempDir()
	write := func(dir, kind string, der []byte) {
		must(os.WriteFile(filepath.Join(dir, "biz.pem"), pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0600))
	}
	for _, dir := range []string{step, sign} {
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		must(err)
		der, err := x509.MarshalPKCS8PrivateKey(priv)
		must(err)
		write(dir, "PRIVATE KEY", der)
		if dir == sign {
			der, err = x509.MarshalPKIXPublicKey(pub)
			must(err)
			write(verify, "PUBLIC KEY", der)
		}
	}
	if _, err := loadRoleKeys(step, step, "", true, false, clk); err == nil {
		t.Fatal("reused key")
	}
	if _, err := loadRoleKeys("", sign, "", false, false, clk); err == nil {
		t.Fatal("worker accepted private key")
	}
	old, err := loadRoleKeys(step, "", "", true, false, clk)
	must(err)
	gateway, err := loadRoleKeys(step, sign, "", true, false, clk)
	must(err)
	worker, err := loadRoleKeys("", verify, "", false, false, clk)
	must(err)
	gen := ids.Sequential("keys")
	sid, err := gen.Session("user")
	must(err)
	stores := wiring.Memory(clk)
	core := wiring.New(stores, wiring.Options{Clock: clk, IDs: ids.Sequential, Security: wiring.SecurityOptions{KernelKeys: old}, ResolveEffect: func(context.Context, *session.State, *v1.EffectIntent) (service.EffectPolicy, error) {
		return service.EffectPolicy{AdapterID: "adapter", RequiredParams: []string{"count"}, ReconcileUntil: clk.Now().Add(time.Hour), Capability: &v1.AdapterCapabilitySpec{CapabilityId: "send", CapabilityVersion: "v1", CanonicalizerVersion: "jcs"}}, nil
	}})
	must(core.Store.Commit(ctx, &session.State{SessionID: sid},
		&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "biz", EndUser: "user", Target: &v1.TargetRef{TargetId: "t", Version: "1"}}}},
		&v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "exec"}}},
		&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "exec", ExecEpoch: 1, BizVersion: "v1"}}}))
	params := []byte(`{"count":42,"internal":"hidden"}`)
	digest, err := jcs.ParamsSHA256(params)
	must(err)
	intent := &v1.EffectIntent{IntentId: "send", Kind: v1.EffectKind_EFFECT_KIND_CAPABILITY, CapabilityId: "send", CapabilityVersion: "v1", Recipient: "box", Resource: "item", ParamsJson: params, SafetyProjection: &v1.SafetyProjection{PayloadSha256: digest, Recipient: "box", Texts: []string{"hidden"}}}
	result, err := core.Service.SubmitProposal(ctx, sid, &v1.Proposal{ProposalId: "p", ExecId: "exec", ExecEpoch: 1, ConsumedSeq: 3, Barrier: v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY, Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE}, Intents: []*v1.EffectIntent{intent}}, nil)
	must(err)
	key := effect.Key{SessionID: sid, EffectID: result.EffectIdsByIntent["send"]}
	api := (&httpapi.Server{Service: core.Service, Auth: approvalPrincipal{}}).Handler()
	get := httptest.NewRequest("GET", "/v1/sessions/"+sid, nil)
	get.Header.Set("Authorization", "Bearer user")
	view := httptest.NewRecorder()
	api.ServeHTTP(view, get)
	if view.Code != 200 || !strings.Contains(view.Body.String(), key.EffectID) || !strings.Contains(view.Body.String(), `\"count\":42`) || strings.Contains(view.Body.String(), "hidden") {
		t.Fatalf("invalid approval view %d", view.Code)
	}
	decide := func() int {
		r := httptest.NewRequest("POST", "/v1/sessions/"+sid+"/approvals/"+key.EffectID, strings.NewReader(`{"approve":true}`))
		r.Header.Set("Authorization", "Bearer user")
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		api.ServeHTTP(w, r)
		return w.Code
	}
	for _, keys := range []*auth.KernelKeyring{old, worker} {
		core.Service.KernelKeys = keys
		if decide() < 500 {
			t.Fatal("signed without approval private key")
		}
		row, err := stores.Effects.Get(ctx, key)
		must(err)
		if row.DispatchStage != effect.AwaitingApproval || row.ApprovalProofID != "" {
			t.Fatal("decision committed without key")
		}
	}
	core.Service.KernelKeys = gateway
	if code := decide(); code != 204 {
		t.Fatalf("approval status %d", code)
	}
	row, err := stores.Effects.Get(ctx, key)
	must(err)
	core.Service.KernelKeys = worker
	_, err = core.Service.AuthorizeEffectDispatch(ctx, row)
	must(err)
	row.Resource = "different"
	if _, err := core.Service.AuthorizeEffectDispatch(ctx, row); err == nil {
		t.Fatal("wrong target accepted")
	}
}

func TestServeKernelRotation(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	old, prepare, switched, both, final := t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir()
	for _, name := range []string{"biz.pem", "biz@approval-next.pem"} {
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		must(err)
		private, err := x509.MarshalPKCS8PrivateKey(priv)
		must(err)
		public, err := x509.MarshalPKIXPublicKey(pub)
		must(err)
		for _, dir := range []string{old, prepare, switched, both, final} {
			legacy := name == "biz.pem"
			if (dir == old && !legacy) || (dir == final && legacy) {
				continue
			}
			block := &pem.Block{Type: "PUBLIC KEY", Bytes: public}
			if (legacy && (dir == old || dir == prepare)) || (!legacy && dir == switched) {
				block = &pem.Block{Type: "PRIVATE KEY", Bytes: private}
			}
			must(os.WriteFile(filepath.Join(dir, name), pem.EncodeToMemory(block), 0600))
		}
	}
	load := func(dir string, gateway bool) *auth.KernelKeyring {
		keys, err := loadRoleKeys("", dir, "", gateway, false, clk)
		must(err)
		return keys
	}
	b := auth.ApprovalProofBinding{Audience: "adapter", EffectID: "eff", CapabilityVersion: "1", Resource: "item", Approver: "user", ParamsSHA256: strings.Repeat("a", 64), ProjectionSHA256: strings.Repeat("b", 64)}
	sign := func(keys *auth.KernelKeyring) string {
		token, err := keys.SignApprovalProof("biz", b, auth.KernelTokenLifetime{JTI: "id", IssuedAt: clk.Now(), ExpiresAt: clk.Now().Add(time.Minute)})
		must(err)
		return token
	}
	legacy := load(old, true)
	if keys := legacy.JWKS().Keys; len(keys) != 1 || keys[0].KID != "approval-biz" {
		t.Fatal("legacy approval kid changed")
	}
	if keys := load(both, false).JWKS().Keys; len(keys) != 2 || keys[0].KID != "approval-biz" || keys[1].KID != "approval-next" || keys[1].Domain != "biz" {
		t.Fatal("rotation keys not published in the same domain")
	}
	before := sign(legacy)
	if sign(load(prepare, true)) != before {
		t.Fatal("public key changed active signer")
	}
	after := sign(load(switched, true))
	if before == after {
		t.Fatal("signer did not change")
	}
	for _, verifier := range []*auth.KernelKeyring{load(both, false), load(prepare, true), load(switched, true)} {
		for _, token := range []string{before, after} {
			_, err := verifier.VerifyApprovalProof(token, "biz", b)
			must(err)
		}
	}
	retired := load(final, false)
	_, err := retired.VerifyApprovalProof(after, "biz", b)
	must(err)
	if _, err := retired.VerifyApprovalProof(before, "biz", b); err == nil {
		t.Fatal("retired signer accepted")
	}
	if _, err := loadRoleKeys("", switched, "", false, false, clk); err == nil {
		t.Fatal("worker loaded signer")
	}
	if _, err := loadRoleKeys("", both, "", true, false, clk); err == nil {
		t.Fatal("gateway missing signer")
	}
	// 用同一配置加载器独立验证步令牌目录的旧命名及切换顺序。
	stepBefore, err := loadRoleKeys(prepare, "", "", true, false, clk)
	must(err)
	stepAfter, err := loadRoleKeys(switched, "", "", false, false, clk)
	must(err)
	if keys := stepBefore.JWKS().Keys; len(keys) != 2 || keys[1].KID != "step-biz" {
		t.Fatal("legacy step kid changed")
	}
	step := auth.StepTokenBinding{Audience: "loop", ExecID: "exec", ExecEpoch: 1, SessionID: "session", BusinessLine: "biz", EndUser: "user"}
	life := auth.KernelTokenLifetime{JTI: "step", IssuedAt: clk.Now(), ExpiresAt: clk.Now().Add(time.Minute)}
	oldToken, err := stepBefore.SignStepToken("biz", step, life)
	must(err)
	newToken, err := stepAfter.SignStepToken("biz", step, life)
	must(err)
	if oldToken == newToken {
		t.Fatal("step signer did not change")
	}
	_, err = stepAfter.VerifyStepToken(oldToken, "biz", step)
	must(err)
	_, err = stepBefore.VerifyStepToken(newToken, "biz", step)
	must(err)
	next, err := os.ReadFile(filepath.Join(switched, "biz@approval-next.pem"))
	must(err)
	must(os.WriteFile(filepath.Join(prepare, "biz@approval-next.pem"), next, 0600))
	if _, err := loadRoleKeys("", prepare, "", true, false, clk); err == nil {
		t.Fatal("ambiguous signers")
	}
}
