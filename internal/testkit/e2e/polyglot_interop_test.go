package e2e

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/extensions/httpadapter"
	"github.com/ruipengliu/yanshi/internal/gateway"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/testkit/conformance"
	sdkadapter "github.com/ruipengliu/yanshi/sdk/go/adapter"
	sdkkernel "github.com/ruipengliu/yanshi/sdk/go/kernel"
	"github.com/ruipengliu/yanshi/spi/storage"
)

const (
	polyJSONAdapterID = "poly-json"
	polyPrepAdapterID = "poly-prep"
	polyJSONCapID     = "send_json"
	polyPrepCapID     = "send_prep"
	polyReceiverJSON  = "recv-json"
	polyReceiverPrep  = "recv-prep"
	polyRecipientJSON = "svc-json"
	polyRecipientPrep = "svc-prep"
	polyResourceJSON  = "res://json"
	polyResourcePrep  = "res://prep"
	polyPolicyVersion = "p1"
)

// polyImmutableBytes 包含非 UTF-8 原始字节，用于验证 Prepare 摘要按原始字节计算而非 JCS。
var (
	polyImmutableBytes = []byte{0x00, 0x01, 0xff, 0x42, 0x7b, 0x7d}
	polyManifestJCS    = []byte(`{"amount":"5","item":"x"}`)
)

type polyControlledAdapter struct {
	desc     sdkadapter.Descriptor
	guard    *sdkadapter.ProofGuard
	mu       sync.Mutex
	received []string
}

func (a *polyControlledAdapter) Spec() *v1.AdapterCapabilitySpec {
	return proto.CloneOf(a.desc.Spec)
}

func (a *polyControlledAdapter) Descriptor() sdkadapter.Descriptor {
	d := a.desc
	d.Spec = proto.CloneOf(a.desc.Spec)
	return d
}

func (a *polyControlledAdapter) Prepare(_ context.Context, req *v1.PrepareRequest) (*v1.PrepareResponse, error) {
	if !a.desc.Spec.GetRequiresPrepare() {
		return nil, sdkadapter.ErrInvalidBinding
	}
	sum := sha256.Sum256(polyImmutableBytes)
	return &v1.PrepareResponse{
		ImmutableCommand:   append([]byte(nil), polyImmutableBytes...),
		DisplayManifestJcs: append([]byte(nil), polyManifestJCS...),
		ResourceVersion:    "r1",
		SafetyProjection: &v1.SafetyProjection{
			Recipient:     req.GetRecipient(),
			PayloadSha256: hex.EncodeToString(sum[:]),
			Texts:         []string{"prepared-action"},
			ExternalUrls:  []string{"https://example.com/confirm"},
		},
	}, nil
}

func (a *polyControlledAdapter) Dispatch(context.Context, *v1.DispatchRequest) (*v1.DispatchResponse, error) {
	return nil, sdkadapter.ErrExecutionDenied
}

func (a *polyControlledAdapter) DispatchControlled(ctx context.Context, req *v1.ControlledDispatch) (*v1.DispatchResponse, error) {
	exp := sdkadapter.ControlledExpectation{
		Domain:               "bl",
		Audience:             a.desc.AdapterID,
		AdapterID:            a.desc.AdapterID,
		ReceiverID:           a.desc.ReceiverID,
		Spec:                 a.Spec(),
		PolicyVersion:        polyPolicyVersion,
		ExpectedRecipient:    a.desc.Recipient,
		AllowedBusinessLines: []string{"bl"},
		RequireApproval:      true,
	}
	if _, err := a.guard.AuthorizeControlled(ctx, req, exp); err != nil {
		return nil, err
	}
	a.mu.Lock()
	a.received = append(a.received, req.GetRequest().GetEffectId())
	a.mu.Unlock()
	return &v1.DispatchResponse{
		Evidence: &v1.AdapterEvidence{
			ReceiverReceiptId: "rcpt-" + req.GetRequest().GetEffectId(),
			OutcomeKnowledge:  v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
		},
	}, nil
}

func (a *polyControlledAdapter) Reconcile(_ context.Context, req *v1.ReconcileRequest) (*v1.ReconcileResponse, error) {
	return &v1.ReconcileResponse{
		Evidence: &v1.AdapterEvidence{
			ReceiverReceiptId: "rcpt-" + req.GetEffectId(),
			OutcomeKnowledge:  v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
		},
	}, nil
}

func (a *polyControlledAdapter) Cancel(_ context.Context, req *v1.CancelEffectRequest) (*v1.CancelEffectResponse, error) {
	return &v1.CancelEffectResponse{
		Evidence: &v1.AdapterEvidence{
			ReceiverReceiptId: "cancel-" + req.GetEffectId(),
			OutcomeKnowledge:  v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED,
			CancelDisposition: v1.CancelDisposition_CANCEL_DISPOSITION_CANCELLATION_ACKNOWLEDGED,
		},
	}, nil
}

type polyEnv struct {
	t            *testing.T
	clk          clock.Clock
	keys         *auth.KernelKeyring
	stores       storage.CoreStores
	core         *wiring.Kernel
	srv          *httptest.Server
	serviceToken string
	jsonAdapter  *polyControlledAdapter
	prepAdapter  *polyControlledAdapter
	jsonClient   *httpadapter.Client
	prepClient   *httpadapter.Client
	regs         []wiring.AdapterRegistration
	adapterSrv   *httptest.Server
}

func newPolyglotEnv(t *testing.T, st storage.CoreStores) *polyEnv {
	t.Helper()
	clk := clock.Real{}
	keys := deploymentKeys(clk)
	tokens := testOutboxCodec(t)
	targets, err := target.NewRegistry(&target.Target{
		BusinessLine: "bl",
		ID:           "dev",
		Version:      "1",
		Default:      true,
		Decider:      target.DeciderEndpoint{URL: "http://poly.decider.local", GuaranteeTier: decider.TierL0Mediated, Timeout: 20 * time.Second, Streaming: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	jsonSpec := &v1.AdapterCapabilitySpec{
		CapabilityId: polyJSONCapID, CapabilityVersion: "1", CanonicalizerVersion: "jcs",
		RequiresPrepare: false, IdempotencyMode: v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY,
		IdempotencyWindowSeconds: 360,
		ReconcileMode:            v1.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID,
		CancelMode:               v1.CancelMode_CANCEL_MODE_REQUEST,
		AllowedDataLabels:        []string{"origin:bl:bl", "sensitivity:private"},
	}
	prepSpec := &v1.AdapterCapabilitySpec{
		CapabilityId: polyPrepCapID, CapabilityVersion: "1", CanonicalizerVersion: "jcs",
		RequiresPrepare: true, IdempotencyMode: v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY,
		IdempotencyWindowSeconds: 360,
		ReconcileMode:            v1.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID,
		CancelMode:               v1.CancelMode_CANCEL_MODE_REQUEST,
		AllowedDataLabels:        []string{"origin:bl:bl", "sensitivity:private"},
	}

	jsonAdapter := &polyControlledAdapter{
		desc: sdkadapter.Descriptor{
			AdapterID: polyJSONAdapterID, ReceiverID: polyReceiverJSON, BusinessLines: []string{"bl"},
			Recipient: polyRecipientJSON, Resource: polyResourceJSON, Spec: proto.CloneOf(jsonSpec),
		},
	}
	prepAdapter := &polyControlledAdapter{
		desc: sdkadapter.Descriptor{
			AdapterID: polyPrepAdapterID, ReceiverID: polyReceiverPrep, BusinessLines: []string{"bl"},
			Recipient: polyRecipientPrep, Resource: polyResourcePrep, Spec: proto.CloneOf(prepSpec),
		},
	}
	adapterSrv := httptest.NewServer(sdkadapter.NewHTTPHandler(jsonAdapter, prepAdapter))
	t.Cleanup(adapterSrv.Close)

	jsonClient, err := httpadapter.New(polyJSONAdapterID, adapterSrv.URL, "adapter-tok", adapterSrv.Client())
	if err != nil {
		t.Fatal(err)
	}
	prepClient, err := httpadapter.New(polyPrepAdapterID, adapterSrv.URL, "adapter-tok", adapterSrv.Client())
	if err != nil {
		t.Fatal(err)
	}

	regs := []wiring.AdapterRegistration{
		{
			AdapterID: polyJSONAdapterID, ReceiverID: polyReceiverJSON, BusinessLine: "bl", TargetID: "dev",
			Recipient: polyRecipientJSON, Resource: polyResourceJSON, Operation: "deliver",
			Risk: v1.Risk_RISK_HIGH, ApprovalMode: wiring.ApprovalModeAlways, PolicyVersion: polyPolicyVersion,
			ApprovalParams: []string{"a", "b"},
			Spec:           jsonSpec,
		},
		{
			AdapterID: polyPrepAdapterID, ReceiverID: polyReceiverPrep, BusinessLine: "bl", TargetID: "dev",
			Recipient: polyRecipientPrep, Resource: polyResourcePrep, Operation: "execute",
			Risk: v1.Risk_RISK_HIGH, ApprovalMode: wiring.ApprovalModeAlways, PolicyVersion: polyPolicyVersion,
			Preparer: prepClient.Prepare,
			Spec:     prepSpec,
		},
	}
	catalog, err := wiring.NewStaticAdapterCatalog(regs...)
	if err != nil {
		t.Fatal(err)
	}
	svcToken, err := blKey.Sign("yanshi", "", time.Hour, clk.Now())
	if err != nil {
		t.Fatal(err)
	}

	core := wiring.New(st, wiring.Options{
		Clock:          clk,
		Targets:        targets,
		Blobs:          artifact.NewMemBlobs(),
		AdapterCatalog: catalog,
		EffectAdapters: map[string]effect.AdapterClient{
			polyJSONAdapterID: jsonClient,
			polyPrepAdapterID: prepClient,
		},
		Security: wiring.SecurityOptions{
			Auth:             verifier,
			KernelKeys:       keys,
			OutboxTokens:     tokens,
			SessionKeySecret: []byte("yanshi-polyglot-session-key-v1"),
		},
		Limits: wiring.LimitOptions{DefaultTimeout: 30 * time.Second, LeaseTTL: 15 * time.Second},
	})
	rt := gateway.New(core, gateway.Options{})
	srv := httptest.NewServer(rt.HTTP.Handler())
	t.Cleanup(srv.Close)

	jwksVerifier := sdkadapter.NewJWKSVerifier(srv.URL+"/.well-known/yanshi-jwks.json", srv.Client(), clk.Now, 0)
	checker, err := sdkadapter.NewHTTPExecutionChecker(srv.URL+"/v1/internal/effects/check-execution", svcToken, srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	guard := sdkadapter.ProofGuard{
		Now:      clk.Now,
		Verifier: jwksVerifier,
		Checker:  checker,
		Deduper:  sdkadapter.NewMemDeduper(clk.Now, 0),
	}
	jsonAdapter.guard = &guard
	prepAdapter.guard = &guard

	return &polyEnv{
		t:            t,
		clk:          clk,
		keys:         keys,
		stores:       st,
		core:         core,
		srv:          srv,
		serviceToken: svcToken,
		jsonAdapter:  jsonAdapter,
		prepAdapter:  prepAdapter,
		jsonClient:   jsonClient,
		prepClient:   prepClient,
		regs:         regs,
		adapterSrv:   adapterSrv,
	}
}

func (e *polyEnv) mintControlledDispatch(t *testing.T, intentID string, prepared bool) (effect.Effect, *v1.ControlledDispatch) {
	t.Helper()
	ctx := t.Context()
	sid, err := e.core.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "dev"})
	if err != nil {
		t.Fatal(err)
	}
	sub, err := e.core.Service.SubmitWithID(ctx, sid, "in-"+intentID, textBlocks("dispatch "+intentID))
	if err != nil {
		t.Fatal(err)
	}
	st, err := e.core.Service.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.core.Service.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_ExecutionStarted{
		ExecutionStarted: &v1.ExecutionStarted{ExecId: sub.ExecID, BizVersion: "1", ExecEpoch: 1},
	}}); err != nil {
		t.Fatal(err)
	}
	// 使用非排序 JSON 检验 JCS 规范化；使用重复标签检验严格升序去重结果。
	params := []byte(`{"b":2,"a":"ok"}`)
	hash, err := jcs.ParamsSHA256(params)
	if err != nil {
		t.Fatal(err)
	}
	capID, rcpt, res := polyJSONCapID, polyRecipientJSON, polyResourceJSON
	if prepared {
		capID, rcpt, res = polyPrepCapID, polyRecipientPrep, polyResourcePrep
	}
	intent := &v1.EffectIntent{
		IntentId:          intentID,
		Kind:              v1.EffectKind_EFFECT_KIND_CAPABILITY,
		CapabilityId:      capID,
		CapabilityVersion: "1",
		Recipient:         rcpt,
		Resource:          res,
		ParamsJson:        params,
		SafetyProjection: &v1.SafetyProjection{
			Recipient:     rcpt,
			PayloadSha256: hash,
			Texts:         []string{"dispatch-text"},
			ExternalUrls:  []string{"https://example.com/confirm"},
		},
		DataLabels: []string{"sensitivity:private", "origin:bl:bl", "sensitivity:private"},
	}
	if prepared {
		sum := sha256.Sum256(polyImmutableBytes)
		intent.SafetyProjection = &v1.SafetyProjection{
			Recipient:     rcpt,
			PayloadSha256: hex.EncodeToString(sum[:]),
			Texts:         []string{"prepared-action"},
			ExternalUrls:  []string{"https://example.com/confirm"},
		}
	}
	propRes, err := e.core.Service.SubmitProposal(ctx, sid, &v1.Proposal{
		ProposalId:       "prop-" + intentID,
		ExecId:           sub.ExecID,
		ExecEpoch:        1,
		ExpectedStateRev: 0,
		ConsumedSeq:      st.Seq,
		Barrier:          v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		Control:          &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
		Intents:          []*v1.EffectIntent{intent},
	}, nil)
	if err != nil {
		t.Fatalf("SubmitProposal(%s): %v", intentID, err)
	}
	key := effect.Key{SessionID: sid, EffectID: propRes.GetEffectIdsByIntent()[intentID]}
	if err := e.core.Service.Decide(ctx, sid, key.EffectID, true, "u"); err != nil {
		t.Fatalf("Decide(%s): %v", intentID, err)
	}
	st, err = e.core.Service.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	row, err := e.core.Service.Effects.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	cmd, err := service.ApprovalInputFromEffect(st, row)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.core.Service.DispatchEffect(ctx, sid, key.EffectID, service.EffectDispatchAdapter{
		ID:      row.AdapterID,
		Command: cmd,
		Dispatch: func(context.Context, *session.State, effect.Effect, effect.ApprovalInput, effect.ApprovalProof) (*effect.Evidence, error) {
			return nil, nil
		},
	}, service.ApprovalProofFromEffect(row)); err != nil {
		t.Fatalf("DispatchEffect(%s): %v", intentID, err)
	}
	row, err = e.core.Service.Effects.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	d, err := e.core.Service.BuildControlledDispatch(ctx, key, service.ControlledDispatchOptions{})
	if err != nil {
		t.Fatalf("BuildControlledDispatch(%s): %v", intentID, err)
	}
	return row, d
}

func (e *polyEnv) seedOutbox(sid string) []string {
	e.t.Helper()
	// 通过真实日志事务写入两类事件，三种 SDK 与两种存储共用同一组信封和水位断言。
	st := &session.State{SessionID: sid}
	executionMust(e.t, e.core.Store.Commit(e.t.Context(), st,
		&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
			BusinessLine: "bl", EndUser: "u", Target: &v1.TargetRef{TargetId: "dev", Version: "1"},
		}}},
		&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "exec", ExecEpoch: 1, BizVersion: "1"}}},
		&v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
			ExecId: "exec", ExecEpoch: 1, ProposalId: "prop-2", StateRev: 1, ConsumedSeq: 2, EffectIds: []string{"eff-2"},
		}}},
		&v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId: "eff-1", AdapterId: "output", CapabilityVersion: "1", DeliveryNo: 1, DispatchEpoch: 1,
			Kind: v1.EffectKind_EFFECT_KIND_OUTPUT,
			Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{
				ExecId: "exec", ProposalId: "prop-1", ParamsJson: []byte(`{"text":"ok"}`),
			}},
		}}},
		&v1.Event{Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{
			EffectId: "eff-2", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT,
			ExecId: "exec", ExecEpoch: 1, ProposalId: "prop-2", Reason: "moderation_blocked",
		}}},
	))
	return []string{outbox.ID(sid, 4, outbox.OutputDelivered), outbox.ID(sid, 5, outbox.OutputBlocked)}
}

func marshalDispatchJSON(t *testing.T, d *v1.ControlledDispatch) string {
	t.Helper()
	b, err := protojson.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestPolyglotInterop(t *testing.T) {
	runPolyglotInterop(t, wiring.Memory(clock.Real{}))
}

func TestPolyglotInteropPostgres(t *testing.T) {
	pool, n := pgtest.Fresh(t)
	runPolyglotInterop(t, pgwiring.Postgres(pool, n, clock.Real{}))
}

func runPolyglotInterop(t *testing.T, stores storage.CoreStores) {
	t.Helper()
	e := newPolyglotEnv(t, stores)
	outboxIDs := e.seedOutbox("ses_v1_000_000_poly")
	// 只有同业务线的真实墓碑支持删除确认。缺少创建事实的会话可能还在创建中。
	for _, line := range []string{"bl", "other"} {
		id := "ses_v1_000_000_deleted"
		if line == "other" {
			id = "ses_v1_000_000_foreign"
		}
		_, err := e.stores.Deletions.Mark(t.Context(), &lifecycle.Tombstone{
			SessionID: id, BusinessLine: line, Reason: "end_user", RequestedAt: e.clk.Now(),
		})
		executionMust(t, err)
	}

	t.Run("go_adapter_and_decider", func(t *testing.T) {
		ctx := t.Context()
		descs, err := e.jsonClient.Descriptors(ctx)
		if err != nil {
			t.Fatalf("Descriptors: %v", err)
		}
		if err := httpadapter.VerifyCatalog(descs, e.regs); err != nil {
			t.Fatalf("VerifyCatalog: %v", err)
		}

		// Protobuf 受控派发（标准 JSON 命令与 RequiresPrepare 原始字节命令）。
		rowJSON, dJSON := e.mintControlledDispatch(t, "go-proto-json", false)
		evJSON, err := e.jsonClient.DispatchControlled(ctx, rowJSON, dJSON)
		if err != nil || evJSON == nil || evJSON.Outcome != effect.Succeeded {
			t.Fatalf("DispatchControlled(json proto) = %+v, %v", evJSON, err)
		}
		rowPrep, dPrep := e.mintControlledDispatch(t, "go-proto-prep", true)
		evPrep, err := e.prepClient.DispatchControlled(ctx, rowPrep, dPrep)
		if err != nil || evPrep == nil || evPrep.Outcome != effect.Succeeded {
			t.Fatalf("DispatchControlled(prep proto) = %+v, %v", evPrep, err)
		}

		// JSON 受控派发。
		_, dHTTPJSON := e.mintControlledDispatch(t, "go-http-json", false)
		raw, err := protojson.Marshal(dHTTPJSON)
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.adapterSrv.URL+"/v1/adapter/controlled-dispatch", bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", sdkadapter.ContentTypeJSON)
		resp, err := e.adapterSrv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("JSON controlled-dispatch status=%d body=%s", resp.StatusCode, strings.TrimSpace(string(body)))
		}
		var dispatchResp v1.DispatchResponse
		if err := protojson.Unmarshal(body, &dispatchResp); err != nil || dispatchResp.GetEvidence().GetOutcomeKnowledge() != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED {
			t.Fatalf("unexpected JSON DispatchResponse: %+v err=%v", &dispatchResp, err)
		}

		// 一致性套件验证 sdk/go/kernel.DeciderHandler。
		dh := sdkkernel.DeciderHandler{
			GuaranteeTier: sdkkernel.TierL0Mediated,
			Decide: func(_ context.Context, r *v1.DecideRequest, draft sdkkernel.DraftWriter) (*v1.Proposal, error) {
				_ = draft.SendDelta("go-sdk", "")
				outIntent, err := sdkkernel.NewOutputIntent("out-"+r.GetExecId(), "conf-user", "go-ok")
				if err != nil {
					return nil, err
				}
				return &v1.Proposal{
					ProposalId:       "prop-" + r.GetExecId(),
					ExecId:           r.GetExecId(),
					ExecEpoch:        r.GetExecEpoch(),
					ExpectedStateRev: r.GetStateRev(),
					ConsumedSeq:      r.GetFactsThrough(),
					Barrier:          v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
					Control:          &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
					Intents:          []*v1.EffectIntent{outIntent},
				}, nil
			},
		}
		decSrv := httptest.NewServer(dh.Handler())
		t.Cleanup(decSrv.Close)
		var out bytes.Buffer
		report, err := conformance.Run(ctx, conformance.Options{
			DeciderURL: decSrv.URL,
			Timeout:    10 * time.Second,
			Out:        &out,
		})
		if err != nil || !report.Passed() {
			t.Fatalf("conformance.Run against sdk/go/kernel.DeciderHandler failed: err=%v\n%s", err, out.String())
		}
	})

	t.Run("python_sdk", func(t *testing.T) {
		if _, err := exec.LookPath("uv"); err != nil {
			t.Skip("uv not installed")
		}
		pyDir, err := filepath.Abs("../../../sdk/python")
		if err != nil {
			t.Fatal(err)
		}
		_, dJSON := e.mintControlledDispatch(t, "py-json", false)
		_, dPrep := e.mintControlledDispatch(t, "py-prep", true)

		tmp := t.TempDir()
		cfgPath := filepath.Join(tmp, "cfg.json")
		cfgBytes, err := json.Marshal(map[string]any{
			"base_url":         e.srv.URL,
			"service_token":    e.serviceToken,
			"dispatch_json":    json.RawMessage(marshalDispatchJSON(t, dJSON)),
			"dispatch_prep":    json.RawMessage(marshalDispatchJSON(t, dPrep)),
			"expected_outbox":  outboxIDs,
			"json_adapter_id":  polyJSONAdapterID,
			"json_receiver_id": polyReceiverJSON,
			"json_cap_id":      polyJSONCapID,
			"json_recipient":   polyRecipientJSON,
			"prep_adapter_id":  polyPrepAdapterID,
			"prep_receiver_id": polyReceiverPrep,
			"prep_cap_id":      polyPrepCapID,
			"prep_recipient":   polyRecipientPrep,
			"policy_version":   polyPolicyVersion,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(cfgPath, cfgBytes, 0o600); err != nil {
			t.Fatal(err)
		}

		// 1. 验证 JWKS + ProofGuard（JSON + RequiresPrepare）+ check-execution + OutboxConsumer / AsyncOutboxConsumer。
		pyScript := `
import asyncio, json, sys, urllib.request
from yanshi import (
    AsyncOutboxClient, AsyncOutboxConsumer, ControlledExpectation,
    HTTPExecutionChecker, JWKSVerifier, MemoryCheckpointStore,
    MemoryReceiptDeduper, OutboxClient, OutboxConsumer, OutboxDeletedError, OutboxError, OutboxPartitionError, ProofGuard,
)

cfg = json.load(open(sys.argv[1], encoding="utf-8"))
base = cfg["base_url"]
tok = cfg["service_token"]
with urllib.request.urlopen(base + "/.well-known/yanshi-jwks.json", timeout=10) as resp:
    jwks = json.loads(resp.read().decode("utf-8"))

verifier = JWKSVerifier.from_jwks(jwks)
checker = HTTPExecutionChecker(base + "/v1/internal/effects/check-execution", tok)
deduper = MemoryReceiptDeduper()
guard = ProofGuard(verifier, checker, deduper=deduper)

def expect(prefix, requires_prepare):
    return ControlledExpectation(
        domain="bl",
        audience=cfg[prefix + "_adapter_id"],
        adapter_id=cfg[prefix + "_adapter_id"],
        receiver_id=cfg[prefix + "_receiver_id"],
        spec={
            "capabilityId": cfg[prefix + "_cap_id"],
            "capabilityVersion": "1",
            "canonicalizerVersion": "jcs",
            "requiresPrepare": requires_prepare,
        },
        policy_version=cfg["policy_version"],
        expected_recipient=cfg[prefix + "_recipient"],
        allowed_business_lines=["bl"],
        require_approval=True,
    )

dec_json = guard.authorize_controlled(cfg["dispatch_json"], expect("json", False))
assert dec_json.execution_jti and dec_json.approval_jti
dec_prep = guard.authorize_controlled(cfg["dispatch_prep"], expect("prep", True))
assert dec_prep.execution_jti and dec_prep.approval_jti

# 验证 acheck_execution 对真实 Go check-execution 返回可解析拒绝结果（重放同一投递应为未授权）。
async def check_async():
    d = cfg["dispatch_json"]
    resp = await checker.acheck_execution({
        "requestId": "py-async-replay",
        "sessionId": d["command"]["sessionId"],
        "effectId": d["request"]["effectId"],
        "dispatchEpoch": d["request"]["dispatchEpoch"],
        "deliveryNo": d["request"]["deliveryNo"],
        "executionProof": d["authorization"]["executionProof"],
    })
    assert resp["requestId"] == "py-async-replay"
    assert not resp.get("authorized", False)
    assert resp.get("rejectionCode")

    # AsyncOutboxConsumer 显式从保留期起点读取，二轮拉取 0 重复。
    ac = AsyncOutboxClient(base, "bl", kinds=["output_delivered", "output_blocked"], bearer=lambda: tok)
    acp = MemoryCheckpointStore()
    aconsumer = AsyncOutboxConsumer(ac, acp, start_from_retained=True)
    seen = []
    n1 = await aconsumer.poll_once(lambda _h, evs: seen.extend(e["envelopeId"] for e in evs))
    assert n1 == len(cfg["expected_outbox"]), (n1, cfg["expected_outbox"])
    assert seen == cfg["expected_outbox"], seen
    n2 = await aconsumer.poll_once(lambda _h, evs: seen.extend(e["envelopeId"] for e in evs))
    assert n2 == 0, n2
    # 按 2 条原日志一页恢复，必须跨过内部事件并逐个确认已知会话。
    class Replica:
        def __init__(self):
            self.progress, self.inputs, self.gone = {}, set(), []
        def next_account(self, after): return "" if after else "u"
        def next_known_session(self, after): return "" if after else "ses_v1_000_000_deleted"
        def through_seq(self, sid): return self.progress.get(sid, 0)
        async def apply_facts(self, sid, facts, through):
            assert through > self.through_seq(sid)
            assert all(f["sessionId"] == sid and "effectDispatched" not in f for f in facts)
            if any("inputAccepted" in f for f in facts): self.inputs.add(sid)
            self.progress[sid] = through
        def confirm_deletion(self, sid): self.gone.append(sid)

    replica, progress = Replica(), MemoryCheckpointStore()
    recovery = AsyncOutboxConsumer(ac, progress, limit=2, recovery=replica)
    assert await recovery.poll_once(lambda *args: None) == 0
    assert replica.gone == ["ses_v1_000_000_deleted"]
    for key in ["dispatch_json", "dispatch_prep"]:
        assert cfg[key]["command"]["sessionId"] in replica.inputs
    part = (await ac.discover())["partitions"][0]
    assert progress.load(part["handle"])
    for handle, expected in [(part["handle"], OutboxDeletedError), ("unknown", OutboxPartitionError)]:
        try:
            await ac.facts(handle, part["recoveryToken"], "ses_v1_000_000_deleted")
        except expected:
            continue
        raise AssertionError("expected an explicit point-read error")
    for sid in ["ses_v1_000_000_missing", "ses_v1_000_000_foreign"]:
        try:
            await ac.facts(part["handle"], part["recoveryToken"], sid)
        except OutboxError as exc:
            assert type(exc) is OutboxError
            continue
        raise AssertionError("no confirmation for unknown or foreign sessions")

# 同步 OutboxConsumer 显式从保留期起点读取，二轮拉取 0 重复。
sc = OutboxClient(base, "bl", kinds=["output_delivered", "output_blocked"], bearer=lambda: tok)
scp = MemoryCheckpointStore()
sconsumer = OutboxConsumer(sc, scp, start_from_retained=True)
s_seen = []
sn1 = sconsumer.poll_once(lambda _h, evs: s_seen.extend(e["envelopeId"] for e in evs))
assert sn1 == len(cfg["expected_outbox"]), (sn1, s_seen)
assert s_seen == cfg["expected_outbox"], s_seen
sn2 = sconsumer.poll_once(lambda _h, evs: s_seen.extend(e["envelopeId"] for e in evs))
assert sn2 == 0, sn2

asyncio.run(check_async())
print("py-ok")
`
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, "uv", "run", "python", "-c", pyScript, cfgPath)
		cmd.Dir = pyDir
		out, err := cmd.CombinedOutput()
		if err != nil || !strings.HasSuffix(strings.TrimSpace(string(out)), "py-ok") {
			t.Fatalf("python interop failed: %v\n%s", err, out)
		}

		// 2. 启动真实 Python DeciderApp 并通过 Go decider.Client.HandleDecideStream 验证 NDJSON 流式草稿与提案提交。
		decScript := `
import socket, sys, threading, time, uvicorn
from yanshi import DecideContext, DeciderApp, DraftStream

app = DeciderApp()

@app.decide
async def handle(ctx: DecideContext, draft: DraftStream):
    text = ctx.last_user_text()
    await draft.send_delta(text="py-", reasoning="step1")
    await draft.send_delta(text=text)
    return ctx.proposal().reply("py-" + text).done()

sock = socket.socket()
sock.bind(("127.0.0.1", 0))
port = sock.getsockname()[1]
sock.close()
server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
th = threading.Thread(target=server.run, daemon=True)
th.start()
while not server.started:
    time.sleep(0.02)
print(f"READY http://127.0.0.1:{port}", flush=True)
try:
    sys.stdin.read()
finally:
    server.should_exit = True
    th.join(timeout=5)
`
		decCtx, decCancel := context.WithTimeout(t.Context(), 60*time.Second)
		defer decCancel()
		decCmd := exec.CommandContext(decCtx, "uv", "run", "python", "-c", decScript)
		decCmd.Dir = pyDir
		stdin, err := decCmd.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		stdout, err := decCmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		var stderr bytes.Buffer
		decCmd.Stderr = &stderr
		if err := decCmd.Start(); err != nil {
			t.Fatal(err)
		}
		defer func() {
			_ = stdin.Close()
			decCancel()
			_ = decCmd.Wait()
		}()
		line, err := bufio.NewReader(stdout).ReadString('\n')
		if err != nil || !strings.HasPrefix(line, "READY ") {
			t.Fatalf("python DeciderApp did not start: line=%q err=%v stderr=%s", line, err, stderr.String())
		}
		decURL := strings.TrimSpace(strings.TrimPrefix(line, "READY "))

		dClient := decider.Client{
			URL:     decURL,
			Profile: decider.StandardProfile(decider.TierL0Mediated),
		}
		var deltas []decider.DraftDelta
		prop, err := dClient.HandleDecideStream(decCtx, &v1.DecideRequest{
			SessionId:    "ses_v1_000_000_pydec",
			ExecId:       "ex-py-1",
			BizVersion:   "1",
			ExecEpoch:    1,
			StateRev:     0,
			ConsumedSeq:  0,
			FactsThrough: 1,
			NewFacts: []*v1.Event{{
				SessionId: "ses_v1_000_000_pydec",
				Seq:       1,
				Payload:   &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "ex-py-1", InputId: "in-1", Input: textBlocks("hello")}},
			}},
		}, func(d decider.DraftDelta) {
			deltas = append(deltas, d)
		})
		if err != nil {
			t.Fatalf("HandleDecideStream against python DeciderApp: %v (stderr=%s)", err, stderr.String())
		}
		if len(deltas) != 2 || deltas[0].Text != "py-" || deltas[0].Reasoning != "step1" || deltas[1].Text != "hello" {
			t.Fatalf("unexpected NDJSON deltas: %+v", deltas)
		}
		if prop.GetExecId() != "ex-py-1" || prop.GetControl().GetKind() != v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE || len(prop.GetIntents()) != 1 {
			t.Fatalf("unexpected python proposal: %+v", prop)
		}
		_ = stdin.Close()
		if err := decCmd.Wait(); err != nil {
			t.Fatalf("python DeciderApp exit: %v (stderr=%s)", err, stderr.String())
		}
	})

	t.Run("web_sdk", func(t *testing.T) {
		if os.Getenv("YANSHI_TEST_NODE") == "" {
			t.Skip("YANSHI_TEST_NODE not set")
		}
		webEntry, err := filepath.Abs("../../../sdk/web/dist/src/index.js")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(webEntry); err != nil {
			t.Fatalf("build the web SDK first (cd sdk/web && pnpm test): %v", err)
		}
		_, dJSON := e.mintControlledDispatch(t, "web-json", false)
		_, dPrep := e.mintControlledDispatch(t, "web-prep", true)

		tmp := t.TempDir()
		cfgPath := filepath.Join(tmp, "cfg.json")
		scriptPath := filepath.Join(tmp, "web_interop.mjs")
		cfgBytes, err := json.Marshal(map[string]any{
			"web_sdk_url":      "file://" + webEntry,
			"base_url":         e.srv.URL,
			"service_token":    e.serviceToken,
			"dispatch_json":    json.RawMessage(marshalDispatchJSON(t, dJSON)),
			"dispatch_prep":    json.RawMessage(marshalDispatchJSON(t, dPrep)),
			"expected_outbox":  outboxIDs,
			"json_adapter_id":  polyJSONAdapterID,
			"json_receiver_id": polyReceiverJSON,
			"json_cap_id":      polyJSONCapID,
			"json_recipient":   polyRecipientJSON,
			"prep_adapter_id":  polyPrepAdapterID,
			"prep_receiver_id": polyReceiverPrep,
			"prep_cap_id":      polyPrepCapID,
			"prep_recipient":   polyRecipientPrep,
			"policy_version":   polyPolicyVersion,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(cfgPath, cfgBytes, 0o600); err != nil {
			t.Fatal(err)
		}
		jsScript := `
import assert from "node:assert/strict";
import fs from "node:fs";

const cfg = JSON.parse(fs.readFileSync(process.argv[2], "utf8"));
const sdk = await import(cfg.web_sdk_url);
const base = cfg.base_url;
const tok = cfg.service_token;

const jwksResp = await fetch(base + "/.well-known/yanshi-jwks.json");
assert.equal(jwksResp.status, 200);
const jwks = await jwksResp.json();
const verifier = await sdk.JwksVerifier.fromJwks(jwks);
const checker = new sdk.HttpExecutionChecker(base + "/v1/internal/effects/check-execution", tok);
const deduper = new sdk.MemoryReceiptDeduper();
const guard = new sdk.ProofGuard(verifier, checker, () => Date.now(), 2000, deduper);

function expect(prefix, requiresPrepare) {
  return {
    domain: "bl",
    audience: cfg[prefix + "_adapter_id"],
    adapterId: cfg[prefix + "_adapter_id"],
    receiverId: cfg[prefix + "_receiver_id"],
    spec: {
      capabilityId: cfg[prefix + "_cap_id"],
      capabilityVersion: "1",
      canonicalizerVersion: "jcs",
      requiresPrepare,
    },
    policyVersion: cfg.policy_version,
    expectedRecipient: cfg[prefix + "_recipient"],
    allowedBusinessLines: ["bl"],
    requireApproval: true,
  };
}

const client = new sdk.OutboxClient({ baseUrl: base, businessLine: "bl", kinds: ["output_delivered", "output_blocked"], bearer: () => tok });
const cp = new sdk.MemoryOutboxCheckpointStore();
const consumer = new sdk.OutboxConsumer(client, cp, {startFromRetained:true});
const seen = [];
const n1 = await consumer.pollOnce((_h, evs) => {
  for (const ev of evs) seen.push(ev.envelopeId);
});
assert.equal(n1, cfg.expected_outbox.length);
assert.deepEqual(seen, cfg.expected_outbox);
const n2 = await consumer.pollOnce((_h, evs) => {
  for (const ev of evs) seen.push(ev.envelopeId);
});
assert.equal(n2, 0);
const inputs = new Set(), gone = [], through = new Map();
const progress = new sdk.MemoryOutboxCheckpointStore();
const recovery = new sdk.OutboxConsumer(client, progress, {limit:2, recovery:{
  nextAccount: after => after ? "" : "u",
  nextKnownSession: after => after ? "" : "ses_v1_000_000_deleted",
  throughSeq: sid => through.get(sid) ?? "0",
  applyFacts: (sid, facts, next) => {
    assert.ok(BigInt(next) > BigInt(through.get(sid) ?? "0"));
    assert.ok(facts.every(f => f.sessionId === sid && !f.effectDispatched));
    if (facts.some(f => f.inputAccepted)) inputs.add(sid);
    through.set(sid, next);
  },
  confirmDeletion: async sid => {gone.push(sid);},
}});
assert.equal(await recovery.pollOnce(() => {}), 0);
assert.deepEqual(gone, ["ses_v1_000_000_deleted"]);
for (const key of ["dispatch_json","dispatch_prep"]) assert.ok(inputs.has(cfg[key].command.sessionId));
const part = (await client.discover()).partitions[0];
assert.ok(progress.load(part.handle));
await assert.rejects(client.facts(part.handle, part.recoveryToken, "ses_v1_000_000_deleted"), sdk.OutboxDeletedError);
await assert.rejects(client.facts("unknown", part.recoveryToken, "ses_v1_000_000_deleted"), sdk.OutboxPartitionError);

for (const sid of ["ses_v1_000_000_missing", "ses_v1_000_000_foreign"]) {
  await assert.rejects(client.facts(part.handle, part.recoveryToken, sid), e => e.constructor === sdk.OutboxError && e.status === 404);
}

let dispatchCalls = 0;
const jsonExp = expect("json", false);
const adapterApp = new sdk.AdapterApp({
  descriptors: [{
    adapterId: cfg.json_adapter_id,
    receiverId: cfg.json_receiver_id,
    businessLines: ["bl"],
    recipient: cfg.json_recipient,
    resource: "res://json",
    spec: jsonExp.spec,
  }],
  guard,
  expectation: () => jsonExp,
  token: "web-adapter-tok",
  onDispatch: (req, decision) => {
    dispatchCalls++;
    assert.ok(decision.executionJti && decision.approvalJti);
    return {
      evidence: {
        receiverReceiptId: "ts-rcpt-" + (req.request?.effectId ?? ""),
        outcomeKnowledge: sdk.OutcomeKnowledge.SUCCEEDED,
      },
    };
  },
});
const adapterAuth = { "x-yanshi-adapter-token": "web-adapter-tok", "Content-Type": "application/json" };
const protoResp = await adapterApp.fetch(new Request("http://adapter.local/v1/adapter/controlled-dispatch", {
  method: "POST",
  headers: { "x-yanshi-adapter-token": "web-adapter-tok", "Content-Type": "application/x-protobuf" },
  body: new Uint8Array([1, 2, 3]),
}));
assert.equal(protoResp.status, 415);

const dupResp = await adapterApp.fetch(new Request("http://adapter.local/v1/adapter/controlled-dispatch", {
  method: "POST",
  headers: adapterAuth,
  body: '{"protocolVersion":1,"protocolVersion":1}',
}));
assert.equal(dupResp.status, 400);

const okResp = await adapterApp.fetch(new Request("http://adapter.local/v1/adapter/controlled-dispatch", {
  method: "POST",
  headers: adapterAuth,
  body: JSON.stringify(cfg.dispatch_json),
}));
assert.equal(okResp.status, 200);
assert.equal(dispatchCalls, 1);
const okBody = await okResp.json();
assert.equal(okBody.evidence?.outcomeKnowledge, "OUTCOME_KNOWLEDGE_SUCCEEDED");

// Replay against real Go CheckExecution rejects consumed delivery_no with 403;
// replay reaching the shared MemoryReceiptDeduper rejects duplicate JTI with 409.
const onlineReplayResp = await adapterApp.fetch(new Request("http://adapter.local/v1/adapter/controlled-dispatch", {
  method: "POST",
  headers: adapterAuth,
  body: JSON.stringify(cfg.dispatch_json),
}));
assert.equal(onlineReplayResp.status, 403);
assert.equal(dispatchCalls, 1);

const dedupeGuard = new sdk.ProofGuard(
  verifier,
  {
    checkExecution: async (req) => ({
      requestId: req.requestId,
      authorized: true,
      revocationEpoch: Number(cfg.dispatch_json.authorization?.revocationEpoch ?? 0),
      validUntil: new Date(Date.now() + 5000).toISOString(),
    }),
  },
  () => Date.now(),
  2000,
  deduper,
);
const dedupeApp = new sdk.AdapterApp({
  descriptors: [jsonExp.spec],
  guard: dedupeGuard,
  expectation: () => jsonExp,
  token: "web-adapter-tok",
  onDispatch: () => {
    throw new Error("replayed dispatch must not execute");
  },
});
const replayConflictResp = await dedupeApp.fetch(new Request("http://adapter.local/v1/adapter/controlled-dispatch", {
  method: "POST",
  headers: adapterAuth,
  body: JSON.stringify(cfg.dispatch_json),
}));
assert.equal(replayConflictResp.status, 409);
assert.equal(dispatchCalls, 1);

const decPrep = await guard.authorizeControlled(cfg.dispatch_prep, expect("prep", true));
assert.ok(decPrep.executionJti && decPrep.approvalJti);
console.log("web-ok");
`
		if err := os.WriteFile(scriptPath, []byte(jsScript), 0o600); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, "node", scriptPath, cfgPath)
		out, err := cmd.CombinedOutput()
		if err != nil || !strings.HasSuffix(strings.TrimSpace(string(out)), "web-ok") {
			t.Fatalf("web interop failed: %v\n%s", err, out)
		}
	})
}
