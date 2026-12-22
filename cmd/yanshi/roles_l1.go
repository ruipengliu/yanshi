package main

import (
	"context"
	"crypto/subtle"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/bridge"
	"yanshi/internal/agent/stdloop"
	"yanshi/internal/app"
	"yanshi/internal/commandconfig"
	"yanshi/internal/extloop"
	"yanshi/internal/model"
	"yanshi/internal/model/echo"
	"yanshi/internal/model/openaicompat"
	"yanshi/internal/runtime/decisionstep"
)

const builtinL1Workflow = "yanshi/l1/v1"

func l1ListenAddr(roles map[string]bool, addr, token string) (string, error) {
	if !roles["l1"] {
		if addr != "" {
			return "", errors.New("-l1-addr requires l1 role")
		}
		return "", nil
	}
	if len(roles) == 1 && addr == "" {
		addr = "127.0.0.1:8082"
	}
	if addr != "" && !loopback(addr) && token == "" {
		return "", errors.New("non-loopback -l1-addr requires YANSHI_L1_TOKEN")
	}
	return addr, nil
}

func l1Mux(agents *agentdef.Registry, kernelURL, bridgeURL, token string, logger *slog.Logger) (http.Handler, error) {
	for _, address := range []string{kernelURL, bridgeURL} {
		if address == "" {
			continue
		}
		u, err := url.Parse(address)
		if err != nil || u.User != nil || u.Host == "" || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "http" && u.Scheme != "https") {
			return nil, errors.New("L1 upstream requires an HTTP(S) URL without credentials, query or fragment")
		}
	}
	runner := orchestrator.Runner{Workflow: (&orchestrator.Workflow{
		BizVersion: builtinL1Workflow, BizStateVersion: "1",
	}).Step("acknowledge", func(step *orchestrator.StepContext) error {
		return step.Set("initial_facts_through", step.Request.GetFactsThrough())
	}).Step("complete", func(step *orchestrator.StepContext) error {
		if !step.Completed("acknowledge") {
			return errors.New("workflow checkpoint was not restored")
		}
		return step.Done()
	})}
	remoteModel := *openaicompat.DefaultClient
	remoteModel.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	var external bridge.Client
	if bridgeURL != "" {
		legacy := &extloop.Client{Server: extloop.Server{URL: bridgeURL, Timeout: extloop.DefaultTimeout}}
		external = bridge.Client{
			URL: bridgeURL, Legacy: legacy.DecideWire, Profile: bridge.StandardProfile(""),
			Audit: func(ctx context.Context, a bridge.Audit) {
				logger.InfoContext(ctx, "external execution decision", "session", a.SessionID, "execution", a.ExecID,
					"guarantee_tier", a.GuaranteeTier, bridge.UnmanagedEffects, a.UnmanagedSideEffectsPossible)
			},
		}
	}
	decide := orchestrator.DecideFunc(func(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
		switch req.GetOptionalMeta()["entry"] {
		case "stdloop", "":
			if req.GetBizVersion() == builtinL1Workflow {
				return runner.HandleDecide(ctx, req)
			}
		default:
			return nil, errors.New("unknown L1 decision entry")
		}
		meta := req.GetOptionalMeta()
		def, err := agents.Get(&v1.AgentRef{Name: meta["agent_name"], Version: meta["agent_version"]})
		if err != nil || def.Loop != nil || def.Version != req.GetBizVersion() || !slices.Equal(req.GetAllowedModels(), app.ExecutionModels(def)) {
			return nil, errors.New("invalid standard loop configuration")
		}
		// 自定义提供商的后缀由内核解析，L1 必须把授权中的引用完整转发。
		preserveModelID := slices.ContainsFunc(req.GetAllowedModels(), func(ref string) bool {
			return !commandconfig.IsBuiltinModelRef(ref)
		})
		provider := model.Provider(&openaicompat.Provider{
			BaseURL: strings.TrimRight(kernelURL, "/") + extloop.ModelBasePath, APIKey: req.GetStepToken(), Client: &remoteModel,
			PreserveModelID: preserveModelID,
		})
		if strings.HasPrefix(def.Model, "echo/") && kernelURL == "" {
			gw := model.NewGateway()
			gw.Register("echo", echo.Provider{})
			provider = gw
		} else if kernelURL == "" || req.GetStepToken() == "" {
			return nil, errors.New("standard loop requires a kernel model endpoint and step token")
		}
		loop := stdloop.Loop{Model: provider, Resolve: func(_ context.Context, request *v1.DecideRequest) (decisionstep.Step, error) {
			return stdloop.FactStep(request, def.Instructions, def.Context), nil
		}}
		return loop.HandleDecide(ctx, req)
	})
	profile := bridge.StandardProfile(bridge.TierL0Mediated)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	protected := func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if token != "" && subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			w.Header().Set("Cache-Control", "no-store")
			h.ServeHTTP(w, r)
		})
	}
	mux.Handle("POST /v1/l1/negotiate", protected(profile.HTTPHandler()))
	mux.Handle("POST /v1/l1/decide", protected(orchestrator.HTTPHandler(decide, nil)))
	if bridgeURL != "" {
		checkpoint := bridge.StandardProfile(bridge.TierStepCheckpoint)
		mux.Handle("POST /v1/l1/bridge/negotiate", protected(checkpoint.HTTPHandler()))
		mux.Handle("POST /v1/l1/bridge/decide", protected(orchestrator.HTTPHandler(orchestrator.DecideFunc(
			func(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
				ctx, cancel := context.WithTimeout(ctx, extloop.DefaultTimeout)
				defer cancel()
				p, err := external.HandleDecide(ctx, req)
				if err != nil {
					return nil, err
				}
				if p.OptionalMeta == nil {
					p.OptionalMeta = map[string]string{}
				}
				p.OptionalMeta[bridge.UnmanagedEffects] = "true"
				return p, nil
			}), nil)))
	}
	return mux, nil
}

func runL1Server(ctx context.Context, addr string, handler http.Handler) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	return serveRoles(ctx, stop, roleServer{"l1", ln, l1Server(handler)})
}

func l1Server(handler http.Handler) *http.Server {
	return &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 10 * time.Second}
}
