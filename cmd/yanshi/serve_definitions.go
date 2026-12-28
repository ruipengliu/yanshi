package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// loadServeTargets 从逗号分隔的目录加载 L0 Execution Target 注册表。
// 当使用默认目录 "targets" 且目录不存在时返回空注册表，便于纯运维或按需接入启动；
// 显式指定的目录不存在时立即报错。
func loadServeTargets(dirsSpec string, explicit bool) (*target.MemRegistry, error) {
	reg, err := target.NewRegistry()
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(dirsSpec) == "" {
		return reg, nil
	}
	for _, raw := range strings.Split(dirsSpec, ",") {
		dir := strings.TrimSpace(raw)
		if dir == "" {
			continue
		}
		info, err := os.Stat(filepath.Clean(dir)) //nolint:gosec // G703: operator-supplied CLI config path
		if err != nil {
			if errors.Is(err, os.ErrNotExist) && !explicit && dir == "targets" {
				continue
			}
			return nil, errors.New("load targets failed, check the -targets directory and definitions")
		}
		if !info.IsDir() {
			return nil, errors.New("-targets must name a directory")
		}
		loaded, err := target.LoadDir(dir)
		if err != nil {
			return nil, errors.New("load targets failed, check the -targets directory and definitions")
		}
		for _, t := range loaded.ListAll("") {
			if err := reg.Register(t); err != nil {
				return nil, errors.New("cannot register -targets definitions, check for duplicate versions")
			}
		}
	}
	return reg, nil
}

// validateServeTargets 校验目标注册表在当前角色与生产模式下是否具备必需的签名密钥。
func validateServeTargets(cfg *serveConfig, targets *target.MemRegistry, kernelKeys *auth.KernelKeyring, logger *slog.Logger) error {
	if cfg.production {
		approvals := approvalSignerDomains(kernelKeys)
		for _, t := range targets.ListAll("") {
			if cfg.roles["gateway"] && !approvals[t.BusinessLine] {
				return fmt.Errorf("-production requires a signing key in -kernel-approval-keys for business line %q", t.BusinessLine)
			}
			if cfg.workerHandles(t.BusinessLine) && !kernelKeys.CanSignExecutionProof(t.BusinessLine) {
				return fmt.Errorf("-production requires a signing key in -kernel-execution-keys for business line %q", t.BusinessLine)
			}
		}
	}
	if cfg.authMode == "jwt" {
		if err := checkTargetStepKeys(targets, kernelKeys, cfg.roles, cfg.production, logger); err != nil {
			return err
		}
	}
	return nil
}

// reloadServeTargets 从磁盘重新加载并校验 -targets；校验失败时保留原快照并累加 ReleaseReloadErrors。
func reloadServeTargets(cfg *serveConfig, setup *runtimeSetup, logger *slog.Logger) error {
	reject := func(err error) error {
		metrics.ReleaseReloadErrors.WithLabelValues().Inc()
		if logger != nil {
			logger.Warn("targets config reload rejected", "err_code", tracing.ErrorCode(err))
		}
		return err
	}
	next, err := loadServeTargets(cfg.targetsDirs, cfg.targetsExplicit)
	if err != nil {
		return reject(err)
	}
	if setup.devTarget != nil {
		if _, err := next.Resolve(setup.devTarget.BusinessLine, setup.devTarget.ID, setup.devTarget.Version); errors.Is(err, target.ErrNotFound) {
			if err := next.Register(setup.devTarget); err != nil {
				return reject(err)
			}
		}
	}
	if err := validateServeTargets(cfg, next, setup.kernelKeys, logger); err != nil {
		return reject(err)
	}
	if err := setup.targets.Reload(next); err != nil {
		return reject(err)
	}
	if logger != nil {
		logger.Info("targets config reloaded", "active_targets", len(setup.targets.List("")))
	}
	return nil
}

// shouldStartDevDecider 仅在默认本地开发模式且磁盘无 targets/ 目录时启用内置回环 Decider。
func shouldStartDevDecider(cfg *serveConfig, targets *target.MemRegistry) bool {
	if cfg.authMode != "none" || cfg.storageKind != "memory" || cfg.production || cfg.targetsExplicit {
		return false
	}
	if !cfg.roles["gateway"] && !cfg.roles["worker"] {
		return false
	}
	if strings.TrimSpace(cfg.targetsDirs) != "targets" || targets == nil || len(targets.ListAll("")) > 0 {
		return false
	}
	_, err := os.Stat("targets")
	return errors.Is(err, os.ErrNotExist)
}

// startDevDecider 启动内置的纯回环 HTTP v2 Decider，提供默认 target "assistant"（业务线 "dev"）。
// 返回已注册目标定义与停机清理函数。
func startDevDecider() (*target.Target, func(), error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, nil, fmt.Errorf("dev decider listen: %w", err)
	}
	mux := http.NewServeMux()
	mux.Handle("POST /negotiate", decider.StandardProfile(decider.TierL0Mediated).HTTPHandler())
	mux.HandleFunc("POST /decide", handleDevDecide)
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 60 * time.Second}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ln)
	}()
	closeFn := func() {
		shutdownHTTP(srv, 5*time.Second)
		<-done
	}
	t := &target.Target{
		BusinessLine: "dev",
		ID:           "assistant",
		Version:      "1",
		Default:      true,
		Decider: target.DeciderEndpoint{
			URL:           "http://" + ln.Addr().String(),
			Timeout:       30 * time.Second,
			GuaranteeTier: decider.TierL0Mediated,
			Streaming:     true,
		},
	}
	return t, closeFn, nil
}

func handleDevDecide(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, decider.MaxHTTPBody+1))
	if err != nil || len(raw) > decider.MaxHTTPBody {
		http.Error(w, "invalid decide request size", http.StatusBadRequest)
		return
	}
	var req v2.DecideRequest
	if err := protojson.Unmarshal(raw, &req); err != nil {
		http.Error(w, "invalid decide request", http.StatusBadRequest)
		return
	}
	if err := v2.ValidateDecide(&req); err != nil {
		http.Error(w, err.Error(), http.StatusUnprocessableEntity)
		return
	}
	if err := v2.ValidateFactConstraints(&req, nil); err != nil {
		http.Error(w, err.Error(), http.StatusUnprocessableEntity)
		return
	}
	text, recipient, hasInput := extractLatestDevInput(req.GetNewFacts())
	reply := ""
	var intents []*v2.EffectIntent
	if hasInput {
		if text == "" {
			reply = "ready"
		} else {
			reply = "echo: " + text
		}
		intent, err := buildDevOutputIntent(
			"dev-out-"+req.GetExecId()+"-"+strconv.FormatUint(req.GetStateRev(), 10),
			recipient,
			reply,
		)
		if err != nil {
			http.Error(w, "failed to build output intent", http.StatusInternalServerError)
			return
		}
		intents = []*v2.EffectIntent{intent}
	}
	prop := &v2.Proposal{
		ProposalId:       "dev-" + req.GetExecId() + "-" + strconv.FormatUint(req.GetStateRev(), 10),
		ExecId:           req.GetExecId(),
		ExecEpoch:        req.GetExecEpoch(),
		ExpectedStateRev: req.GetStateRev(),
		ConsumedSeq:      req.GetFactsThrough(),
		Barrier:          v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Intents:          intents,
		Control:          &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
	}
	propBytes, err := protojson.Marshal(prop)
	if err != nil {
		http.Error(w, "failed to encode proposal", http.StatusInternalServerError)
		return
	}
	if strings.Contains(r.Header.Get("Accept"), decider.ContentTypeNDJSON) {
		w.Header().Set("Content-Type", decider.ContentTypeNDJSON)
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		if reply != "" {
			delta, err := json.Marshal(struct {
				Delta decider.DraftDelta `json:"delta"`
			}{Delta: decider.DraftDelta{Text: reply}})
			if err == nil {
				_, _ = w.Write(append(delta, '\n'))
				if flusher != nil {
					flusher.Flush()
				}
			}
		}
		_, _ = w.Write([]byte(`{"proposal":`))
		_, _ = w.Write(propBytes)
		_, _ = w.Write([]byte("}\n"))
		if flusher != nil {
			flusher.Flush()
		}
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(propBytes)
}

func extractLatestDevInput(facts []*v2.Event) (text, recipient string, ok bool) {
	recipient = "dev"
	for _, ev := range facts {
		in := ev.GetInputAccepted()
		if in == nil {
			continue
		}
		ok = true
		if u := strings.TrimSpace(ev.GetEnvelope().GetEndUser()); u != "" {
			recipient = u
		}
		var parts []string
		for _, block := range in.GetInput() {
			if tb := block.GetText(); tb != nil && tb.GetText() != "" {
				parts = append(parts, tb.GetText())
			}
		}
		text = strings.Join(parts, "\n")
	}
	return text, recipient, ok
}

func buildDevOutputIntent(intentID, recipient, text string) (*v2.EffectIntent, error) {
	params, err := json.Marshal(map[string]string{
		"text":        text,
		"speech_text": text,
	})
	if err != nil {
		return nil, err
	}
	sha, err := jcs.ParamsSHA256(params)
	if err != nil {
		return nil, err
	}
	return &v2.EffectIntent{
		IntentId:          intentID,
		Kind:              v2.EffectKind_EFFECT_KIND_OUTPUT,
		CapabilityId:      "output",
		CapabilityVersion: "v1",
		Recipient:         recipient,
		Resource:          "output://" + recipient + "/" + intentID,
		ParamsJson:        params,
		SpeechText:        text,
		SafetyProjection: &v2.SafetyProjection{
			Recipient:     recipient,
			PayloadSha256: sha,
			Texts:         []string{text},
		},
	}, nil
}
