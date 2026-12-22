package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"

	"yanshi/internal/commandconfig"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/oneshot"
	"yanshi/internal/artifact/fsblob"
	"yanshi/internal/eval"
	"yanshi/internal/model"
	"yanshi/internal/model/codex"
	"yanshi/internal/realtime/volc"
)

// evalCmd 运行评测集并与基线比较（docs/guides/evaluation.md）；出现回归时以非零状态退出。
func evalCmd(args []string) error {
	fs := flag.NewFlagSet("eval", flag.ExitOnError)
	suite := fs.String("suite", "evals", "评测用例目录")
	agentDirs := fs.String("agents", "agents", "AgentDef 目录，多个目录以逗号分隔")
	var loops, deviceResults, candidates commandconfig.Pairs
	fs.Var(&candidates, "agent-candidate", "评测指定 AgentDef 候选版本（名称=版本，可重复），其他 Agent 保持默认版本")
	fs.Var(&deviceResults, "loop-device-results", "准许指定循环接收非敏感设备文本结果（循环名=工具名,工具名；每个循环单独指定）")
	fs.Var(&loops, "loop", "把外部循环接到正在运行的服务（名称=URL，可重复；ADR-0063）。AgentDef 指向未接上的循环的用例跳过")
	loopEndpoint := fs.String("loop-endpoint-addr", eval.DefaultLoopEndpointAddr,
		"评测模型端点的监听地址：外部服务把模型的 base URL 配成 http://<地址>/v1/loop、以每步请求的 step_token 为 API key")
	oneshotDirs := fs.String("oneshots", "oneshots", "单次调用声明目录，多个目录以逗号分隔")
	oneshotVersion := fs.String("oneshot-version", "", "评测该单次调用版本而不是稳定版本")
	caseGlob := fs.String("case", "*", "只运行名称匹配的用例（glob，多个模式以逗号分隔）")
	smoke := fs.Bool("smoke", false, "协议集成冒烟：默认单次运行、不读写基线，任一未跳过用例失败即返回非零")
	trials := fs.Int("trials", 0, "覆盖每个用例的运行次数")
	agentVersion := fs.String("agent-version", "", "评测该 AgentDef 版本而不是稳定版本（灰度前的评测门槛）")
	providersPath := fs.String("providers", "", "附加 OpenAI 兼容模型提供商的 YAML 配置文件")
	modelOverride := fs.String("model", "", "替换被评测 AgentDef 与单次调用的模型（provider/model），用于比较模型")
	judgeModel := fs.String("judge", commandconfig.EnvOr("YANSHI_JUDGE_MODEL", "codex/gpt-6.1-sol:high"), "评分模型（与被评测模型不同系列，ADR-0018）；codex/<模型>:<推理强度> 经本机已登录的 Codex CLI 调用")
	embedModel := fs.String("embedding-model", os.Getenv("YANSHI_EMBEDDING_MODEL"), "Memory 检索用的嵌入模型")
	// none 时跳过需要沙箱的用例；-sandbox-runtime / -sandbox k8s 用于在隔离运行时下评测（ADR-0053）。
	sbx := commandconfig.AddSandboxFlags(fs)
	parallel := fs.Int("parallel", 4, "同时运行的次数")
	baselinePath := fs.String("baseline", "", "基线文件；默认 <suite>/baselines/<被评测模型或 default>.json")
	update := fs.Bool("update-baseline", false, "用本次结果更新基线（有意的效果变化，随代码提交）")
	outDir := fs.String("out", "eval-results", "报告输出目录")
	keepLogs := fs.Bool("logs", false, "同时保存每次运行的 Session 日志（<out>/<时间>/logs/），查看压缩摘要与调用过程")
	_ = fs.Parse(args)
	if *smoke && *update {
		return errors.New("-smoke cannot be used with -update-baseline")
	}
	if *smoke && *trials == 0 {
		*trials = 1
	}

	startRevision := readSourceRevision()
	providers, err := commandconfig.LoadProviders(*providersPath)
	if err != nil {
		return err
	}
	limits, err := providers.ModelLimits(commandconfig.DefaultModelLimits, false, nil)
	if err != nil {
		return err
	}
	agents, agentFiles, err := agentdef.LoadDirs(strings.Split(*agentDirs, ","))
	if err != nil {
		return err
	}
	rel, _, err := agentFiles.Load()
	if err != nil {
		return err
	}
	agents.SetReleases(rel)
	shots, shotFiles, err := oneshot.LoadDirs(strings.Split(*oneshotDirs, ","))
	if err != nil {
		return err
	}
	shotReleases, _, err := shotFiles.Load()
	if err != nil {
		return err
	}
	shots.SetReleases(shotReleases)
	all, err := eval.LoadSuite(*suite)
	if err != nil {
		return err
	}
	cases, err := selectCases(all, *caseGlob, *suite)
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	gw := providers.Gateway(logger, commandconfig.DefaultModelLimits, limits, nil)
	// 评分模型经本机的 Codex CLI 调用（只用于评测，serve 不注册）。
	gw.Register("codex", codex.Provider{})
	cfg := eval.Config{Agents: agents, Oneshots: shots, OneshotVersion: *oneshotVersion, Model: gw, Judge: *judgeModel, EmbedModel: *embedModel,
		ModelOverride: *modelOverride, AgentVersion: *agentVersion, AgentCandidates: candidates, Trials: *trials, Parallel: *parallel, Logger: logger,
		Loops: loops, LoopEndpointAddr: *loopEndpoint,
		Progress: func(name string, trial int, passed bool) {
			mark := "✓"
			if !passed {
				mark = "✗"
			}
			fmt.Fprintf(os.Stderr, "%s %s #%d\n", mark, name, trial+1)
		}}
	cfg.LoopDeviceResults = make(map[string][]string, len(deviceResults))
	for name, list := range deviceResults {
		cfg.LoopDeviceResults[name] = strings.Split(list, ",")
	}
	if err := sbx.Validate(); err != nil {
		return err
	}
	if sbx.Enabled() {
		// k8s 打包的工作区放在评测自己的临时目录，评测结束即删除。
		wsDir, err := os.MkdirTemp("", "yanshi-eval-ws-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(wsDir)
		if cfg.Sandbox, err = sbx.Provider(context.Background(), fsblob.Store{Dir: wsDir}); err != nil {
			return fmt.Errorf("sandbox: %w", err)
		}
	}
	// Call 用例（ADR-0076）：实时语音模型与语音合成共用 VOLC_SPEECH_API_KEY，未设置时跳过。
	if key := os.Getenv("VOLC_SPEECH_API_KEY"); key != "" {
		cfg.Realtime = commandconfig.RealtimeGateway(logger)
		cfg.Speak = func(ctx context.Context, text string) ([]byte, error) { return volc.Synthesize(ctx, key, "", text) }
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	start := time.Now()
	dir := filepath.Join(*outDir, start.Format("20060102-150405"))
	if *keepLogs {
		cfg.LogDir = filepath.Join(dir, "logs")
	}
	rep, err := eval.Run(ctx, cfg, cases)
	if err != nil {
		return err
	}
	if n := len(rep.LeakedSandboxes); n > 0 {
		fmt.Fprintf(os.Stderr, "warning: %d sandboxes could not be destroyed (docker ps --filter label=yanshi.sandbox): %s\n",
			n, strings.Join(rep.LeakedSandboxes, " "))
	}

	stampProvenance(rep, providers, startRevision)
	if *smoke {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
		md := rep.Markdown(nil, nil)
		if err := rep.WriteJSON(filepath.Join(dir, "report.json")); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, "report.md"), []byte(md), 0o644); err != nil {
			return err
		}
		fmt.Println(md)
		fmt.Printf("报告：%s（%s）\n", dir, time.Since(start).Round(time.Second))
		ran := 0
		var failed []string
		for _, c := range rep.Cases {
			if c.Skipped != "" {
				continue
			}
			ran++
			if c.Passed < c.Trials {
				failed = append(failed, fmt.Sprintf("%s (%d/%d)", c.Name, c.Passed, c.Trials))
			}
		}
		if ran == 0 {
			return errors.New("smoke: all selected cases were skipped")
		}
		if len(failed) > 0 {
			return fmt.Errorf("smoke: %d case(s) failed: %s", len(failed), strings.Join(failed, ", "))
		}
		return nil
	}
	if *baselinePath == "" {
		name := "default"
		if *modelOverride != "" {
			name = regexp.MustCompile(`[^a-zA-Z0-9.-]+`).ReplaceAllString(*modelOverride, "_")
		}
		*baselinePath = filepath.Join(*suite, "baselines", name+".json")
	}
	rep.Baseline = *baselinePath
	baseline, err := eval.LoadReport(*baselinePath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	var regressions []string
	if baseline != nil {
		regressions = eval.Compare(baseline, rep)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	md := rep.Markdown(baseline, regressions)
	if err := rep.WriteJSON(filepath.Join(dir, "report.json")); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "report.md"), []byte(md), 0o644); err != nil {
		return err
	}
	fmt.Println(md)
	fmt.Printf("报告：%s（%s）\n", dir, time.Since(start).Round(time.Second))
	if *update {
		if err := os.MkdirAll(filepath.Dir(*baselinePath), 0o755); err != nil {
			return err
		}
		// 只运行了部分用例（-case）时并入原基线，不丢失其余用例的基线。
		merged, skipped := eval.MergeBaseline(baseline, rep)
		if err := merged.WriteJSON(*baselinePath); err != nil {
			return err
		}
		fmt.Printf("已更新基线：%s\n", *baselinePath)
		if len(skipped) > 0 {
			fmt.Printf("以下用例因评测设施失败（如评分模型不可用）未写入基线，保留原值：%v\n", skipped)
		}
		return nil
	}
	if baseline == nil {
		fmt.Printf("没有基线（%s）；确认结果后用 -update-baseline 建立。\n", *baselinePath)
	}
	if len(regressions) > 0 {
		// 报告很长，模型不同的提醒在结尾再给一次。
		if w := eval.ModelDrift(baseline, rep); w != "" {
			fmt.Println(w)
		}
		return fmt.Errorf("%d regression(s) against %s", len(regressions), *baselinePath)
	}
	return nil
}

// selectCases 按逗号分隔的 glob 列表筛选用例，按套件原顺序去重；每段模式至少命中一条用例，避免拼写错误静默漏跑。
func selectCases(all []*eval.Case, pattern, suite string) ([]*eval.Case, error) {
	var patterns []string
	for _, raw := range strings.Split(pattern, ",") {
		seg := strings.TrimSpace(raw)
		if seg == "" {
			continue
		}
		if _, err := path.Match(seg, ""); err != nil {
			return nil, fmt.Errorf("invalid -case pattern %q: %w", seg, err)
		}
		patterns = append(patterns, seg)
	}
	if len(patterns) == 0 {
		return nil, fmt.Errorf("no cases match %q in %s", pattern, suite)
	}
	matched := make([]bool, len(all))
	for _, seg := range patterns {
		hits := 0
		for i, c := range all {
			if ok, _ := path.Match(seg, c.Name); ok {
				matched[i] = true
				hits++
			}
		}
		if hits == 0 {
			return nil, fmt.Errorf("no cases match %q in %s", seg, suite)
		}
	}
	var cases []*eval.Case
	for i, c := range all {
		if matched[i] {
			cases = append(cases, c)
		}
	}
	return cases, nil
}

// exportCaseCmd 把一个 Session 的用户输入导出为评测用例骨架（docs/guides/evaluation.md）。
// 骨架需要人工补充断言，并在取得用户同意、完成脱敏后才能加入评测集。
func exportCaseCmd(args []string) error {
	fs := flag.NewFlagSet("export-case", flag.ExitOnError)
	server := fs.String("server", "http://127.0.0.1:8080", "yanshi 服务地址")
	sid := fs.String("session", "", "Session ID")
	name := fs.String("name", "exported", "用例名")
	tf := commandconfig.AddTokenFlags(fs)
	_ = fs.Parse(args)
	if *sid == "" {
		return errors.New("-session is required")
	}
	// 导出由业务线服务端执行：-key 时签发服务令牌（不带 EndUser）。
	token, _, err := tf.Source("", "")
	if err != nil {
		return err
	}
	req, _ := http.NewRequest(http.MethodGet, strings.TrimRight(*server, "/")+"/v1/sessions/"+*sid+"/events", nil)
	if token != nil {
		t, err := token(context.Background())
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+t)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("export: %s %s", resp.Status, b)
	}
	var body struct {
		Events []json.RawMessage `json:"events"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return err
	}
	fmt.Printf("# 由 Session %s 导出的用例骨架。加入评测集之前：\n#   1. 确认已取得用户同意，并删除或替换全部个人信息（姓名、联系方式、地址等）；\n#   2. 为每一轮补充 expect 断言；设备文件按虚拟设备的格式另行准备（setup.device.files）。\n", *sid)
	fmt.Printf("name: %s\ndescription: \"\"\ntrials: 3\nturns:\n", *name)
	for _, raw := range body.Events {
		e := &v1.Event{}
		if protojson.Unmarshal(raw, e) != nil {
			continue
		}
		var input []*v1.ContentBlock
		switch p := e.GetPayload().(type) {
		case *v1.Event_RunRequested:
			input = p.RunRequested.GetInput()
		case *v1.Event_Steered:
			input = p.Steered.GetInput()
		default:
			continue
		}
		q, _ := json.Marshal(model.Text(input))
		fmt.Printf("  - input: %s\n    expect: {}\n", q)
	}
	return nil
}
