GOBIN := $(shell go env GOPATH)/bin
# 与 docker-compose.yml 一致的开发数据库。
export YANSHI_TEST_PG ?= postgres://yanshi:yanshi@127.0.0.1:54329/yanshi?sslmode=disable
# 沙箱测试使用本机 Docker；对象存储测试使用 docker compose 中的 S3。
export YANSHI_TEST_DOCKER ?= 1
export YANSHI_TEST_S3 ?= 127.0.0.1:58333
# TypeScript SDK 与真实网关的互通测试（internal/e2e TestWebSDK）；需要 Node.js 与 pnpm。
export YANSHI_TEST_NODE ?= 1

.PHONY: check check-affected check-no-sim check-docs check-modules check-observability check-local gen lint lint-go test test-race test-sim sim sim-quick verify looptest-adapters smoke-entrypoints eval eval-kernel eval-smoke eval-ab eval-loop build build-yanshi build-yanshi-kernel build-yanshi-eval tools deps-up deps-down sandbox-image web web-deps mobile

# 默认目标保留主线的完整检查。分支开发与合入按 AGENTS.md 选择下列目标。
check: lint test

check-no-sim: lint test-race

# 按 git diff 与反向依赖运行最小完整验证集，按需启停容器（设 KEEP_DEPS=1 保留容器）。
BASE ?=
check-affected:
	go run ./scripts/checkaffected $(if $(strip $(BASE)),-base "$(BASE)")

check-docs:
	go run ./scripts/docrefs

check-observability:
	go test ./internal/deploytest -run '^TestObservability$$'
	./scripts/check-observability.sh

# 显式选择受影响的包及调用方。沿用集成测试开关，需要存储或沙箱时先运行 make deps-up。
check-local: lint-go
	@test -n "$(strip $(PKGS))" || { echo '请指定受影响的 Go 包，例如 make check-local PKGS="./scripts/docrefs ./scripts/archlint"' >&2; exit 2; }
	go test -race $(PKGS)

tools:
	go install github.com/bufbuild/buf/cmd/buf@v1.50.0
	go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.6
	# 编辑 .go 文件后由 .claude/settings.json 的 hook 整理 import（与 go.mod 中的 x/tools 同版本）
	go install golang.org/x/tools/cmd/goimports@v0.50.0

# 开发依赖（PostgreSQL、S3 兼容对象存储；沙箱测试所用的基础镜像）
deps-up:
	docker compose up -d --wait
	docker image inspect python:3.12-slim >/dev/null 2>&1 || docker pull -q python:3.12-slim

deps-down:
	docker compose down

# Go、TypeScript 消息类型与 Python 严格解码表。TypeScript 插件随 sdk/web 的开发依赖安装。
gen: web-deps
	PATH=$(GOBIN):$$PATH buf generate
	go run ./scripts/loopwire

lint-go: check-docs
	test -z "$$(gofmt -l api internal cmd sdk scripts examples)" || (gofmt -l api internal cmd sdk scripts examples; exit 1)
	go vet ./...
	@for mod in api sdk/go sdk/nodesdk sdk/mobile examples; do \
		(cd $$mod && GOWORK=off go vet ./...) || exit 1; \
	done
	go run ./scripts/archlint

# 校验各公开子模块在 GOWORK=off 下可独立构建测试、无服务端重依赖泄漏，且 cmd/yanshi-kernel 不含业务/L1/适配器/控制台/向量记忆依赖。
check-modules:
	@for mod in api sdk/go sdk/nodesdk sdk/mobile examples; do \
		echo "=== check-modules: $$mod ==="; \
		(cd $$mod && GOWORK=off go test -race ./...) || exit 1; \
	done
	@for mod in api sdk/go examples; do \
		if (cd $$mod && GOWORK=off go list -m all | grep -E 'pgx|minio|prometheus|golang-jwt|x/mobile'); then \
			echo "ERROR: $$mod leaked heavy server/mobile dependency" >&2; exit 1; \
		fi; \
	done
	@if go list -deps ./cmd/yanshi-kernel | grep -E 'yanshi/internal/(agent/|adapter/|webui|app|memory/pgmemory)|yanshi/examples/'; then \
		echo "ERROR: cmd/yanshi-kernel imported forbidden business/L1/adapter/webui package" >&2; exit 1; \
	fi
	@echo "check-modules: all sub-modules and cmd/yanshi-kernel are clean"

lint: lint-go web-deps
	PATH=$(GOBIN):$$PATH buf lint
	cd sdk/web && pnpm lint

# 全量种子由确定性调度推进。另以 -race 并行运行确定性用例，检查不同 World 是否共享可变状态。

LPT_RACE_PKGS := ./internal/e2e ./internal/app ./cmd/yanshi ./internal/workqueue/pgqueue ./internal/httpapi ./internal/sandbox/docker ./internal/pg ./internal/eval ./internal/effect ./internal/effect/pgeffect ./internal/sandbox/k8s ./sdk/nodesdk
SIM_PG_REGEX := ^Test(EffectsPostgresMatchesMemory|EffectsShardedMatchesMemory|PostgresMatchesMemory|ShardedPostgresMatchesMemory)$$

# make check / make test：test-race 期间约 60% CPU 处于 PG fsync / 容器 / 定时器等待，
# 后台以 GOMAXPROCS=2 并行消化零外部依赖的纯内存 300 种子模拟，随后独占跑完 PG 单/双库差分与 -race 确定性校验。
test: deps-up web
	@sim_log=$$(mktemp); trap 'rm -f "$$sim_log"' EXIT; \
	echo "GOMAXPROCS=2 GOGC=400 go test -skip '$(SIM_PG_REGEX)' ./internal/sim (parallel with test-race)"; \
	(YANSHI_TEST_PG= GOMAXPROCS=2 GOGC=400 go test -skip '$(SIM_PG_REGEX)' ./internal/sim >"$$sim_log" 2>&1) & sim_pid=$$!; \
	race_rc=0; \
	go test -p 6 -race $(LPT_RACE_PKGS) $$(go list ./... | grep -Ev '^yanshi/(cmd/yanshi|sdk/nodesdk|internal/(sim|e2e|app|sandbox/docker|workqueue/pgqueue|pg|eval|httpapi|effect|effect/pgeffect|sandbox/k8s))$$') || race_rc=$$?; \
	sim_rc=0; wait $$sim_pid || sim_rc=$$?; \
	cat "$$sim_log"; \
	test $$race_rc -eq 0 && test $$sim_rc -eq 0
	GOGC=400 go test -parallel 16 ./internal/sim -run '$(SIM_PG_REGEX)'
	go test -race ./internal/sim -run '^Test(Simulation|ExternalLoop)IsDeterministic$$'

test-race: deps-up web
	go test -p 6 -race $(LPT_RACE_PKGS) $$(go list ./... | grep -Ev '^yanshi/(cmd/yanshi|sdk/nodesdk|internal/(sim|e2e|app|sandbox/docker|workqueue/pgqueue|pg|eval|httpapi|effect|effect/pgeffect|sandbox/k8s))$$')

# 独立分步目标（如 make check-no-sim && make test-sim）仍单条完整运行 internal/sim 全量内存与 PG 差分用例。
test-sim: deps-up
	GOGC=400 go test -parallel 28 ./internal/sim
	go test -race ./internal/sim -run '^Test(Simulation|ExternalLoop)IsDeterministic$$'

web-deps:
	cd sdk/web && env -u PNPM_CONFIG_ALLOW_BUILDS pnpm install --frozen-lockfile --silent

# TypeScript SDK：类型检查、单元测试，并构建 internal/e2e 互通测试运行的脚本；网页通话页所用的打包产物须与源码一致。
web: web-deps
	cd sdk/web && pnpm test && pnpm bundle:check

# 移动端绑定（sdk/mobile，需要 Xcode 与 JDK，不在 check 中）。改动 sdk/mobile、sdk/nodesdk 或 node.proto 后运行：
#   - gomobile 生成 iOS、模拟器与 macOS 的 Yanshi.xcframework；
#   - Swift 冒烟程序链接它，对 internal/e2e 启动的网关跑一遍（TestMobileSwift）：先在本机（macOS 切片），
#     再在 iOS 模拟器中（scripts/mobile-smoke-ios.sh）；
#   - Android 只编译 gobind 生成的 Java 绑定（构建 aar 需要 NDK）。
# 冒烟程序所用的 swift-protobuf：取发布包而不是 git 克隆（完整历史在慢网络上拉不下来），按校验和固定。
SWIFT_PROTOBUF := 1.38.1
SWIFT_PROTOBUF_SHA256 := 7e35c119afe8f16fe4de45c2143b0f50a205db83738092336562d610469283ac

build/swift-protobuf/Package.swift:
	rm -rf build/swift-protobuf build/swift-protobuf.tar.gz && mkdir -p build
	curl -sSLf -o build/swift-protobuf.tar.gz https://codeload.github.com/apple/swift-protobuf/tar.gz/refs/tags/$(SWIFT_PROTOBUF)
	echo "$(SWIFT_PROTOBUF_SHA256)  build/swift-protobuf.tar.gz" | shasum -a 256 -c -
	tar xzf build/swift-protobuf.tar.gz -C build && mv build/swift-protobuf-$(SWIFT_PROTOBUF) build/swift-protobuf

mobile: build/swift-protobuf/Package.swift
	cd sdk/mobile && go build -o ../../bin/ golang.org/x/mobile/cmd/gomobile golang.org/x/mobile/cmd/gobind
	PATH=$(CURDIR)/bin:$$PATH gomobile bind -target=ios,iossimulator,macos -o build/mobile/Yanshi.xcframework ./sdk/mobile
	rm -rf build/mobile/java && PATH=$(CURDIR)/bin:$$PATH gobind -lang=java -outdir build/mobile/java ./sdk/mobile
	mkdir -p build/mobile/java/stub/android/content
	echo 'package android.content; public class Context {}' > build/mobile/java/stub/android/content/Context.java
	javac -d build/mobile/java/classes $$(find build/mobile/java -name '*.java')
	cd sdk/mobile/smoke && swift build -c release --product protoc-gen-swift
	PATH=$(GOBIN):$$PATH buf generate --template sdk/mobile/smoke/buf.gen.yaml
	cd sdk/mobile/smoke && swift build -c release --product Smoke
	YANSHI_TEST_MOBILE_SMOKE=$(CURDIR)/sdk/mobile/smoke/.build/release/Smoke go test ./internal/e2e -run TestMobileSwift -count=1 -v
	scripts/mobile-smoke-ios.sh

# 更多种子的确定性模拟测试，含 PostgreSQL 单库与双库差分测试。
# PG 差分与内存模拟并行。调整并行度前需核对开发库的连接上限。

SIM_SEEDS ?= 2000
SIM_PGSEEDS ?= 100
SIM_SHARDSEEDS ?= 100
sim: deps-up
	GOGC=400 go test ./internal/sim -sim.seeds=$(SIM_SEEDS) -sim.pgseeds=$(SIM_PGSEEDS) -sim.shardseeds=$(SIM_SHARDSEEDS) -timeout 30m

# 执行语义改动在开发分支用较少种子快速回归，合入前按 AGENTS.md 跑完整模拟。

sim-quick:
	$(MAKE) sim SIM_SEEDS=400 SIM_PGSEEDS=20 SIM_SHARDSEEDS=20

# 形式化验证覆盖的协议、验证方法和证据边界见 docs/formal-verification/README.md。
# 此目标独立于 check，需要 Node.js、pnpm 和 JDK 17 或更新版本。

verify:
	@java -version >/dev/null 2>&1 || { echo 'make verify 需要 JDK 17 或更新（Apalache）：java -version 失败'; exit 1; }
	# 构建脚本的放行以各目录的 pnpm-workspace.yaml 为准；环境变量会整体覆盖它，pnpm exec 运行前的依赖检查也读它，整段去掉。
	cd docs/formal-verification/poc1-lifecycle-recheck && env -u PNPM_CONFIG_ALLOW_BUILDS sh -c 'pnpm install --frozen-lockfile --silent && bash run.sh'
	cd docs/formal-verification/a5-slot-migration && env -u PNPM_CONFIG_ALLOW_BUILDS sh -c 'pnpm install --frozen-lockfile --silent && bash run.sh'
	cd docs/formal-verification/external-loop && env -u PNPM_CONFIG_ALLOW_BUILDS sh -c 'pnpm install --frozen-lockfile --silent && bash run.sh'
	cd docs/formal-verification/unified-commit-effects && env -u PNPM_CONFIG_ALLOW_BUILDS sh -c 'pnpm install --frozen-lockfile --silent && bash run.sh'
	cd docs/formal-verification/erasure-summary-budget && env -u PNPM_CONFIG_ALLOW_BUILDS sh -c 'pnpm install --frozen-lockfile --silent && bash run.sh'
	bash docs/formal-verification/stream-playback-window/run.sh

# 外部循环的参考适配（sdk/python，ADR-0062 第 8 条）跑一致性套件：需要 uv 与联网安装锁定的依赖，不在 check 中。
# 改动 loop.proto、回答校验或 looptest 的场景之后运行。
looptest-adapters:
	bash sdk/python/scripts/looptest-adapters.sh

# 在临时目录用 echo 和一次性步令牌密钥验证三种入口，无需真实模型。
smoke-entrypoints: build-yanshi
	go test ./internal/e2e -count=1 -run '^TestPlugPull20StepMatrix$$/^memory$$'
	cd sdk/python && uv sync --frozen --quiet
	sdk/python/.venv/bin/python sdk/python/scripts/smoke-entrypoints.py

# 评测（docs/guides/evaluation.md）：消耗真实 token，不在 check 中；需要 ARK_API_KEY（火山方舟）。
# 改动模型、提示词、AgentDef 或召回、压缩、Memory、MCP 中给模型的文本时必须运行。
# Memory 用例的召回依赖嵌入模型：默认用火山方舟的多模态嵌入，与基线一致（YANSHI_EMBEDDING_MODEL 可覆盖）。
EVAL_FLAGS ?= -sandbox docker
YANSHI_EMBEDDING_MODEL ?= ark/doubao-embedding-vision-251215
eval: build-yanshi-eval
	./bin/yanshi-eval eval -suite evals -embedding-model $(YANSHI_EMBEDDING_MODEL) $(EVAL_FLAGS)

# 与支持独立内核评测的历史工作树使用同一目标。
eval-kernel: eval

# 轻量协议集成冒烟（docs/guides/evaluation.md）：8 个纯确定性正交用例、单次运行、零评分器调用、默认不启 Docker 沙箱。
# 设置 GEMINI_API_KEY 时默认走 Google AI Studio（gemini-3.5-flash-lite:minimal），也可显式覆盖模型与提供商。
SMOKE_CASES ?= clock-now,schedule-reminder,device-offline-resume,mcp-crm-taint-gated-after-search,memory-recall-new-session,ask-user-typed-answer,card-action-followup,sandbox-compute
ifneq ($(strip $(GEMINI_API_KEY)),)
EVAL_SMOKE_PROVIDERS ?= evals/providers/gemini.yaml
EVAL_SMOKE_MODEL ?= gemini/gemini-3.5-flash-lite:minimal
EVAL_SMOKE_EMBEDDING ?= gemini/gemini-embedding-2
else
EVAL_SMOKE_PROVIDERS ?=
EVAL_SMOKE_MODEL ?=
EVAL_SMOKE_EMBEDDING ?= $(YANSHI_EMBEDDING_MODEL)
endif
EVAL_SMOKE_FLAGS ?= -sandbox none
eval-smoke: build-yanshi-eval
	./bin/yanshi-eval eval -smoke -suite evals \
		$(if $(strip $(EVAL_SMOKE_PROVIDERS)),-providers $(EVAL_SMOKE_PROVIDERS)) \
		$(if $(strip $(EVAL_SMOKE_MODEL)),-model $(EVAL_SMOKE_MODEL)) \
		-embedding-model "$(EVAL_SMOKE_EMBEDDING)" \
		-case "$(SMOKE_CASES)" \
		$(EVAL_SMOKE_FLAGS)

# A/B 评测（scripts/eval-ab.sh）：在临时 git worktree 中检出 BASE（默认取基线记录的提交）跑同样的评测，再跑当前工作区，
# 把每个回归用例分成"两边都回归（模型或波动）"与"只在当前回归（代码）"。消耗约两倍的 token 与时间，不在 check 中。
#   make eval-ab [BASE=<提交>] [BASE_SRC=<已检出 BASE 的目录>] [EVAL_FLAGS="-sandbox docker -case 'x*'"]
# 经 dev 在 Mac mini 运行时源码不含 .git，须用 BASE_SRC（见 scripts/eval-ab.sh 开头）。
BASE ?=
eval-ab: build-yanshi-eval
	BASE_SRC='$(BASE_SRC)' bash scripts/eval-ab.sh '$(BASE)' $(EVAL_FLAGS)

# 外部循环的冒烟评测（evals/loop，ADR-0063）：参考适配经内核模型端点调用真实模型，消耗真实 token。
# LOOP_FRAMEWORK 选 pydantic 或 langgraph；需要 uv。改动内核模型端点或外部循环的上下文组装后运行。
LOOP_FRAMEWORK ?= pydantic
eval-loop: build-yanshi-eval
	bash sdk/python/scripts/eval-loop.sh $(LOOP_FRAMEWORK) $(EVAL_LOOP_FLAGS)

build: build-yanshi build-yanshi-kernel

build-yanshi:
	go build -o bin/yanshi ./cmd/yanshi

build-yanshi-kernel:
	go build -o bin/yanshi-kernel ./cmd/yanshi-kernel

build-yanshi-eval:
	go build -o bin/yanshi-eval ./cmd/yanshi-eval

# 代码解释器沙箱镜像（serve -sandbox docker 的默认镜像）
sandbox-image:
	docker build -t yanshi-sandbox:dev deploy/sandbox

# 独立的 yanshi-failover 项目，不使用 deps-up 的共享数据库。
.PHONY: failover failover-down shard-capacity shard-move
failover: build-yanshi
	scripts/failover.sh

failover-down:
	scripts/failover.sh down

# 整片搬迁演练（docs/operations/deployment.md），默认 1 GB 与 10 GB，可用 YANSHI_MOVE_GB 改写。
shard-move: build-yanshi
	scripts/failover.sh move

shard-capacity:
	scripts/shard-capacity.sh
