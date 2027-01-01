GOBIN := $(shell go env GOPATH)/bin
# 与 docker-compose.yml 一致的开发数据库。
export YANSHI_TEST_PG ?= postgres://yanshi:yanshi@127.0.0.1:54329/yanshi?sslmode=disable
# TypeScript SDK 与真实网关的互通测试（internal/testkit/e2e TestWebSDK）；需要 Node.js 与 pnpm。
export YANSHI_TEST_NODE ?= 1

.PHONY: check check-affected check-no-sim check-docs check-modules check-local fuzz-smoke gen lint lint-go specs trace-validate test test-race test-pgqueue test-python test-sim test-recovery test-public-example test-examples sim sim-quick bench-gate build build-yanshi tools deps-up deps-down web web-deps

# 默认目标保留主线的完整检查。分支开发与合入按 AGENTS.md 选择下列目标。
check: lint test

check-no-sim: lint test-race

# 按 git diff 与反向依赖运行最小完整验证集，按需启停容器（设 KEEP_DEPS=1 保留容器）。
BASE ?=
check-affected:
	go run ./scripts/checkaffected $(if $(strip $(BASE)),-base "$(BASE)")

check-docs:
	go run ./scripts/docrefs

FUZZ_PKGS := ./api/jcs ./api/yanshi/v1 ./sdk/go/adapter ./internal/platform/pg ./internal/kernel/auth ./internal/kernel/session ./internal/kernel/outbox ./internal/kernel/policy
FUZZ_TIME ?= 2s

fuzz-smoke:
	@for pkg in $(FUZZ_PKGS); do \
		for target in $$(go test -list='^Fuzz' "$$pkg" | grep '^Fuzz'); do \
			echo "=== fuzz-smoke: $$pkg $$target ($(FUZZ_TIME)) ==="; \
			go test "$$pkg" -run='^$$' -fuzz="^$${target}$$" -fuzztime=$(FUZZ_TIME) || exit 1; \
		done; \
	done

# 显式选择受影响的包及调用方。沿用集成测试开关，需要存储时先运行 make deps-up。
check-local: lint-go
	@test -n "$(strip $(PKGS))" || { echo '请指定受影响的 Go 包，例如 make check-local PKGS="./scripts/docrefs ./scripts/archlint"' >&2; exit 2; }
	go test -race $(PKGS)

tools:
	go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0
	go install github.com/bufbuild/buf/cmd/buf@v1.50.0
	go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.6
	go install golang.org/x/tools/cmd/goimports@v0.50.0

# 开发依赖（PostgreSQL）。
deps-up:
	docker compose up -d --wait

deps-down:
	docker compose down

# Go、TypeScript 消息类型、Python 严格解码表与 OpenAPI 3.1 规范。TypeScript 插件随 sdk/web 的开发依赖安装。
gen: web-deps
	PATH=$(GOBIN):$$PATH buf generate
	go run ./scripts/loopwire
	go run ./scripts/openapigen

lint-go: check-docs
	test -z "$$(gofmt -l api spi server internal cmd sdk scripts)" || (gofmt -l api spi server internal cmd sdk scripts; exit 1)
	go vet ./...
	@for mod in api sdk/go; do \
		(cd $$mod && GOWORK=off go vet ./...) || exit 1; \
	done
	go run ./scripts/archlint
	PATH=$(GOBIN):$$PATH golangci-lint run --max-issues-per-linter=0 --max-same-issues=0
	@for mod in api sdk/go; do \
		(cd $$mod && GOWORK=off PATH=$(GOBIN):$$PATH golangci-lint run --config "$(CURDIR)/.golangci.yml" --max-issues-per-linter=0 --max-same-issues=0) || exit 1; \
	done

# 校验各公开子模块在 GOWORK=off 下可独立构建测试、无服务端重依赖泄漏。
check-modules:
	@for mod in api sdk/go; do \
		echo "=== check-modules: $$mod ==="; \
		(cd $$mod && GOWORK=off go test -race ./...) || exit 1; \
	done
	@for mod in api sdk/go; do \
		if (cd $$mod && GOWORK=off go list -m all | grep -E 'pgx|prometheus|golang-jwt'); then \
			echo "ERROR: $$mod leaked heavy server dependency" >&2; exit 1; \
		fi; \
	done
	@if go list -deps ./spi/... | grep -E 'pgx|prometheus|golang-jwt|ruipengliu/yanshi/internal/'; then \
		echo "ERROR: spi/... leaked internal or heavy server dependency" >&2; exit 1; \
	fi
	@echo "check-modules: all sub-modules are clean"

BUF_BREAKING_AGAINST ?= .git\#branch=main

lint: lint-go web-deps
	PATH=$(GOBIN):$$PATH buf lint
	$(if $(strip $(BUF_BREAKING_AGAINST)),PATH=$(GOBIN):$$PATH buf breaking --against '$(BUF_BREAKING_AGAINST)')
	cd sdk/web && pnpm lint

# 全量种子由确定性调度推进。另以 -race 并行运行确定性用例，检查不同 World 是否共享可变状态。
LPT_RACE_PKGS := ./internal/testkit/e2e ./internal/kernel/wiring ./cmd/yanshi ./internal/gateway/httpapi ./internal/platform/pg ./internal/kernel/effect ./internal/kernel/effect/pgeffect
RACE_SKIP_REGEX := ^github\.com/ruipengliu/yanshi/(cmd/yanshi|internal/testkit/(sim|e2e)|internal/kernel/(wiring|workqueue/pgqueue|effect|effect/pgeffect)|internal/gateway/httpapi|internal/platform/pg)$$
SIM_PG_REGEX := ^Test(EffectsPostgresMatchesMemory|PostgresMatchesMemory)$$
SIM_DET_REGEX := ^Test(Simulation|EffectsSimulation|ScheduleSimulation|ArchiveSimulation|GatewaySimulation)IsDeterministic$$

# 即使另建数据库，其他包密集建删表也会让 PostgreSQL 后端的系统目录缓存失效。
# 先独立运行整个队列包，保留冷热计划的块数上限和并发认领竞态测试。
test-pgqueue: deps-up
	go test -race -count=1 ./internal/kernel/workqueue/pgqueue

# make check / make test：后台以 GOMAXPROCS=2 并行运行纯内存确定性模拟，随后独占跑完 PG 差分与 -race 确定性校验。
test: test-pgqueue web
	@sim_log=$$(mktemp); trap 'rm -f "$$sim_log"' EXIT; \
	echo "GOMAXPROCS=2 GOGC=400 go test -skip '$(SIM_PG_REGEX)' ./internal/testkit/sim (parallel with test-race)"; \
	(YANSHI_TEST_PG= GOMAXPROCS=2 GOGC=400 go test -skip '$(SIM_PG_REGEX)' ./internal/testkit/sim >"$$sim_log" 2>&1) & sim_pid=$$!; \
	race_rc=0; \
	go test -p 6 -race $(LPT_RACE_PKGS) $$(go list ./... | grep -Ev '$(RACE_SKIP_REGEX)') || race_rc=$$?; \
	sim_rc=0; wait $$sim_pid || sim_rc=$$?; \
	cat "$$sim_log"; \
	test $$race_rc -eq 0 && test $$sim_rc -eq 0
	GOGC=400 go test -parallel 16 ./internal/testkit/sim -run '$(SIM_PG_REGEX)'
	go test -race ./internal/testkit/sim -run '$(SIM_DET_REGEX)'

test-race: test-pgqueue web
	go test -p 6 -race $(LPT_RACE_PKGS) $$(go list ./... | grep -Ev '$(RACE_SKIP_REGEX)')

# 独立分步目标（如 make check-no-sim && make test-sim）单条完整运行 internal/testkit/sim 全量内存与 PG 差分用例。
test-sim: deps-up
	GOGC=400 go test -parallel 28 ./internal/testkit/sim
	go test -race ./internal/testkit/sim -run '$(SIM_DET_REGEX)'

web-deps:
	cd sdk/web && env -u PNPM_CONFIG_ALLOW_BUILDS pnpm install --frozen-lockfile --silent

# 运行全部 TLA+ 形式化规约的 TLC 模型检验。
specs:
	scripts/check-specs.sh

# 从真实 Go 内核与存储采集执行轨迹并交由 TLC 回放校验（含负向篡改自检）。
trace-validate: deps-up
	scripts/check-trace-specs.sh

# Python SDK 单元测试（含可选 cryptography 快速路径）。
test-python:
	cd sdk/python && uv run pytest -v tests

# TypeScript SDK：类型检查、单元测试与互通测试脚本构建。
web: web-deps
	cd sdk/web && pnpm test

# 用独立消费模块编译示例，防止依赖仓库私有包或 go.work。
test-public-example:
	@set -eu; \
	dir=$$(mktemp -d); \
	trap 'rm -rf "$$dir"' EXIT; \
	cp examples/02-controlled-approval-go/transfer.go examples/02-controlled-approval-go/transfer_test.go "$$dir/"; \
	export GOWORK=off; \
	go -C "$$dir" mod init example.org/transfer; \
	go -C "$$dir" mod edit -require github.com/ruipengliu/yanshi/sdk/go@v0.0.0 \
		-replace github.com/ruipengliu/yanshi/api="$(CURDIR)/api" \
		-replace github.com/ruipengliu/yanshi/sdk/go="$(CURDIR)/sdk/go"; \
	go -C "$$dir" mod tidy; \
	go -C "$$dir" test -v .

# 校验所有渐进式示例（Python、Go、TS 端侧节点与 selfhost 预检）。
test-examples: web-deps test-public-example
	cd sdk/web && pnpm build
	cd sdk/python && uv run pytest -v --import-mode=importlib ../../examples/01-minimal-python-agent/test_example.py ../../examples/05-durable-workflow-py/test_example.py
	go test -race -v ./examples/02-controlled-approval-go/... ./examples/04-selfhost-compose/...
	node --test examples/03-device-node-ts/node.test.mjs

# 用不同故障交错重复验证进程崩溃、回执提交与多步恢复。失败时可按打印的种子复现。
RECOVERY_RUNS ?= 1
RECOVERY_SEED ?= 207306
test-recovery: deps-up
	@set -eu; \
	test -n "$$YANSHI_TEST_PG"; \
	test "$(RECOVERY_RUNS)" -gt 0; \
	for offset in $$(seq 0 $$(($(RECOVERY_RUNS) - 1))); do \
		seed=$$(($(RECOVERY_SEED) + offset)); \
		echo "=== make test-recovery RECOVERY_SEED=$$seed ==="; \
		go test -count=1 -timeout=10m -run '^Test(PlugPull20StepMatrix|ReceiptCrashBeforeCommit|ReceiptDeadlineCommit)$$' ./internal/testkit/e2e -plugpull.seed=$$seed; \
	done

# 更多种子的确定性模拟测试，含 PostgreSQL 差分测试。
SIM_SEEDS ?= 2000
SIM_PGSEEDS ?= 100
sim: deps-up
	GOGC=400 go test ./internal/testkit/sim -sim.seeds=$(SIM_SEEDS) -sim.pgseeds=$(SIM_PGSEEDS) -timeout 30m

# 执行语义改动在开发分支用较少种子快速回归，合入前按 AGENTS.md 跑完整模拟。
sim-quick:
	$(MAKE) sim SIM_SEEDS=400 SIM_PGSEEDS=20

# 核心热路径微基准与结构性零退化门禁（不含 -race，避免竞态插桩干扰分配计数）。
# 强制校验每个必需 (package, test) 均实际运行、未被跳过且通过，防止零匹配或缺 PG 静默绿灯。
bench-gate: deps-up
	YANSHI_BENCH_GATE=1 go run ./scripts/benchgatecheck \
		-require github.com/ruipengliu/yanshi/internal/testkit/benchgate=TestBenchGate \
		-require github.com/ruipengliu/yanshi/internal/testkit/benchgate=TestProposalCheckAllocations \
		-require github.com/ruipengliu/yanshi/internal/testkit/benchgate=TestFeedAndCatalogBenchGates \
		-require github.com/ruipengliu/yanshi/internal/testkit/benchgate=TestFeedAndCatalogBenchGates/StreamingFeedCheckCeiling \
		-require github.com/ruipengliu/yanshi/internal/testkit/benchgate=TestFeedAndCatalogBenchGates/CatalogToolEffectRTTGate \
		-require github.com/ruipengliu/yanshi/internal/testkit/benchgate=TestSealedArchiveCapacityAndOOMGate \
		-- -v -run '^Test(BenchGate|ProposalCheckAllocations|FeedAndCatalogBenchGates|SealedArchiveCapacityAndOOMGate)$$' -bench=. -benchmem -benchtime=200ms ./internal/testkit/benchgate
	YANSHI_BENCH_GATE=1 go run ./scripts/benchgatecheck \
		-require github.com/ruipengliu/yanshi/internal/kernel/service=TestHistoryRecoveryMemory \
		-require github.com/ruipengliu/yanshi/internal/kernel/session=TestEffectProjectionMemory \
		-require github.com/ruipengliu/yanshi/internal/kernel/policy=TestAuthorityBatchMemory \
		-require github.com/ruipengliu/yanshi/internal/kernel/session/snapshotcodec=TestCompressedSnapshotMemory \
		-- -v -run '^Test(EffectProjection|AuthorityBatch|CompressedSnapshot|HistoryRecovery)Memory$$' ./internal/kernel/service ./internal/kernel/session ./internal/kernel/policy ./internal/kernel/session/snapshotcodec
	go run ./scripts/benchgatecheck \
		-require github.com/ruipengliu/yanshi/internal/kernel/effect=TestMemTxOnlyBacksUpTouchedRows \
		-- -run '^TestMemTxOnlyBacksUpTouchedRows$$' -bench='^BenchmarkMemTx$$' -benchmem -benchtime=200ms ./internal/kernel/effect
	go test -run '^$$' -bench='^Benchmark(HistoryRecovery|BuildDecideRequest|CommitProjection|Check|ActiveExecution|EffectProjection|TerminalProjection|DoneWork|SnapshotRestore|RestoreSnapshot)$$' -benchmem -benchtime=200ms ./internal/kernel/service ./internal/kernel/session

build: build-yanshi

build-yanshi:
	go build -o bin/yanshi ./cmd/yanshi
