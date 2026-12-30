GOBIN := $(shell go env GOPATH)/bin
# 与 docker-compose.yml 一致的开发数据库。
export YANSHI_TEST_PG ?= postgres://yanshi:yanshi@127.0.0.1:54329/yanshi?sslmode=disable
# 沙箱测试使用本机 Docker；对象存储测试使用 docker compose 中的 S3。
export YANSHI_TEST_DOCKER ?= 1
export YANSHI_TEST_S3 ?= 127.0.0.1:58333
# TypeScript SDK 与真实网关的互通测试（internal/testkit/e2e TestWebSDK）；需要 Node.js 与 pnpm。
export YANSHI_TEST_NODE ?= 1

.PHONY: check check-affected check-no-sim check-docs check-modules check-observability check-local fuzz-smoke gen lint lint-go test test-race test-pgqueue test-sim sim sim-quick bench-gate build build-yanshi tools deps-up deps-down sandbox-image web web-deps mobile failover failover-down shard-capacity shard-move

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
	go test ./internal/testkit/deploytest -run '^TestObservability$$'
	./scripts/check-observability.sh

FUZZ_PKGS := ./api/jcs ./api/yanshi/v2 ./sdk/go/adapter ./internal/platform/pg ./internal/platform/shard ./internal/kernel/auth ./internal/kernel/session ./internal/kernel/outbox ./internal/kernel/policy
FUZZ_TIME ?= 2s

fuzz-smoke:
	@for pkg in $(FUZZ_PKGS); do \
		for target in $$(go test -list='^Fuzz' "$$pkg" | grep '^Fuzz'); do \
			echo "=== fuzz-smoke: $$pkg $$target ($(FUZZ_TIME)) ==="; \
			go test "$$pkg" -run='^$$' -fuzz="^$${target}$$" -fuzztime=$(FUZZ_TIME) || exit 1; \
		done; \
	done

# 显式选择受影响的包及调用方。沿用集成测试开关，需要存储或沙箱时先运行 make deps-up。
check-local: lint-go
	@test -n "$(strip $(PKGS))" || { echo '请指定受影响的 Go 包，例如 make check-local PKGS="./scripts/docrefs ./scripts/archlint"' >&2; exit 2; }
	go test -race $(PKGS)

tools:
	go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0
	go install github.com/bufbuild/buf/cmd/buf@v1.50.0
	go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.6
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
	test -z "$$(gofmt -l api spi server internal cmd sdk scripts)" || (gofmt -l api spi server internal cmd sdk scripts; exit 1)
	go vet ./...
	@for mod in api sdk/go sdk/nodesdk sdk/mobile; do \
		(cd $$mod && GOWORK=off go vet ./...) || exit 1; \
	done
	go run ./scripts/archlint
	PATH=$(GOBIN):$$PATH golangci-lint run --max-issues-per-linter=0 --max-same-issues=0

# 校验各公开子模块在 GOWORK=off 下可独立构建测试、无服务端重依赖泄漏。
check-modules:
	@for mod in api sdk/go sdk/nodesdk sdk/mobile; do \
		echo "=== check-modules: $$mod ==="; \
		(cd $$mod && GOWORK=off go test -race ./...) || exit 1; \
	done
	@for mod in api sdk/go; do \
		if (cd $$mod && GOWORK=off go list -m all | grep -E 'pgx|minio|prometheus|golang-jwt|x/mobile'); then \
			echo "ERROR: $$mod leaked heavy server/mobile dependency" >&2; exit 1; \
		fi; \
	done
	@for mod in sdk/nodesdk sdk/mobile; do \
		blocked='pgx|minio|prometheus|golang-jwt'; \
		if [ "$$mod" != sdk/mobile ]; then blocked="$$blocked|x/mobile"; fi; \
		deps=$$(cd $$mod && GOWORK=off go list -deps ./...) || exit 1; \
		if echo "$$deps" | grep -E "$$blocked"; then \
			echo "ERROR: $$mod leaked heavy server/mobile dependency" >&2; exit 1; \
		fi; \
	done
	@if go list -deps ./spi/... | grep -E 'pgx|minio|prometheus|golang-jwt|x/mobile|ruipengliu/yanshi/internal/'; then \
		echo "ERROR: spi/... leaked internal or heavy server dependency" >&2; exit 1; \
	fi
	@echo "check-modules: all sub-modules are clean"

BUF_BREAKING_AGAINST ?= .git\#branch=main

lint: lint-go web-deps
	PATH=$(GOBIN):$$PATH buf lint
	$(if $(strip $(BUF_BREAKING_AGAINST)),PATH=$(GOBIN):$$PATH buf breaking --against '$(BUF_BREAKING_AGAINST)')
	cd sdk/web && pnpm lint

# 全量种子由确定性调度推进。另以 -race 并行运行确定性用例，检查不同 World 是否共享可变状态。
LPT_RACE_PKGS := ./internal/testkit/e2e ./internal/kernel/wiring ./cmd/yanshi ./internal/gateway/httpapi ./internal/extensions/sandbox/docker ./internal/platform/pg ./internal/kernel/effect ./internal/kernel/effect/pgeffect ./internal/extensions/sandbox/k8s ./sdk/nodesdk
RACE_SKIP_REGEX := ^github\.com/ruipengliu/yanshi/(cmd/yanshi|sdk/nodesdk|internal/testkit/(sim|e2e)|internal/kernel/(wiring|workqueue/pgqueue|effect|effect/pgeffect)|internal/extensions/sandbox/(docker|k8s)|internal/gateway/httpapi|internal/platform/pg)$$
SIM_PG_REGEX := ^Test(EffectsPostgresMatchesMemory|EffectsShardedMatchesMemory|PostgresMatchesMemory|ShardedPostgresMatchesMemory)$$
SIM_DET_REGEX := ^Test(Simulation|EffectsSimulation|ScheduleSimulation)IsDeterministic$$

# 即使另建数据库，其他包密集建删表也会让 PostgreSQL 后端的系统目录缓存失效。
# 先独立运行整个队列包，保留冷热计划的块数上限和并发认领竞态测试。
test-pgqueue: deps-up
	go test -race -count=1 ./internal/kernel/workqueue/pgqueue

# make check / make test：后台以 GOMAXPROCS=2 并行运行纯内存确定性模拟，随后独占跑完 PG 单/双库差分与 -race 确定性校验。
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

# TypeScript SDK：类型检查、单元测试，并构建 internal/testkit/e2e 互通测试脚本及打包校验。
web: web-deps
	cd sdk/web && pnpm test && pnpm bundle:check

# 移动端绑定（sdk/mobile，需要 Xcode 与 JDK，不在 check 中）。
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
	YANSHI_TEST_MOBILE_SMOKE=$(CURDIR)/sdk/mobile/smoke/.build/release/Smoke go test ./internal/testkit/e2e -run TestMobileSwift -count=1 -v
	scripts/mobile-smoke-ios.sh

# 更多种子的确定性模拟测试，含 PostgreSQL 单库与双库差分测试。
SIM_SEEDS ?= 2000
SIM_PGSEEDS ?= 100
SIM_SHARDSEEDS ?= 100
sim: deps-up
	GOGC=400 go test ./internal/testkit/sim -sim.seeds=$(SIM_SEEDS) -sim.pgseeds=$(SIM_PGSEEDS) -sim.shardseeds=$(SIM_SHARDSEEDS) -timeout 30m

# 执行语义改动在开发分支用较少种子快速回归，合入前按 AGENTS.md 跑完整模拟。
sim-quick:
	$(MAKE) sim SIM_SEEDS=400 SIM_PGSEEDS=20 SIM_SHARDSEEDS=20

# 核心热路径微基准与结构性零退化门禁（不含 -race，避免竞态插桩干扰分配计数）。
bench-gate: deps-up
	bash -n scripts/bench.sh
	python3 -B -m unittest discover -s scripts/bench
	YANSHI_BENCH_GATE=1 go test -v -run '^Test(BenchGate|ProposalCheckAllocations|Phase1BenchGates)$$' -bench=. -benchmem -benchtime=200ms ./internal/testkit/benchgate
	YANSHI_BENCH_GATE=1 go test -v -run '^Test(EffectProjection|AuthorityBatch|CompressedSnapshot|HistoryRecovery)Memory$$' ./internal/kernel/service ./internal/kernel/session ./internal/kernel/policy ./internal/kernel/session/snapshotcodec
	go test -run '^TestMemTxOnlyBacksUpTouchedRows$$' -bench='^BenchmarkMemTx$$' -benchmem -benchtime=200ms ./internal/kernel/effect
	go test -run '^$$' -bench='^Benchmark(HistoryRecovery|BuildDecideRequest|CommitProjection|Check|ActiveExecution|EffectProjection|TerminalProjection|DoneWork|SnapshotRestore|RestoreSnapshot)$$' -benchmem -benchtime=200ms ./internal/kernel/service ./internal/kernel/session

build: build-yanshi

build-yanshi:
	go build -o bin/yanshi ./cmd/yanshi

# 代码解释器沙箱镜像（serve -sandbox docker 的默认镜像）
sandbox-image:
	docker build -t yanshi-sandbox:dev deploy/sandbox

# 演练使用独立的 Compose 项目及临时构建的网关。
failover:
	scripts/failover.sh

failover-down:
	scripts/failover.sh down

# 整片搬迁演练，默认 1 GB 与 10 GB，可用 YANSHI_MOVE_GB 改写。
shard-move:
	scripts/failover.sh move

shard-capacity:
	scripts/shard-capacity.sh
