GOBIN := $(shell go env GOPATH)/bin
# 与 docker-compose.yml 一致的开发数据库。
export YANSHI_TEST_PG ?= postgres://yanshi:yanshi@127.0.0.1:54329/yanshi?sslmode=disable
# 沙箱测试使用本机 Docker；对象存储测试使用 docker compose 中的 S3。
export YANSHI_TEST_DOCKER ?= 1
export YANSHI_TEST_S3 ?= 127.0.0.1:58333
# TypeScript SDK 与真实网关的互通测试（internal/testkit/e2e TestWebSDK）；需要 Node.js 与 pnpm。
export YANSHI_TEST_NODE ?= 1

.PHONY: check check-affected check-no-sim check-docs check-modules check-observability check-local gen lint lint-go test test-race test-sim sim sim-quick verify build build-yanshi tools deps-up deps-down sandbox-image web web-deps mobile failover failover-down shard-capacity shard-move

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

# 显式选择受影响的包及调用方。沿用集成测试开关，需要存储或沙箱时先运行 make deps-up。
check-local: lint-go
	@test -n "$(strip $(PKGS))" || { echo '请指定受影响的 Go 包，例如 make check-local PKGS="./scripts/docrefs ./scripts/archlint"' >&2; exit 2; }
	go test -race $(PKGS)

tools:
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
	test -z "$$(gofmt -l api internal cmd sdk scripts examples)" || (gofmt -l api internal cmd sdk scripts examples; exit 1)
	go vet ./...
	@for mod in api sdk/go sdk/nodesdk sdk/mobile examples; do \
		(cd $$mod && GOWORK=off go vet ./...) || exit 1; \
	done
	go run ./scripts/archlint

# 校验各公开子模块在 GOWORK=off 下可独立构建测试、无服务端重依赖泄漏，且 cmd/yanshi 不反向依赖 examples/。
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
	@for mod in sdk/nodesdk sdk/mobile; do \
		blocked='pgx|minio|prometheus|golang-jwt'; \
		if [ "$$mod" != sdk/mobile ]; then blocked="$$blocked|x/mobile"; fi; \
		deps=$$(cd $$mod && GOWORK=off go list -deps ./...) || exit 1; \
		if echo "$$deps" | grep -E "$$blocked"; then \
			echo "ERROR: $$mod leaked heavy server/mobile dependency" >&2; exit 1; \
		fi; \
	done
	@if go list -deps ./cmd/yanshi | grep -E '^github\.com/ruipengliu/yanshi/examples/'; then \
		echo "ERROR: cmd/yanshi imported examples/" >&2; exit 1; \
	fi
	@echo "check-modules: all sub-modules and cmd/yanshi are clean"

BUF_BREAKING_AGAINST ?= .git\#branch=main

lint: lint-go web-deps
	PATH=$(GOBIN):$$PATH buf lint
	PATH=$(GOBIN):$$PATH buf breaking --against '$(BUF_BREAKING_AGAINST)'
	cd sdk/web && pnpm lint

# 全量种子由确定性调度推进。另以 -race 并行运行确定性用例，检查不同 World 是否共享可变状态。
LPT_RACE_PKGS := ./internal/testkit/e2e ./internal/kernel/wiring ./cmd/yanshi ./internal/kernel/workqueue/pgqueue ./internal/gateway/httpapi ./internal/kernel/sandbox/docker ./internal/platform/pg ./internal/kernel/effect ./internal/kernel/effect/pgeffect ./internal/kernel/sandbox/k8s ./sdk/nodesdk
RACE_SKIP_REGEX := ^github\.com/ruipengliu/yanshi/(cmd/yanshi|sdk/nodesdk|internal/testkit/(sim|e2e)|internal/kernel/(wiring|workqueue/pgqueue|sandbox/docker|effect|effect/pgeffect|sandbox/k8s)|internal/gateway/httpapi|internal/platform/pg)$$
SIM_PG_REGEX := ^Test(EffectsPostgresMatchesMemory|EffectsShardedMatchesMemory|PostgresMatchesMemory|ShardedPostgresMatchesMemory)$$
SIM_DET_REGEX := ^Test(Simulation|EffectsSimulation|ScheduleSimulation)IsDeterministic$$

# make check / make test：后台以 GOMAXPROCS=2 并行运行纯内存确定性模拟，随后独占跑完 PG 单/双库差分与 -race 确定性校验。
test: deps-up web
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

test-race: deps-up web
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

# 形式化验证覆盖的协议、验证方法和证据边界见 docs/formal-verification/README.md。
# 此目标独立于 check，需要 Node.js、pnpm 和 JDK 17 或更新版本。
verify:
	@java -version >/dev/null 2>&1 || { echo 'make verify 需要 JDK 17 或更新（Apalache）：java -version 失败'; exit 1; }
	cd docs/formal-verification/poc1-lifecycle-recheck && env -u PNPM_CONFIG_ALLOW_BUILDS sh -c 'pnpm install --frozen-lockfile --silent && bash run.sh'
	cd docs/formal-verification/a5-slot-migration && env -u PNPM_CONFIG_ALLOW_BUILDS sh -c 'pnpm install --frozen-lockfile --silent && bash run.sh'
	cd docs/formal-verification/unified-commit-effects && env -u PNPM_CONFIG_ALLOW_BUILDS sh -c 'pnpm install --frozen-lockfile --silent && bash run.sh'
	cd docs/formal-verification/erasure-summary-budget && env -u PNPM_CONFIG_ALLOW_BUILDS sh -c 'pnpm install --frozen-lockfile --silent && bash run.sh'
	bash docs/formal-verification/stream-playback-window/run.sh

build: build-yanshi

build-yanshi:
	go build -o bin/yanshi ./cmd/yanshi

# 代码解释器沙箱镜像（serve -sandbox docker 的默认镜像）
sandbox-image:
	docker build -t yanshi-sandbox:dev deploy/sandbox

# 独立的 yanshi-failover 项目，不使用 deps-up 的共享数据库。
failover: build-yanshi
	scripts/failover.sh

failover-down:
	scripts/failover.sh down

# 整片搬迁演练（docs/operations/deployment.md），默认 1 GB 与 10 GB，可用 YANSHI_MOVE_GB 改写。
shard-move: build-yanshi
	scripts/failover.sh move

shard-capacity:
	scripts/shard-capacity.sh
