#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mode=${1:-run}
case "$mode" in
  run|capacity|move|down) ;;
  *) echo 'usage: scripts/failover.sh [run|capacity|move|down]' >&2; exit 2 ;;
esac

# 端口固定，跨工作树也必须串行。项目名和结果目录由本次运行创建，绝不重置共享卷。
lock="${TMPDIR:-/tmp}/yanshi-failover.lock"
mkdir "$lock" 2>/dev/null || { echo 'failover project is locked' >&2; exit 1; }
trap 'rmdir "$lock"' EXIT
results="$PWD/eval-results/failover"
mkdir -p "$results"
active="$results/.active"
compose() {
  [[ "$YANSHI_FAILOVER_PROJECT" =~ ^yanshi-failover-[a-z0-9]{12}$ ]] || { echo 'invalid drill project' >&2; exit 1; }
  docker compose -p "$YANSHI_FAILOVER_PROJECT" -f deploy/failover/compose.yaml "$@"
}
cleanup() {
  compose --profile move down -v --remove-orphans
  rm -f "$active"
}
if [[ "$mode" == down ]]; then
  [[ -f "$active" ]] || exit 0
  read -r YANSHI_FAILOVER_PROJECT <"$active"
  cleanup
  exit 0
fi
if [[ -e "$active" ]]; then
  echo 'previous drill retained, inspect it and run make failover-down first' >&2
  exit 1
fi

# mktemp 保证同一工作树不复用已经归档的运行目录。Compose 项目只接受小写字母。
run=$(mktemp -d "$results/run-XXXXXXXXXXXX")
suffix=$(printf '%s' "${run##*-}" | tr '[:upper:]' '[:lower:]')
export YANSHI_FAILOVER_PROJECT="yanshi-failover-$suffix"
export YANSHI_FAILOVER_RESULTS="$run"
printf '%s\n' "$YANSHI_FAILOVER_PROJECT" >"$active"
printf 'drill=%s results=%s\n' "$YANSHI_FAILOVER_PROJECT" "$run"

export YANSHI_TEST_PG='postgres://yanshi:failover-test@127.0.0.1:55432/yanshi?sslmode=disable&connect_timeout=2'
export YANSHI_FAILOVER_PRIMARY='postgres://yanshi:failover-test@127.0.0.1:55430/yanshi?sslmode=disable&connect_timeout=2'
export YANSHI_FAILOVER_STANDBY='postgres://yanshi:failover-test@127.0.0.1:55431/yanshi?sslmode=disable&connect_timeout=2'
if [[ "$mode" == move ]]; then
  export YANSHI_FAILOVER_NEWHOST='postgres://yanshi:failover-test@127.0.0.1:55433/yanshi?sslmode=disable&connect_timeout=2'
  for gb in ${YANSHI_MOVE_GB:-1 10}; do
    [[ "$gb" =~ ^[0-9]+$ ]] || { echo 'invalid ballast size' >&2; exit 2; }
    compose up -d --wait primary healthy
    YANSHI_TEST_FAILOVER=1 YANSHI_MOVE_BALLAST_GB="$gb" go test ./internal/testkit/deploytest -run '^TestShardMoveKernel$' -count=1 -timeout 60m -v
    compose --profile move down -v --remove-orphans
  done
  rm -f "$active"
  exit 0
elif [[ "$mode" == capacity ]]; then
  compose up -d --wait
  YANSHI_TEST_CAPACITY=1 go test ./internal/testkit/deploytest -run '^TestShardCapacity$' -count=1 -timeout 20m -v
else
  compose up -d --wait
  YANSHI_TEST_FAILOVER=1 go test -race ./internal/testkit/deploytest -run '^TestFailoverKernel$' -count=1 -timeout 15m -v
fi
# 成功后只清理本次卷。失败现场由当前工作树的 failover-down 显式清理。
cleanup
