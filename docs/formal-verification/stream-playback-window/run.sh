#!/usr/bin/env bash
# 播放窗口与崩溃结清（ADR-0076）。
set -euo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
QUINT_DIR="$DIR/../erasure-summary-budget"
MODEL="$DIR/stream_playback_window.qnt"

# 复用相邻规约锁定的 Quint 版本和构建许可。
unset PNPM_CONFIG_ALLOW_BUILDS
pnpm --dir "$QUINT_DIR" install --frozen-lockfile --silent

SAMPLES="${SAMPLES:-10000}"
STEPS="${STEPS:-40}"
SEED="${SEED:-0x76}"

BACKEND_ARGS=()
if [ -n "${QUINT_BACKEND:-}" ]; then
  BACKEND_ARGS=(--backend="$QUINT_BACKEND")
fi

quint() {
  pnpm --dir "$QUINT_DIR" exec quint "$@"
}

echo "==> 播放窗口类型检查"
quint typecheck "$MODEL"
echo "==> 播放窗口可达性见证与确定性场景"
quint test "${BACKEND_ARGS[@]}" --main=scenarios "$MODEL"
echo "==> 播放窗口不变量（$SAMPLES 条轨迹，每条最多 $STEPS 步，种子 ${SEED}）"
quint run "${BACKEND_ARGS[@]}" --main=correct --seed="$SEED" --max-samples="$SAMPLES" --max-steps="$STEPS" \
  --invariant=allInvariants --verbosity=1 "$MODEL"
echo "==> 播放窗口变异体反例"
quint test "${BACKEND_ARGS[@]}" --main=counterexamples "$MODEL"

ROOT="$(cd "$DIR/../../.." && pwd)"
TRACE="$(mktemp "$DIR/playback_trace_replay.XXXXXX")"
mv "$TRACE" "$TRACE.qnt"
TRACE="$TRACE.qnt"
trap 'rm -f "$TRACE"' EXIT

echo "==> 黄金路径 2 的 Go 轨迹导出与回放"
(cd "$ROOT" && YANSHI_TRACE_OUT="$TRACE" go test -race -count=1 ./internal/testkit/e2e -run '^TestGoldenPath2$')
quint typecheck "$TRACE"
quint test "${BACKEND_ARGS[@]}" --main=playback_trace_replay "$TRACE"

echo "==> 篡改的接收即已播轨迹必须被拒绝"
if rejection="$(quint test "${BACKEND_ARGS[@]}" --main=playback_trace_mutated "$TRACE" 2>&1)"; then
  echo "篡改轨迹通过，未检验连续消费下界" >&2
  exit 1
fi
printf '%s\n' "$rejection"
[[ "$rejection" == *"QNT508"* && "$rejection" == *"assert(ConfirmedSubsetOfPlayed)"* ]]
