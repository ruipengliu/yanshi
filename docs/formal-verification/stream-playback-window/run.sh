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

quint() {
  pnpm --dir "$QUINT_DIR" exec quint "$@"
}

echo "==> 播放窗口类型检查"
quint typecheck "$MODEL"
echo "==> 播放窗口可达性见证与确定性场景"
quint test --main=scenarios "$MODEL"
echo "==> 播放窗口不变量（$SAMPLES 条轨迹，每条最多 $STEPS 步，种子 ${SEED}）"
quint run --main=correct --seed="$SEED" --max-samples="$SAMPLES" --max-steps="$STEPS" \
  --invariant=allInvariants --verbosity=1 "$MODEL"
echo "==> 播放窗口变异体反例"
quint test --main=counterexamples "$MODEL"
