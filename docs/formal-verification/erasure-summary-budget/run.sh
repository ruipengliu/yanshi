#!/usr/bin/env bash
# 擦除、摘要并发发布与树级硬预算（ADR-0073、ADR-0015）。
set -euo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$DIR"

# 与 make verify 一致，使用 pnpm-workspace.yaml 的依赖构建许可。
unset PNPM_CONFIG_ALLOW_BUILDS

SAMPLES="${SAMPLES:-10000}"
STEPS="${STEPS:-50}"
SEED="${SEED:-0x100b}"

ms_now() {
  node -e 'process.stdout.write(String(Date.now()))'
}

run_step() {
  local name="$1"
  shift
  local t0
  echo "==> $name"
  t0="$(ms_now)"
  "$@"
  echo "    [PASS] $name ($(($(ms_now) - t0))ms)"
}

# 见证使用目标状态的否定，变异体使用安全不变量，两者都必须得到真实反例。
expect_violation() {
  local name="$1"
  shift
  local t0 out rc
  echo "==> ${name}（预期违例）"
  t0="$(ms_now)"
  set +e
  out="$("$@" 2>&1)"
  rc=$?
  set -e
  if [ "$rc" -eq 0 ] || ! grep -q '\[violation\]' <<<"$out"; then
    echo "$out" | tail -20 >&2
    echo "    [FAIL] $name 未捕获违例（退出码 ${rc}）" >&2
    exit 1
  fi
  echo "    [PASS] $name 捕获违例 ($(($(ms_now) - t0))ms)"
}

BACKEND_ARGS=()
if [ -n "${QUINT_BACKEND:-}" ]; then
  BACKEND_ARGS=(--backend="$QUINT_BACKEND")
fi

sim() {
  local main="$1" inv="$2"
  pnpm exec quint run "${BACKEND_ARGS[@]}" --main="$main" --seed="$SEED" --max-samples="$SAMPLES" --max-steps="$STEPS" \
    --invariant="$inv" --verbosity=1 erasure_summary_budget.qnt
}

total_t0="$(ms_now)"

run_step "1. Quint 类型检查" pnpm exec quint typecheck erasure_summary_budget.qnt
run_step "2. 确定性场景" pnpm exec quint test "${BACKEND_ARGS[@]}" --main=scenarios erasure_summary_budget.qnt
run_step "3. 随机模拟正确规约（$SAMPLES 条轨迹，每条 $STEPS 步）" sim correct allInvariants

for witness in witnessNoPublicationRecheckInvalidation witnessNoCascade witnessNoSealedPurge \
  witnessNoLastUnitRace witnessNoFencedRelease witnessNoUnknownThenLateFailure; do
  expect_violation "4. 可达性见证 $witness" sim correct "$witness"
done

for spec in \
  positive_ttl_cache:NoDisclosureAfterBlockOrRevoke \
  purge_before_block:BlockBeforePurge \
  skip_publish_recheck:NoConcurrentSummaryBypassRevocation \
  resurrect_on_delete:NoResurrectionAfterDeletion \
  auto_refund_unknown:NoAutoRefundOnUnknown \
  non_idempotent_reserve:BudgetConservation \
  unsynchronized_budget_check:NoDoubleSpendAcrossSiblingSessions; do
  expect_violation "5. 变异体 ${spec%%:*}（${spec##*:}）" sim "${spec%%:*}" "${spec##*:}"
done

echo ""
echo "擦除、并发摘要与树级预算检查全部通过，耗时 $(($(ms_now) - total_t0))ms。"
