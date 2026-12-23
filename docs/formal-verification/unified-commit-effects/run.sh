#!/usr/bin/env bash
# 统一提交、三轴效果账本与关闭/删除边界（ADR-0073、ADR-0015）。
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

# 见证与变体都须产生违例。类型检查或运行错误不能作为反例。
expect_violation() {
  local name="$1"
  shift
  local t0 out rc
  echo "==> $name (expecting violation)"
  t0="$(ms_now)"
  set +e
  out="$("$@" 2>&1)"
  rc=$?
  set -e
  if [ "$rc" -eq 0 ] || ! grep -q '\[violation\]' <<<"$out"; then
    echo "$out" | tail -20 >&2
    echo "    [FAIL] $name was not caught (exit $rc)" >&2
    exit 1
  fi
  echo "    [PASS] $name caught ($(($(ms_now) - t0))ms)"
}

BACKEND_ARGS=()
if [ -n "${QUINT_BACKEND:-}" ]; then
  BACKEND_ARGS=(--backend="$QUINT_BACKEND")
fi

sim() {
  local main="$1" inv="$2"
  pnpm exec quint run "${BACKEND_ARGS[@]}" --main="$main" --seed="$SEED" --max-samples="$SAMPLES" --max-steps="$STEPS" \
    --invariant="$inv" --verbosity=1 unified_commit_effects.qnt
}

total_t0="$(ms_now)"

run_step "1. Quint typecheck" \
  pnpm exec quint typecheck unified_commit_effects.qnt

run_step "2. Scenario tests" \
  pnpm exec quint test "${BACKEND_ARGS[@]}" --main=scenarios unified_commit_effects.qnt

run_step "3. Random simulation correct ($SAMPLES samples x $STEPS steps)" \
  sim correct allInvariants

for w in witnessNoReplayOfLostAcceptance witnessNoProposalIdConflict witnessNoTakeoverRefusal \
  witnessNoStaleRevision witnessNoUnconsumedControlRefusal witnessNoUnconsumedFactsRefusal \
  witnessNoUnknownMandatoryRefusal witnessNoKeyedRedelivery witnessNoPollConvergence witnessNoUnknownThenLateReceipt \
  witnessNoCancelWhileUnknown witnessNoLateEvidenceAfterClose witnessNoConflictAfterClose witnessNoParkRace \
  witnessNoLateReceiptAfterSweep; do
  expect_violation "4. Reachability $w" sim correct "$w"
done

for spec in \
  skip_fencing:NoStaleAuthority \
  timeout_as_failed:LateReceiptPreservesTruth \
  blind_retry_after_unknown:NoBlindRetryAfterUnknown \
  overwrite_conflict:ConflictNotOverwritten \
  resurrect_after_delete:NoResurrectionAfterDeletion \
  dispatch_without_approval:NoDispatchWithoutAcceptedIntent \
  reuse_source_binding_with_changed_params:ApprovalFreeMemoryHasMatchingSource \
  lose_wake_on_park:NoLostWake; do
  expect_violation "5. Mutant ${spec%%:*} (${spec##*:})" sim "${spec%%:*}" "${spec##*:}"
done

echo ""
echo "All unified commit and effect ledger checks passed in $(($(ms_now) - total_t0))ms."
