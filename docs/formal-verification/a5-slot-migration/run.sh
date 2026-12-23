#!/usr/bin/env bash
# A5 迁槽即换代：验证 ADR-0046 的步骤顺序，回放 Go SDK 的 PG ABA 轨迹。
set -euo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$DIR/../../.." && pwd)"
cd "$DIR"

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

# 变体须违反指定的不变量：只看退出码会把类型错误等失败误当作“抓到了”。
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

total_t0="$(ms_now)"

SAMPLES="${SAMPLES:-100000}"
BACKEND_ARGS=()
if [ -n "${QUINT_BACKEND:-}" ]; then
  BACKEND_ARGS=(--backend="$QUINT_BACKEND")
fi

run_step "1. Quint typecheck" \
  pnpm exec quint typecheck slot_migration.qnt

run_step "2. Scenario tests" \
  bash -c 'for main in scenarios single_scenarios rotate_during_rollout_identity; do pnpm exec quint test "$@" --main="$main" slot_migration.qnt || exit 1; done' _ "${BACKEND_ARGS[@]}"

# correct 是 启用换代和消费方的 identity 核对；correct_without_identity 检验 ADR 的换代本身也成立；
# correct_single 的合并只剩分片 0，消费方 在单库与多分片的进度之间切换。
for main in correct correct_without_identity correct_single; do
  run_step "3. Random simulation $main ($SAMPLES samples x 40 steps)" \
    pnpm exec quint run "${BACKEND_ARGS[@]}" --main=$main --seed=0x5a5 --max-samples="$SAMPLES" --max-steps=40 --invariant=allInvariants slot_migration.qnt
done

# 后两个见证证明模拟走到了分片被移除、以及移除后重新加入的追平状态。
for w in witnessNoSettledRollback witnessNoUndrainedLoss witnessNoSettledRemoval witnessNoSettledReadd; do
  expect_violation "4. Reachability $w" \
    pnpm exec quint run "${BACKEND_ARGS[@]}" --main=correct --seed=0x5a5 --max-samples="$SAMPLES" --max-steps=40 --invariant="$w" slot_migration.qnt
done
# 切到单库后追平、经 404 确认合并中被删除的 Session、切回多分片后追平、从过期的单库进度出发合回单库后追平，
# 以及非分片内核下追平、从非分片迁槽扩回多分片后追平。
for w in witnessNoSettledSingle witnessNoSingleConfirm witnessNoSettledReadd witnessNoStaleSingleSettled \
  witnessNoSettledUnsharded witnessNoSettledAfterUnsharded; do
  expect_violation "4. Reachability $w in correct_single" \
    pnpm exec quint run "${BACKEND_ARGS[@]}" --main=correct_single --seed=0x5a5 --max-samples="$SAMPLES" --max-steps=40 --invariant="$w" slot_migration.qnt
done

# 符号检查的代价随步数约三倍增长（Mac mini：5 步 22 秒、6 步 78 秒），只做浅层穷尽；深层交错靠第 3 步。
# TLC 穷尽全状态空间不可行（15 分钟后状态文件已达 17 GB）。
if [ "${SKIP_APALACHE:-0}" = "1" ]; then
  echo "==> 5. Apalache bounded check skipped (SKIP_APALACHE=1)"
else
  run_step "5. Apalache bounded check (max-steps=5)" \
    pnpm exec quint verify --main=correct --max-steps=5 --invariant=allInvariants slot_migration.qnt
fi

# 每个变体违反 ADR 的一处顺序，消费端没有 identity 核对时，随机模拟须找到反例；shard_seen_round 是消费端的缺陷，有核对。
# keep_single_epoch 从不对分片 0 换代，有核对：过期的单库进度合回单库时摘要与当时相同，只能靠分片 0 的世代失效。
# single_uses_slots 是消费端的假想缺陷：单库只补读回答里列出的槽位，非分片内核的回答不带槽位。
for spec in \
  keep_source_rows:invNoResidue \
  keep_source_copy:invNoResidue \
  drop_source_at_copy:invNoFalseGone \
  no_target_rotation:invConverged \
  rotate_before_switch:invConverged \
  rotate_during_rollout:invConverged \
  drain_before_stop:invDrainKeepsReasons \
  shard_seen_round:invConverged \
  keep_single_epoch:invConverged \
  single_uses_slots:invConverged; do
  expect_violation "6. Mutant ${spec%%:*} (${spec##*:})" \
    pnpm exec quint run "${BACKEND_ARGS[@]}" --main="${spec%%:*}" --seed=0x5a5 --max-samples="$SAMPLES" --max-steps=40 --invariant="${spec##*:}" slot_migration.qnt
done

# 有 identity 核对时，三个换代顺序的变体信封仍须收齐，且模拟确实走到了迁移后追平的状态。
for main in no_target_rotation_identity rotate_before_switch_identity rotate_during_rollout_identity; do
  run_step "7. Identity check covers $main" \
    pnpm exec quint run "${BACKEND_ARGS[@]}" --main=$main --seed=0x5a5 --max-samples="$SAMPLES" --max-steps=40 --invariant=invConverged slot_migration.qnt
  expect_violation "7. Reachability witnessNoSettledMigration in $main" \
    pnpm exec quint run "${BACKEND_ARGS[@]}" --main=$main --seed=0x5a5 --max-samples="$SAMPLES" --max-steps=40 --invariant=witnessNoSettledMigration slot_migration.qnt
done

# 摘要不是单调的：回滚恢复原部署制品时与移除前相同。被移除的源分片也不换代时，核对兜不住，须找到反例。
expect_violation "8. Identity ABA no_target_rotation_skip_removed_identity (invConverged)" \
  pnpm exec quint run "${BACKEND_ARGS[@]}" --main=no_target_rotation_skip_removed_identity --seed=0x5a5 --max-samples="$SAMPLES" --max-steps=40 --invariant=invConverged slot_migration.qnt

mkdir -p generated
trace="$DIR/generated/sdk_aba_trace.qnt"
run_step "9a. PG ABA Go SDK trace export" \
  bash -c 'cd "$1" && rm -f "$2" && YANSHI_OUTBOX_A5_TRACE="$2" go test -race -count=1 -v ./internal/testkit/e2e -run "^TestOutboxV2ABA$" && test -s "$2"' _ "$ROOT" "$trace"
run_step "9b. PG ABA trace replay" \
  pnpm exec quint test "${BACKEND_ARGS[@]}" --main=sdk_aba_trace "$trace"

echo ""
echo "All A5 slot migration checks passed in $(($(ms_now) - total_t0))ms."
