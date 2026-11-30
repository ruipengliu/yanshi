#!/usr/bin/env bash
# 播放窗口先运行正确规约，再要求每个变异体给出反例。
set -euo pipefail
unset PNPM_CONFIG_ALLOW_BUILDS
dir="$(cd "$(dirname "$0")" && pwd)"
quint() {
  pnpm --dir "$dir/../erasure-summary-budget" exec quint "$@"
}

spec="$dir/call_evidence.qnt"
quint typecheck "$spec"
simulate() {
  quint run --main="$1" --seed=0x76 --max-samples=10000 --max-steps=40 --invariant=allInvariants --verbosity=1 "$spec"
}
simulate correct
for mutant in lateAck generatedAsPlayed inventedUpper closeWithoutFinal; do
  if output="$(simulate "$mutant" 2>&1)" || ! grep -q '\[violation\]' <<<"$output"; then
    printf '%s\n' "$output" >&2
    exit 1
  fi
  printf '%s 捕获反例\n' "$mutant"
done
