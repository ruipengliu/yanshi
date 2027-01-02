#!/usr/bin/env bash
# TLA+ Trace Validation：从真实 Go 内核与存储执行中采集轨迹，
# 使用与 scripts/check-specs.sh 相同的固定 SHA-256 tla2tools.jar 交由 TLC 逐步核验，
# 并执行一次负向篡改自检以证明轨迹校验器能真实捕获实现偏离。
set -euo pipefail

repo_root="$(cd "$(dirname "$0")/.." && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

revision=96ad1f0b73619c56909928f4e1c2d7437060b8b3
blob=348a7191a545df53fade62dd1d2b554a6df81f48
digest=c953c663948041f6b198935952233aacc09bef81784c929acb26eae07bedc72c
jar="$work/tla2tools.jar"

if [[ -n ${TLA_JAR:-} ]]; then
  cp "$TLA_JAR" "$jar"
else
  if ! curl --retry 1 --max-time 45 -fsSL -H 'Accept: application/vnd.github.raw+json' \
    "https://api.github.com/repos/tlaplus/vscode-tlaplus/git/blobs/$blob" -o "$jar"; then
    curl --retry 2 --max-time 45 -fsSL \
      "https://raw.githubusercontent.com/tlaplus/vscode-tlaplus/$revision/tools/tla2tools.jar" -o "$jar"
  fi
fi

if command -v sha256sum >/dev/null 2>&1; then
  printf '%s  %s\n' "$digest" "$jar" | sha256sum -c -
else
  printf '%s  %s\n' "$digest" "$jar" | shasum -a 256 -c -
fi

traces_dir="$work/traces"
mkdir -p "$traces_dir"

echo "=== 1. Running real Go kernel traceval tests and exporting traces ==="
(cd "$repo_root" && go test -count=1 -v ./internal/testkit/traceval -run '^TestTrace' -trace.export="$traces_dir")

spec_work="$work/specs"
mkdir -p "$spec_work"
cp "$repo_root"/docs/specs/*.tla "$spec_work/"
cp "$repo_root"/docs/specs/trace/*.tla "$repo_root"/docs/specs/trace/*.cfg "$spec_work/"
cp "$traces_dir"/*.tla "$spec_work/"

run_tlc() {
  local model="$1"
  local dir="$2"
  echo "=== 2. TLC trace validation: $model ==="
  (cd "$dir" && java -Xmx768m -XX:+UseParallelGC -cp "$jar" tlc2.TLC \
    -metadir "$dir/meta-$model" -config "$model.cfg" "$model.tla")
}

for model in SealedArchiveTrace ExecutionBarrierTrace EffectLifecycleTrace EventLogTombstoneTrace OutboxWatermarkTrace; do
  if [[ ! -f "$spec_work/${model}Data.tla" ]]; then
    echo "check-trace-specs: missing exported trace module ${model}Data.tla" >&2
    exit 1
  fi
  run_tlc "$model" "$spec_work"
done

echo "=== 3. Negative self-test: verifying TLC rejects mutated kernel traces (5/5) ==="
neg_work="$work/negative"
mkdir -p "$neg_work"
cp "$spec_work"/*.tla "$spec_work"/*.cfg "$neg_work/"

sed 's/archivedSeq |-> [0-9][0-9]*/archivedSeq |-> 6/' "$spec_work/SealedArchiveTraceData.tla" > "$neg_work/SealedArchiveTraceData.tla"
if cmp -s "$spec_work/SealedArchiveTraceData.tla" "$neg_work/SealedArchiveTraceData.tla"; then
  echo "check-trace-specs: ERROR — SealedArchive negative mutation did not match!" >&2
  exit 1
fi
if (cd "$neg_work" && java -Xmx512m -XX:+UseParallelGC -cp "$jar" tlc2.TLC \
  -metadir "$neg_work/meta-neg-arch" -config SealedArchiveTrace.cfg SealedArchiveTrace.tla >/dev/null 2>&1); then
  echo "check-trace-specs: ERROR — TLC accepted a deliberately corrupted SealedArchive trace!" >&2
  exit 1
fi

sed 's/purged |-> \[s1 |-> TRUE/purged |-> [s1 |-> FALSE/' "$spec_work/EventLogTombstoneTraceData.tla" > "$neg_work/EventLogTombstoneTraceData.tla"
if cmp -s "$spec_work/EventLogTombstoneTraceData.tla" "$neg_work/EventLogTombstoneTraceData.tla"; then
  echo "check-trace-specs: ERROR — EventLogTombstone negative mutation did not match!" >&2
  exit 1
fi
if (cd "$neg_work" && java -Xmx512m -XX:+UseParallelGC -cp "$jar" tlc2.TLC \
  -metadir "$neg_work/meta-neg-el" -config EventLogTombstoneTrace.cfg EventLogTombstoneTrace.tla >/dev/null 2>&1); then
  echo "check-trace-specs: ERROR — TLC accepted a deliberately corrupted EventLogTombstone trace!" >&2
  exit 1
fi

sed 's/cursorXID |-> 1/cursorXID |-> 3/' "$spec_work/OutboxWatermarkTraceData.tla" > "$neg_work/OutboxWatermarkTraceData.tla"
if cmp -s "$spec_work/OutboxWatermarkTraceData.tla" "$neg_work/OutboxWatermarkTraceData.tla"; then
  echo "check-trace-specs: ERROR — OutboxWatermark negative mutation did not match!" >&2
  exit 1
fi
if (cd "$neg_work" && java -Xmx512m -XX:+UseParallelGC -cp "$jar" tlc2.TLC \
  -metadir "$neg_work/meta-neg-ob" -config OutboxWatermarkTrace.cfg OutboxWatermarkTrace.tla >/dev/null 2>&1); then
  echo "check-trace-specs: ERROR — TLC accepted a deliberately corrupted OutboxWatermark trace!" >&2
  exit 1
fi

sed 's/executions |-> 1/executions |-> 2/' "$spec_work/EffectLifecycleTraceData.tla" > "$neg_work/EffectLifecycleTraceData.tla"
if cmp -s "$spec_work/EffectLifecycleTraceData.tla" "$neg_work/EffectLifecycleTraceData.tla"; then
  echo "check-trace-specs: ERROR — EffectLifecycle negative mutation did not match!" >&2
  exit 1
fi
if (cd "$neg_work" && java -Xmx512m -XX:+UseParallelGC -cp "$jar" tlc2.TLC \
  -metadir "$neg_work/meta-neg-eff" -config EffectLifecycleTrace.cfg EffectLifecycleTrace.tla >/dev/null 2>&1); then
  echo "check-trace-specs: ERROR — TLC accepted a deliberately corrupted EffectLifecycle trace!" >&2
  exit 1
fi

sed 's/stateRev |-> 2/stateRev |-> 3/' "$spec_work/ExecutionBarrierTraceData.tla" > "$neg_work/ExecutionBarrierTraceData.tla"
if cmp -s "$spec_work/ExecutionBarrierTraceData.tla" "$neg_work/ExecutionBarrierTraceData.tla"; then
  echo "check-trace-specs: ERROR — ExecutionBarrier negative mutation did not match!" >&2
  exit 1
fi
if (cd "$neg_work" && java -Xmx512m -XX:+UseParallelGC -cp "$jar" tlc2.TLC \
  -metadir "$neg_work/meta-neg-eb" -config ExecutionBarrierTrace.cfg ExecutionBarrierTrace.tla >/dev/null 2>&1); then
  echo "check-trace-specs: ERROR — TLC accepted a deliberately corrupted ExecutionBarrier trace!" >&2
  exit 1
fi
echo "Negative self-test passed: TLC rejected all 5/5 mutated traces as expected."
