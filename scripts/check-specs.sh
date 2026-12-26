#!/usr/bin/env bash
# 固定工具版本与摘要，状态目录和下载文件不进入工作树。
set -euo pipefail
cd "$(dirname "$0")/../docs/specs"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
jar=${TLA_JAR:-$work/tla2tools.jar}
if [[ -z ${TLA_JAR:-} ]]; then
  curl --retry 3 --max-time 90 -fsSL https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar -o "$jar"
fi
echo "9b36e67cd0e1200c7c9cb7cb33ee3b23ace9df55d15e90a9a939f04a5a771ea1  $jar" | sha256sum -c -
for model in SlotReshardFence EventLogTombstone EffectLifecycle OutboxWatermark; do
  java -Xmx768m -XX:+UseParallelGC -cp "$jar" tlc2.TLC -metadir "$work/$model" -config "$model.cfg" "$model.tla"
done
