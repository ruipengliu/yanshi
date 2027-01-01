#!/usr/bin/env bash
# 固定到上游已签名提交中的二进制。发布标签下的同名文件会随构建变化。
set -euo pipefail
cd "$(dirname "$0")/../docs/specs"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
revision=96ad1f0b73619c56909928f4e1c2d7437060b8b3
blob=348a7191a545df53fade62dd1d2b554a6df81f48
digest=c953c663948041f6b198935952233aacc09bef81784c929acb26eae07bedc72c
jar="$work/tla2tools.jar"
if [[ -n ${TLA_JAR:-} ]]; then
  # 不让清单中的相对 Class-Path 加载外部目录里未经校验的其他 JAR。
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
cp ./*.tla ./*.cfg "$work/"
cd "$work"
shopt -s nullglob
cfgs=(./*.cfg)
if [[ ${#cfgs[@]} -eq 0 ]]; then
  echo "check-specs: no .cfg models found in docs/specs" >&2
  exit 1
fi
for cfg in "${cfgs[@]}"; do
  model=$(basename "$cfg" .cfg)
  if [[ ! -f "$model.tla" ]]; then
    echo "check-specs: missing $model.tla for $cfg" >&2
    exit 1
  fi
  java -Xmx768m -XX:+UseParallelGC -cp "$jar" tlc2.TLC -metadir "$work/$model" -config "$model.cfg" "$model.tla"
done
