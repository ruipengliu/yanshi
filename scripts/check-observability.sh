#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../deploy/observability"

# 固定 Prometheus 3.5.0。离线环境可以用 PROMTOOL 指定本机二进制文件。
run_promtool() {
  if [[ -n "${PROMTOOL:-}" ]]; then
    "$PROMTOOL" "$@"
  else
    docker run -i --rm --network none -v "$PWD:/rules:ro" -w /rules --entrypoint /bin/promtool \
      prom/prometheus@sha256:63805ebb8d2b3920190daf1cb14a60871b16fd38bed42b857a3182bc621f4996 "$@"
  fi
}
run_promtool check config prometheus.yaml
run_promtool test rules rules_test.yaml
# 使用看板里的实际查询，替换 Grafana 变量后逐条交给 PromQL 解析器。
jq -e '[.panels[].targets[].expr | gsub("\\$cell"; "local")] |
  if length == 0 then error("看板缺少查询") else
    {groups: [{name: "dashboard", rules: (to_entries | map({record: "panel_\(.key)", expr: .value}))}]}
  end' dashboard.json | run_promtool check rules
