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
tmp_dir="$(mktemp -d)"
trap 'rm -rf "$tmp_dir"' EXIT
chmod 0755 "$tmp_dir"
jq -e '[.panels[].targets[].expr | gsub("\\$cell"; "local")] |
  if length == 0 then error("看板缺少查询") else
    {groups: [{name: "dashboard", rules: (to_entries | map({record: "panel_\(.key)", expr: .value}))}]}
  end' dashboard.json > "$tmp_dir/dashboard_rules.yaml"
chmod 0644 "$tmp_dir/dashboard_rules.yaml"
if [[ -n "${PROMTOOL:-}" ]]; then
  "$PROMTOOL" check rules "$tmp_dir/dashboard_rules.yaml"
else
  docker run --rm --network none -v "$tmp_dir:/dash:ro" -w /dash --entrypoint /bin/promtool \
    prom/prometheus@sha256:63805ebb8d2b3920190daf1cb14a60871b16fd38bed42b857a3182bc621f4996 check rules dashboard_rules.yaml
fi
