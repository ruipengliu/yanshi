# Yanshi 生产级可观测清单（Prometheus 告警与 Grafana 看板）

本目录提供与内核注册表严格同步的零 PII 可观测清单：

- [prometheus-alerts.yaml](prometheus-alerts.yaml)：覆盖网关与执行 SLO、工作队列与准入背压、副作用对账与 `UNKNOWN` 诚实暴露、受控派发安全边界、PostgreSQL 连接池/通知中继/Outbox 水位、封存冷归档对象对账与追踪背压六大运维域。
- [grafana-dashboard.json](grafana-dashboard.json)：对应上述运维域的 Grafana 看板模板（Schema v39，使用 `${DS_PROMETHEUS}` 数据源变量）。

## 防漂移保障

[observability_assets_test.go](../../internal/platform/metrics/observability_assets_test.go) 在每次 `go test` 与 CI 门禁中解析上述 YAML 与 JSON，并核对每一条 PromQL 引用的 `yanshi_*` 指标名与标签选择器均已在 `metrics.Registry` 真实注册，避免运维清单随代码演进而漂移。
