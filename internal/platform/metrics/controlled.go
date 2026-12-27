package metrics

import "slices"

var (
	controlledDispatch      = counter("controlled_dispatch_total", "受控派发结果计数。", "receiver_kind", "outcome")
	controlledCheck         = counter("controlled_execution_check_total", "受控派发在线复核结果计数。", "caller", "outcome", "reason")
	controlledCheckDuration = histogram("controlled_execution_check_duration_seconds", "受控派发在线复核耗时。", latency, "caller", "outcome")
	controlledInboxPayload  = counter("controlled_inbox_payload_total", "收件箱按载荷版本读取计数。", "version")
	controlledRejection     = counter("controlled_dispatch_rejected_total", "受控派发接收端拦截计数。", "receiver_kind", "reason")
)

// 仅允许固定枚举进入标签。未知适配器、拒绝详情与原始错误不得扩展时间序列。
func boundedLabel(value, fallback string, allowed ...string) string {
	if slices.Contains(allowed, value) {
		return value
	}
	return fallback
}

func RecordControlledDispatch(kind, outcome string) {
	kind = boundedLabel(kind, "custom", "node", "sandbox", "mcp", "a2a")
	outcome = boundedLabel(outcome, "error", "dispatched", "rejected")
	controlledDispatch.WithLabelValues(kind, outcome).Inc()
}

func RecordControlledCheck(caller, outcome, reason string, seconds float64) {
	caller = boundedLabel(caller, "adapter", "node")
	outcome = boundedLabel(outcome, "error", "authorized", "denied")
	reason = boundedLabel(reason, "error", "none", "invalid", "not_found", "closed", "deleted", "revoked", "cancelled", "expired", "replayed", "mismatch")
	controlledCheck.WithLabelValues(caller, outcome, reason).Inc()
	controlledCheckDuration.WithLabelValues(caller, outcome).Observe(seconds)
}

func RecordInboxPayload(version int16) {
	label := "unknown"
	switch version {
	case 0:
		label = "v0_direct"
	case 1:
		label = "v1_controlled"
	}
	controlledInboxPayload.WithLabelValues(label).Inc()
}

func RecordControlledRejection(kind, reason string) {
	// 未登记的接收端没有对应的拦截计数，避免误归因。
	if boundedLabel(kind, "", "node", "sandbox", "mcp", "a2a") == "" {
		return
	}
	reason = boundedLabel(reason, "denied", "invalid_proof", "binding_mismatch", "expired", "replay", "uncontrolled_blocked", "config")
	controlledRejection.WithLabelValues(kind, reason).Inc()
}
