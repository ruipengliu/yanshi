package outbox

import (
	"errors"
	"strings"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// 验证整页后才能开启业务事务。独立 Source 也要经过这道检查，不能信任它已做过 HTTP 校验。
func validatePage(page *v2.ReadOutboxResponse, line string) error {
	if page.GetNextToken() == "" {
		return errors.New("outbox: missing next token")
	}
	for _, e := range page.GetEvents() {
		if (line != "" && e.GetBusinessLine() != line) || !validEnvelope(e) {
			return errors.New("outbox: invalid envelope")
		}
	}
	return nil
}

func validEnvelope(e *v2.OutboxEnvelope) bool {
	if e.GetEnvelopeId() == "" || e.GetBusinessLine() == "" || e.GetSessionId() == "" {
		return false
	}
	for _, value := range []string{e.EnvelopeId, e.BusinessLine, e.SessionId, e.EndUser, e.ExecId, e.EffectId,
		e.ProposalId, e.TargetId, e.TargetVersion, e.Reason, e.DeletionRequestId} {
		if strings.IndexByte(value, 0) >= 0 {
			return false
		}
	}
	if e.Kind == "session_deleted" {
		return e.Seq == 0 && e.EndUser == "" && e.ExecId == "" && e.EffectId == "" &&
			e.ProposalId == "" && e.TargetId == "" && e.TargetVersion == ""
	}
	if e.Seq == 0 || e.DeletionRequestId != "" {
		return false
	}
	switch e.Kind {
	case "output_delivered":
		return e.ExecId != "" && e.ProposalId != "" && e.EffectId != "" && e.Reason == ""
	case "output_blocked":
		return e.ExecId != "" && e.Reason != ""
	case "execution_completed", "execution_failed", "approval_requested", "session_closed",
		"interaction_pending", "effect_unknown", "effect_reconciled", "effect_reconciled_after_close":
		// 网关将普通事件的 call_id 放入 effect_id。
		return e.Reason == "" && e.ProposalId == ""
	default:
		return false
	}
}
