package outbox

import (
	"errors"
	"slices"
	"strings"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

const defaultPageSize = 100

func exceedsPage(n uint64, limit int) bool {
	if limit == 0 {
		limit = defaultPageSize
	}
	return limit < 0 || n > uint64(limit)
}

// 验证整页后才能开启业务事务。独立 Source 也要经过这道检查，不能信任它已做过 HTTP 校验。
func validatePage(page *v2.ReadOutboxResponse, line string, kinds []string, limit int) error {
	if exceedsPage(uint64(len(page.GetEvents())), limit) {
		return errors.New("outbox: oversized envelope page")
	}
	if page.GetNextToken() == "" {
		return errors.New("outbox: missing next token")
	}
	for _, e := range page.GetEvents() {
		if (line != "" && e.GetBusinessLine() != line) || (kinds != nil && !slices.Contains(kinds, e.GetKind())) || !validEnvelope(e) {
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

func validateAccount(page *v2.RecoverOutboxResponse, after string, limit int) error {
	if page == nil || exceedsPage(uint64(len(page.GetSessionIds())), limit) || page.GetOutOfPartition() || len(page.GetFacts()) != 0 ||
		page.GetThroughSeq() != 0 || page.GetSnapshotSeq() != 0 || page.GetMore() {
		return errors.New("outbox: invalid account response")
	}
	last := after
	for _, sid := range page.GetSessionIds() {
		if sid <= last || strings.IndexByte(sid, 0) >= 0 {
			return errors.New("outbox: unordered session list")
		}
		last = sid
	}
	if next := page.GetNextSession(); next != "" && (next <= after || next < last || strings.IndexByte(next, 0) >= 0) {
		return errors.New("outbox: invalid session cursor")
	}

	return nil
}

func validateFacts(page *v2.RecoverOutboxResponse, sid string, after, pinned uint64, limit int) error {
	if page.GetNextSession() != "" || len(page.GetSessionIds()) != 0 {
		return errors.New("outbox: unexpected account data")
	}
	through, snapshot, more := page.GetThroughSeq(), page.GetSnapshotSeq(), page.GetMore()
	if page.GetOutOfPartition() {
		if pinned != 0 || snapshot != 0 || through != 0 || more || len(page.GetFacts()) != 0 {
			return errors.New("outbox: conflicting partition response")
		}
		return nil
	}
	// 页长包含未公开的事件。先验序号再相减，避免接近上界时相加回绕。
	if snapshot == 0 || through < after || through > snapshot || exceedsPage(through-after, limit) ||
		(pinned != 0 && pinned != snapshot) || more != (through < snapshot) ||
		(more && through == after) {
		return errors.New("outbox: invalid fact scan progress")
	}
	seq := after
	for _, fact := range page.GetFacts() {
		if fact.GetSessionId() != sid || fact.GetSeq() <= seq || fact.GetSeq() > through {
			return errors.New("outbox: unordered fact page")
		}
		seq = fact.GetSeq()
	}

	return nil
}
