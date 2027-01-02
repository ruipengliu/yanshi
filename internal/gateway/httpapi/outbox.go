package httpapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/feed"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/spi/storage"
)

var (
	errOutboxPartition = errors.New(reasonOutboxUnknownPartition)
	errOutboxDeleted   = errors.New("outbox: confirmed deletion")
)

var outboxErrors = []errorRule{
	{outbox.ErrInvalid, http.StatusBadRequest, codeInvalidArgument, ""},
	{outbox.ErrCursor, http.StatusBadRequest, codeInvalidArgument, ""},
	{outbox.ErrScope, http.StatusForbidden, codeForbidden, ""},
	{outbox.ErrFilter, http.StatusConflict, codeConflict, reasonOutboxFilterChanged},
	{outbox.ErrEpoch, http.StatusGone, codeGone, reasonOutboxEpochChanged},
	{outbox.ErrExpired, http.StatusGone, codeGone, reasonOutboxCursorExpired},
}

func (s *Server) outboxError(w http.ResponseWriter, err error) {
	if errors.Is(err, errOutboxPartition) {
		writeJSON(w, http.StatusNotFound, newErrorResponse(errOutboxPartition.Error(), codeNotFound, reasonOutboxUnknownPartition))
		return
	}
	status, body := classifyError(err, outboxErrors)
	if status == http.StatusInternalServerError {
		w.Header().Set("Retry-After", "1")
		status, body = http.StatusServiceUnavailable, newErrorResponse("outbox_unavailable", codeOutboxUnavailable, "")
	}
	writeJSON(w, status, body)
}

func (s *Server) parseOutboxRequest(w http.ResponseWriter, r *http.Request) (outbox.Request, bool) {
	w.Header().Set("Cache-Control", "no-store")
	bl, ok := businessLineOf(w, r, s)
	if !ok {
		return outbox.Request{}, false
	}
	q := r.URL.Query()
	if requested := q.Get("business_line"); requested != "" && requested != bl {
		s.fail(w, errForbidden)
		return outbox.Request{}, false
	}
	if q.Has("after") || q.Has("shard") {
		s.outboxError(w, outbox.ErrInvalid)
		return outbox.Request{}, false
	}
	req := outbox.Request{BusinessLine: bl}
	if q.Has("limit") {
		limit, err := strconv.Atoi(q.Get("limit"))
		if err != nil || limit < 1 {
			s.outboxError(w, outbox.ErrInvalid)
			return req, false
		}
		req.Limit = limit
	}
	if q.Has("kinds") {
		for _, value := range q["kinds"] {
			for _, kind := range strings.Split(value, ",") {
				req.Kinds = append(req.Kinds, outbox.Kind(kind))
			}
		}
	}
	var err error
	req, err = req.Normalize()
	if err != nil {
		s.outboxError(w, err)
		return req, false
	}
	if s.Outbox == nil || s.OutboxTokens == nil {
		s.outboxError(w, errors.New("outbox_unavailable"))
		return req, false
	}
	return req, true
}

func (s *Server) writeOutbox(w http.ResponseWriter, data proto.Message) {
	raw, err := pj.Marshal(data)
	if err != nil {
		s.outboxError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	_, _ = w.Write(raw) //nolint:gosec // G705: application/json protojson response
}

func (s *Server) outboxHead(ctx context.Context, req outbox.Request) (string, error) {
	head, err := s.Outbox.Head(ctx, req)
	if err == nil && !outbox.ValidCursorSize(head) {
		return "", errors.New("outbox: invalid recovery head")
	}
	return head, err
}

func (s *Server) discoverOutbox(w http.ResponseWriter, r *http.Request) {
	req, ok := s.parseOutboxRequest(w, r)
	if !ok {
		return
	}
	topology := sha256.Sum256([]byte("\x00"))
	ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
	defer cancel()
	part := &v1.OutboxPartition{
		Handle: s.OutboxTokens.Handle(req.BusinessLine, 0),
		Status: v1.OutboxPartitionStatus_OUTBOX_PARTITION_STATUS_UNAVAILABLE,
	}
	if head, err := s.outboxHead(ctx, req); err == nil {
		part.Status = v1.OutboxPartitionStatus_OUTBOX_PARTITION_STATUS_READY
		part.RecoveryToken = s.OutboxTokens.Seal(part.Handle, req, head)
	}
	s.writeOutbox(w, &v1.DiscoverOutboxResponse{
		TopologyVersion: hex.EncodeToString(topology[:]),
		SinglePartition: true,
		Partitions:      []*v1.OutboxPartition{part},
	})
}

func (s *Server) bindOutboxPartition(w http.ResponseWriter, r *http.Request, req outbox.Request) (outbox.Request, bool) {
	handle := r.PathValue("handle")
	if s.OutboxTokens.Handle(req.BusinessLine, 0) != handle {
		s.outboxError(w, errOutboxPartition)
		return req, false
	}
	if token := r.URL.Query().Get("token"); token != "" {
		var err error
		req.After, err = s.OutboxTokens.Open(handle, req, token)
		if err != nil {
			s.outboxError(w, err)
			return req, false
		}
	}
	return req, true
}

const (
	defaultOutboxWait    = 25 * time.Second
	defaultOutboxRecheck = time.Second
)

func (s *Server) parseOutboxWait(r *http.Request) (time.Duration, error) {
	raw := r.URL.Query().Get("wait_ms")
	if raw == "" {
		return 0, nil
	}
	ms, err := parseUint(raw)
	if err != nil {
		return 0, outbox.ErrInvalid
	}
	if ms == 0 {
		return 0, nil
	}
	maxWait := s.OutboxWait
	if maxWait <= 0 {
		maxWait = defaultOutboxWait
	}
	maxMS := int64(maxWait / time.Millisecond)
	if maxMS <= 0 {
		return maxWait, nil
	}
	if ms >= uint64(maxMS) {
		return maxWait, nil
	}
	// 上方已校验 ms < maxMS，使用 int64 差值避免 uint64->int64 溢出告警。
	return maxWait - time.Duration(uint64(maxMS)-ms)*time.Millisecond, nil //nolint:gosec // G115: bounded by uint64(maxMS) > ms
}

func (s *Server) readOutboxWithWait(ctx context.Context, req outbox.Request, wait time.Duration) (outbox.Page, error) {
	page, err := s.Outbox.Read(ctx, req)
	if err != nil || len(page.Events) > 0 || wait <= 0 {
		return page, err
	}
	notify, unsub := s.Outbox.Subscribe(req.BusinessLine)
	if unsub != nil {
		defer unsub()
	}
	recheck := s.OutboxRecheck
	if recheck <= 0 {
		recheck = defaultOutboxRecheck
	}
	waitCtx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	// 先订阅再复读一次，避免漏掉首次读取与建立订阅之间的通知。
	if next, err := s.Outbox.Read(waitCtx, req); err == nil {
		page = next
		if len(page.Events) > 0 {
			return page, nil
		}
	} else if waitCtx.Err() == context.DeadlineExceeded && ctx.Err() == nil {
		return page, nil
	} else {
		return outbox.Page{}, err
	}
	for {
		timer := time.NewTimer(recheck)
		select {
		case <-waitCtx.Done():
			timer.Stop()
			if ctx.Err() != nil {
				return outbox.Page{}, ctx.Err()
			}
			return page, nil
		case _, ok := <-notify:
			timer.Stop()
			if !ok {
				notify = nil
			}
		case <-timer.C:
		}
		next, err := s.Outbox.Read(waitCtx, req)
		if err != nil {
			if waitCtx.Err() == context.DeadlineExceeded && ctx.Err() == nil {
				return page, nil
			}
			return outbox.Page{}, err
		}
		page = next
		if len(page.Events) > 0 {
			return page, nil
		}
	}
}

func (s *Server) readOutbox(w http.ResponseWriter, r *http.Request) {
	req, ok := s.parseOutboxRequest(w, r)
	if !ok {
		return
	}
	req, ok = s.bindOutboxPartition(w, r, req)
	if !ok {
		return
	}
	wait, err := s.parseOutboxWait(r)
	if err != nil {
		s.outboxError(w, err)
		return
	}
	page, err := s.readOutboxWithWait(r.Context(), req, wait)
	if err == nil {
		err = page.Validate(req)
	}
	if err != nil {
		s.outboxError(w, err)
		return
	}
	response := &v1.ReadOutboxResponse{
		Events:    make([]*v1.OutboxEnvelope, 0, len(page.Events)),
		NextToken: s.OutboxTokens.Seal(r.PathValue("handle"), req, page.Next),
	}
	for _, e := range page.Events {
		response.Events = append(response.Events, &v1.OutboxEnvelope{
			EnvelopeId:        e.EnvelopeID,
			BusinessLine:      e.BusinessLine,
			EndUser:           e.EndUser,
			SessionId:         e.SessionID,
			Seq:               e.Seq,
			Kind:              string(e.Kind),
			ExecId:            e.ExecID,
			EffectId:          e.EffectID,
			ProposalId:        e.ProposalID,
			TargetId:          e.TargetID,
			TargetVersion:     e.TargetVersion,
			Reason:            e.Reason,
			DeletionRequestId: e.DeletionRequestID,
		})
	}
	s.writeOutbox(w, response)
}

func (s *Server) recoverOutbox(w http.ResponseWriter, r *http.Request) {
	req, ok := s.parseOutboxRequest(w, r)
	if !ok {
		return
	}
	req, ok = s.bindOutboxPartition(w, r, req)
	if !ok {
		return
	}
	q := r.URL.Query()
	owner, sid := q.Get("end_user"), q.Get("session_id")
	if req.After == "" || (owner == "") == (sid == "") ||
		(owner != "" && (q.Has("after_seq") || q.Has("snapshot_seq"))) ||
		(sid != "" && q.Has("after_session")) {
		s.outboxError(w, outbox.ErrInvalid)
		return
	}
	ctx := r.Context()
	if _, err := s.outboxHead(ctx, req); err != nil {
		s.outboxError(w, err)
		return
	}
	response := &v1.RecoverOutboxResponse{}
	var scope lifecycle.Scope
	var err error
	switch {
	case s.Service == nil || s.Service.Store == nil || s.Service.Store.Log == nil || (owner != "" && s.Service.Index == nil):
		s.outboxError(w, errors.New("outbox recovery unavailable"))
		return
	case owner != "":
		response, err = s.recoverOutboxAccount(r, req, owner)
	default:
		response, scope, err = s.recoverOutboxSession(r, req, sid)
		if errors.Is(err, service.ErrNotFound) {
			err = s.outboxAbsence(r, req.BusinessLine, sid)
		}
	}
	// 世代复验确保恢复过程中未发生 PITR 重建换代。
	if _, epochErr := s.outboxHead(ctx, req); epochErr != nil {
		s.outboxError(w, epochErr)
		return
	}
	if err == nil && owner != "" {
		var gone bool
		gone, err = lifecycle.EndUserDeleted(ctx, s.Service.Deletions, req.BusinessLine, owner)
		if gone {
			response = &v1.RecoverOutboxResponse{}
		}
	} else if err == nil && scope.SessionID != "" {
		var gone bool
		gone, err = lifecycle.Blocked(ctx, s.Service.Deletions, scope)
		if gone && err == nil {
			err = errOutboxDeleted
		}
	}
	if err != nil {
		switch {
		case sid != "" && errors.Is(err, errOutboxDeleted):
			writeJSON(w, http.StatusNotFound, newErrorResponse(service.ErrNotFound.Error(), codeNotFound, reasonOutboxSessionMissing))
		case errors.Is(err, service.ErrNotFound), errors.Is(err, service.ErrInvalid):
			s.fail(w, err)
		default:
			s.outboxError(w, err)
		}
		return
	}
	s.writeOutbox(w, response)
}

// 未创建、无权访问和已经删除对普通读者都是 404。恢复方会持久化删除结论，
// 只有归属相符的会话墓碑或已核验创建事实对应的用户屏障可以支持这个结论。
func (s *Server) outboxAbsence(r *http.Request, line, sid string) error {
	d := s.Service.Deletions
	if d == nil {
		return service.ErrNotFound
	}
	ctx := owned(r)
	t, err := d.Get(ctx, sid)
	if err == nil {
		if t != nil && t.SessionID == sid && t.BusinessLine == line {
			return errOutboxDeleted
		}
		return service.ErrNotFound
	}
	if !errors.Is(err, lifecycle.ErrNotFound) {
		return err
	}
	scope, err := service.SessionScope(ctx, s.Service.Store, sid)
	if err != nil {
		return err
	}
	if scope.BusinessLine == line {
		if gone, err := lifecycle.EndUserDeleted(ctx, d, line, scope.EndUser); err != nil {
			return err
		} else if gone {
			return errOutboxDeleted
		}
	}
	return service.ErrNotFound
}

func (s *Server) recoverOutboxAccount(r *http.Request, req outbox.Request, owner string) (*v1.RecoverOutboxResponse, error) {
	after, limit := r.URL.Query().Get("after_session"), min(req.Limit, 200)
	page, next, err := s.Service.Index.List(r.Context(), storage.SessionListQuery{
		BusinessLine:  req.BusinessLine,
		EndUser:       owner,
		Cursor:        after,
		Limit:         limit,
		OrderByID:     true,
		IncludeHidden: true,
	})
	if err != nil {
		return nil, err
	}
	if len(page) > limit {
		return nil, errors.New("oversized outbox recovery index page")
	}
	response := &v1.RecoverOutboxResponse{NextSession: next}
	for _, session := range page {
		if session == nil || session.BusinessLine != req.BusinessLine || session.EndUser != owner || session.ID <= after {
			return nil, errors.New("inconsistent outbox recovery index")
		}
		response.SessionIds = append(response.SessionIds, session.ID)
		after = session.ID
	}
	if next != "" && (len(page) == 0 || next != after) {
		return nil, errors.New("inconsistent outbox recovery cursor")
	}
	// 创建先写索引再写日志。空日志不能进入补读集合，随后产生的信封仍可从固定水位续读。
	ids := response.SessionIds
	created, err := eventlog.Creations(r.Context(), s.Service.Store.History(), ids)
	if err != nil {
		return nil, err
	}
	response.SessionIds = ids[:0]
	for i, row := range created {
		if row == nil {
			continue
		}
		if c := row.GetSessionCreated(); c.GetBusinessLine() != req.BusinessLine || c.GetEndUser() != owner {
			return nil, errors.New("inconsistent outbox recovery owner")
		}
		response.SessionIds = append(response.SessionIds, ids[i])
	}
	return response, nil
}

func (s *Server) recoverOutboxSession(r *http.Request, req outbox.Request, sid string) (*v1.RecoverOutboxResponse, lifecycle.Scope, error) {
	q := r.URL.Query()
	after, err := parseUint(q.Get("after_seq"))
	if err != nil {
		return nil, lifecycle.Scope{}, err
	}
	snapshot, err := parseUint(q.Get("snapshot_seq"))
	if err != nil {
		return nil, lifecycle.Scope{}, err
	}
	store := *s.Service.Store
	store.DisableSnapshotWrite = true
	reader := &service.Service{Store: &store, Deletions: s.Service.Deletions}
	ctx := owned(r)
	st, err := reader.Load(ctx, sid)
	if err != nil {
		return nil, lifecycle.Scope{}, err
	}
	if st.Created.GetBusinessLine() != req.BusinessLine {
		return nil, lifecycle.Scope{}, service.ErrNotFound
	}
	if snapshot == 0 {
		snapshot = st.Seq
	}
	if after > snapshot || snapshot > st.Seq {
		return nil, lifecycle.Scope{}, service.ErrInvalid
	}
	response := &v1.RecoverOutboxResponse{ThroughSeq: after, SnapshotSeq: snapshot}
	if after == snapshot {
		return response, session.LifecycleScope(st), nil
	}
	limit := min(req.Limit, 256)
	if limit <= 0 {
		return nil, lifecycle.Scope{}, outbox.ErrInvalid
	}
	batch := limit
	if rem := snapshot - after; rem <= 256 && int(rem) < batch {
		batch = int(rem)
	}
	rows, err := store.ReadHistoryPage(ctx, sid, after, batch)
	if err != nil {
		return nil, lifecycle.Scope{}, err
	}
	if len(rows) != batch {
		if _, err := reader.Load(ctx, sid); err != nil {
			return nil, lifecycle.Scope{}, err
		}
		return nil, lifecycle.Scope{}, errors.New("incomplete outbox recovery fact page")
	}
	for _, event := range rows {
		response.ThroughSeq = event.GetSeq()
		if public := feed.Public(event); public != nil {
			response.Facts = append(response.Facts, public)
		}
	}
	response.More = response.ThroughSeq < snapshot
	return response, session.LifecycleScope(st), nil
}
