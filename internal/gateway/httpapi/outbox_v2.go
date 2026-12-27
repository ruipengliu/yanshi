package httpapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/feed"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

var errOutboxPartition = errors.New(reasonOutboxUnknownPartition)
var errOutboxDeleted = errors.New("outbox: confirmed deletion")

func (s *Server) outboxV2Request(w http.ResponseWriter, r *http.Request) (outbox.Request, bool) {
	w.Header().Set("Cache-Control", "no-store")
	req, ok := s.outboxRequest(w, r)
	if !ok {
		return req, false
	}
	if q := r.URL.Query(); q.Has("after") || q.Has("shard") {
		s.outboxError(w, outbox.ErrInvalid)
		return req, false
	}
	if s.OutboxTokens == nil {
		s.outboxError(w, errors.New("outbox v2 unavailable"))
		return req, false
	}
	return req, true
}

func (s *Server) outboxPartitionIDs() []int {
	if sharded, ok := s.Outbox.(outbox.Shards); ok {
		return sharded.ShardIDs()
	}
	return []int{0}
}

func (s *Server) writeOutboxV2(w http.ResponseWriter, data proto.Message) {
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

func (s *Server) discoverOutboxV2(w http.ResponseWriter, r *http.Request) {
	req, ok := s.outboxV2Request(w, r)
	if !ok {
		return
	}
	version, digest := "", ""
	if sharded, ok := s.Outbox.(outbox.Shards); ok {
		version, digest = sharded.Identity()
	}
	topology := sha256.Sum256([]byte(version + "\x00" + digest))
	ids := s.outboxPartitionIDs()
	response := &v2.DiscoverOutboxResponse{
		TopologyVersion: hex.EncodeToString(topology[:]),
		SinglePartition: len(ids) == 1,
		Partitions:      make([]*v2.OutboxPartition, len(ids)),
	}
	ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	jobs := make(chan int, len(ids))
	for i := range ids {
		jobs <- i
	}
	close(jobs)
	for range min(4, len(ids)) {
		wg.Go(func() {
			for i := range jobs {
				partReq := req
				partReq.Shard = ids[i]
				part := &v2.OutboxPartition{
					Handle: s.OutboxTokens.Handle(req.BusinessLine, ids[i]),
					Status: v2.OutboxPartitionStatus_OUTBOX_PARTITION_STATUS_UNAVAILABLE,
				}
				if head, err := s.outboxHead(ctx, partReq); err == nil {
					part.Status = v2.OutboxPartitionStatus_OUTBOX_PARTITION_STATUS_READY
					part.RecoveryToken = s.OutboxTokens.Seal(part.Handle, req, head)
				}
				response.Partitions[i] = part
			}
		})
	}
	wg.Wait()
	s.writeOutboxV2(w, response)
}

func (s *Server) bindOutboxV2(w http.ResponseWriter, r *http.Request, req outbox.Request) (outbox.Request, bool) {
	handle := r.PathValue("handle")
	for _, id := range s.outboxPartitionIDs() {
		if s.OutboxTokens.Handle(req.BusinessLine, id) != handle {
			continue
		}
		token := r.URL.Query().Get("token")
		if token != "" {
			var err error
			req.After, err = s.OutboxTokens.Open(handle, req, token)
			if err != nil {
				s.outboxError(w, err)
				return req, false
			}
		}
		req.Shard = id
		return req, true
	}
	s.outboxV2Error(w, errOutboxPartition)
	return req, false
}

func (s *Server) outboxV2Error(w http.ResponseWriter, err error) {
	if errors.Is(err, outbox.ErrShard) || errors.Is(err, errOutboxPartition) {
		writeJSON(w, http.StatusNotFound, errorResponse{Error: errOutboxPartition.Error(), Code: codeNotFound, Reason: reasonOutboxUnknownPartition})
		return
	}
	s.outboxError(w, err)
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
	var notify <-chan struct{}
	var unsub func()
	if sharded, ok := s.Outbox.(outbox.Shards); ok {
		notify, unsub = sharded.SubscribeShard(req.Shard, req.BusinessLine)
	} else {
		notify, unsub = s.Outbox.Subscribe(req.BusinessLine)
	}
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

func (s *Server) readOutboxV2(w http.ResponseWriter, r *http.Request) {
	req, ok := s.outboxV2Request(w, r)
	if !ok {
		return
	}
	req, ok = s.bindOutboxV2(w, r, req)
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
		s.outboxV2Error(w, err)
		return
	}
	response := &v2.ReadOutboxResponse{
		Events:    make([]*v2.OutboxEnvelope, 0, len(page.Events)),
		NextToken: s.OutboxTokens.Seal(r.PathValue("handle"), req, page.Next),
	}
	for _, e := range page.Events {
		effectID := e.EffectID
		if effectID == "" {
			effectID = e.CallID
		}
		response.Events = append(response.Events, &v2.OutboxEnvelope{
			EnvelopeId:        e.EnvelopeID,
			BusinessLine:      e.BusinessLine,
			EndUser:           e.EndUser,
			SessionId:         e.SessionID,
			Seq:               e.Seq,
			Kind:              string(e.Kind),
			ExecId:            e.ExecID,
			EffectId:          effectID,
			ProposalId:        e.ProposalID,
			TargetId:          e.TargetID,
			TargetVersion:     e.TargetVersion,
			Reason:            e.Reason,
			DeletionRequestId: e.DeletionRequestID,
		})
	}
	s.writeOutboxV2(w, response)
}

func (s *Server) recoverOutboxV2(w http.ResponseWriter, r *http.Request) {
	req, ok := s.outboxV2Request(w, r)
	if !ok {
		return
	}
	req, ok = s.bindOutboxV2(w, r, req)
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
		s.outboxV2Error(w, err)
		return
	}
	var slots []int
	sharded, multi := s.Outbox.(outbox.Shards)
	multi = multi && len(sharded.ShardIDs()) > 1
	if multi {
		slots = sharded.Slots(req.Shard)
	}
	owns := func(id string) (bool, error) {
		if !multi {
			return true, nil
		}
		slot, err := shard.SessionSlotOf(id)
		return err == nil && slices.Contains(slots, slot), err
	}
	response := &v2.RecoverOutboxResponse{}
	var scope lifecycle.Scope
	var err error
	switch {
	case s.Service == nil || s.Service.Store == nil || s.Service.Store.Log == nil || (owner != "" && s.Service.Index == nil):
		s.outboxError(w, errors.New("outbox recovery unavailable"))
		return
	case owner != "":
		response, err = s.recoverOutboxAccount(r, req, owner, owns)
	default:
		var inPartition bool
		inPartition, err = owns(sid)
		if err == nil {
			if inPartition {
				response, scope, err = s.recoverOutboxSession(r, req, sid)
				if errors.Is(err, service.ErrNotFound) {
					err = s.outboxAbsence(r, req.BusinessLine, sid)
				}
			} else {
				response.OutOfPartition = true
			}
		}
	}
	// 迁槽先换代再清源。点读取后的复验避免把清源造成的 404 当作业务删除。
	if _, epochErr := s.outboxHead(ctx, req); epochErr != nil {
		s.outboxV2Error(w, epochErr)
		return
	}
	// 世代复验可能阻塞，返回前以实际归属核验注销屏障。账户列表为空仍须
	// 走已知会话的逐条确认，单凭缺席不能作删除判断。
	if err == nil && owner != "" {
		var gone bool
		gone, err = lifecycle.EndUserDeleted(ctx, s.Service.Deletions, req.BusinessLine, owner)
		if gone {
			response = &v2.RecoverOutboxResponse{}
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
		case sid != "" && (errors.Is(err, errOutboxDeleted) || errors.Is(err, shard.ErrInvalidID)):
			writeJSON(w, http.StatusNotFound, errorResponse{Error: service.ErrNotFound.Error(), Code: codeNotFound, Reason: reasonOutboxSessionMissing})
		case errors.Is(err, service.ErrNotFound), errors.Is(err, shard.ErrInvalidID), errors.Is(err, service.ErrInvalid):
			s.fail(w, err)
		default:
			s.outboxV2Error(w, err)
		}
		return
	}
	s.writeOutboxV2(w, response)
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
	scope, err := service.SessionScope(ctx, s.Service.Store.Log, sid)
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

func (s *Server) recoverOutboxAccount(r *http.Request, req outbox.Request, owner string, owns func(string) (bool, error)) (*v2.RecoverOutboxResponse, error) {
	after, limit := r.URL.Query().Get("after_session"), min(req.Limit, 200)
	page, next, err := s.Service.Index.ListStable(r.Context(), req.BusinessLine, owner, after, limit)
	if err != nil {
		return nil, err
	}
	if len(page) > limit {
		return nil, errors.New("oversized outbox recovery index page")
	}
	response := &v2.RecoverOutboxResponse{NextSession: next}
	for _, session := range page {
		if session == nil || session.BusinessLine != req.BusinessLine || session.EndUser != owner || session.ID <= after {
			return nil, errors.New("inconsistent outbox recovery index")
		}
		inPartition, err := owns(session.ID)
		if err != nil {
			return nil, errors.New("invalid outbox recovery index identity")
		}
		if inPartition {
			response.SessionIds = append(response.SessionIds, session.ID)
		}
		after = session.ID
	}
	// 续读水位取分片过滤前的最后一项，即使本分片的结果页为空。
	if next != "" && (len(page) == 0 || next != after) {
		return nil, errors.New("inconsistent outbox recovery cursor")
	}
	// 创建先写索引再写日志。空日志不能进入补读集合，随后产生的信封仍可从固定水位续读。
	ids := response.SessionIds
	created, err := eventlog.Creations(r.Context(), s.Service.Store.Log, ids)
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

func (s *Server) recoverOutboxSession(r *http.Request, req outbox.Request, sid string) (*v2.RecoverOutboxResponse, lifecycle.Scope, error) {
	q := r.URL.Query()
	after, err := parseUint(q.Get("after_seq"))
	if err != nil {
		return nil, lifecycle.Scope{}, err
	}
	snapshot, err := parseUint(q.Get("snapshot_seq"))
	if err != nil {
		return nil, lifecycle.Scope{}, err
	}
	// 迁槽停写期间仍可恢复。复用快照读与删除校验，禁止该路径刷新快照。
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
	response := &v2.RecoverOutboxResponse{ThroughSeq: after, SnapshotSeq: snapshot}
	if after == snapshot {
		return response, st.LifecycleScope(), nil
	}
	limit := min(req.Limit, 256)
	if limit <= 0 {
		return nil, lifecycle.Scope{}, outbox.ErrInvalid
	}
	batch := limit
	if rem := snapshot - after; rem <= 256 && int(rem) < batch {
		batch = int(rem)
	}
	rows, err := eventlog.ReadPage(ctx, store.Log, sid, after, batch)
	if err != nil {
		return nil, lifecycle.Scope{}, err
	}
	if len(rows) != batch {
		// 删除与日志读取并发时重新走访问检查，只有确证的 404 才能判删。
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
	return response, st.LifecycleScope(), nil
}
