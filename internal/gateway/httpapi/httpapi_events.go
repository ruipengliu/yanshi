package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/feed"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

const sseWriteTimeout = 15 * time.Second

var pj = protojson.MarshalOptions{}

func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	id := r.PathValue("id")
	st, ok := s.session(w, r)
	if !ok {
		return
	}
	view := r.URL.Query().Get("event_view")
	audit := view == "audit.v1"
	if view != "" && !audit {
		s.fail(w, service.ErrInvalid)
		return
	}
	if audit && !principal(r).Service() && !principal(r).Unrestricted {
		s.fail(w, errForbidden)
		return
	}
	through := st.Seq
	project := feed.Public
	if audit {
		project = feed.Audit
		if raw := r.URL.Query().Get("audit_through"); raw != "" {
			n, err := parseUint(raw)
			if err != nil || n == 0 || n > st.Seq {
				s.fail(w, service.ErrInvalid)
				return
			}
			through = n
		}
	}
	excludeSuperseded := false
	switch r.URL.Query().Get("exclude_superseded") {
	case "", "false", "0":
	case "true", "1":
		excludeSuperseded = true
	default:
		s.fail(w, fmt.Errorf("%w: invalid exclude_superseded", service.ErrInvalid))
		return
	}
	after, err := parseUint(r.URL.Query().Get("after"))
	if err != nil {
		s.fail(w, err)
		return
	}
	if audit && (excludeSuperseded || after > through) {
		s.fail(w, service.ErrInvalid)
		return
	}
	limit, err := parseUint(r.URL.Query().Get("limit"))
	if err != nil {
		s.fail(w, err)
		return
	}
	// 按可见事件分页，固定在鉴权时已加载的日志头。内部事件过多时允许返回空页和续读位置。
	const maxPage = 256
	const maxScan = 4096
	const maxPageBytes = 8 << 20
	if limit == 0 || limit > maxPage {
		limit = maxPage
	}
	res := &v1.ListEventsResponse{}
	cursor := after
	used := 0
	end := through
	if after < end && end-after > maxScan {
		end = after + maxScan
	}
page:
	for cursor < end {
		// 被隐藏的事件不占公开页大小。单次多读一批，避免小 limit 下逐条查询。
		batchSize := int(min(end-cursor, maxPage))
		events, err := s.Service.Store.ReadHistoryPage(r.Context(), id, cursor, batchSize)
		if err != nil {
			s.fail(w, err)
			return
		}
		if len(events) == 0 {
			s.fail(w, errors.New("incomplete event page"))
			return
		}
		for _, e := range events {
			if !excludeSuperseded || !st.EventSuperseded(e) {
				if pub := project(e); pub != nil {
					b, err := pj.Marshal(pub)
					if err != nil {
						s.fail(w, err)
						return
					}
					// 单个大事件仍能单独前进。超出本页的事件不推进游标。
					if used+len(b) > maxPageBytes && len(res.Events) > 0 {
						break page
					}
					res.Events = append(res.Events, pub)
					used += len(b)
				}
			}
			cursor = e.GetSeq()
			if uint64(len(res.Events)) == limit {
				break page
			}
		}
	}
	if cursor > after && cursor < through {
		res.NextAfter = cursor
	}
	if audit {
		res.AuditThrough = through
	} else if len(st.SupersededExecs) > 0 {
		res.SupersededExecs = slices.Sorted(maps.Keys(st.SupersededExecs))
	}
	if gone, err := lifecycle.Blocked(r.Context(), s.Service.Deletions, session.LifecycleScope(st)); err != nil {
		s.fail(w, err)
		return
	} else if gone {
		s.fail(w, service.ErrNotFound)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) stream(w http.ResponseWriter, r *http.Request) {
	st, ok := s.session(w, r)
	if !ok {
		return
	}
	query := r.URL.Query()
	view := query.Get("event_view")
	if view != "" && view != "interactions.v1" {
		s.fail(w, fmt.Errorf("%w: unknown event_view", service.ErrInvalid))
		return
	}
	cursor := query.Get("after")
	if h := r.Header.Get("Last-Event-ID"); h != "" {
		cursor = h
	}
	after, err := parseUint(cursor)
	if err != nil {
		s.fail(w, err)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		s.fail(w, errors.New("streaming unsupported"))
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)

	ctx, streamCancel := context.WithCancel(r.Context())
	defer streamCancel()
	untrack := s.trackStream(principal(r).BusinessLine, streamCancel)
	defer untrack()
	// 令牌到期时断开，客户端带新令牌与 Last-Event-ID 重连。
	if exp := principal(r).Expires; !exp.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, exp)
		defer cancel()
	}
	src := feed.Source{Log: s.Service.Store.History(), Live: s.Live, Deletions: s.Service.Deletions, Clock: s.Service.Store.Clock, Hub: s.Feeds}
	if s.Service.Policy != nil {
		src.WatchAuthority = s.Service.Policy.WatchAuthority
	}
	sink := sseSink{w: w, f: flusher, rc: http.NewResponseController(w), writeTimeout: sseWriteTimeout}
	if view == "interactions.v1" {
		err = src.StreamInteractions(ctx, st, after, sink)
	} else {
		err = src.Stream(ctx, st, after, sink)
	}
	switch {
	case errors.Is(err, feed.ErrDeleted):
		sink.setWriteDeadline()
		_, _ = fmt.Fprint(w, "event: session_deleted\ndata: {}\n\n")
		sink.setWriteDeadline()
		flusher.Flush()
	case errors.Is(err, context.DeadlineExceeded) && r.Context().Err() == nil:
		sink.setWriteDeadline()
		_, _ = fmt.Fprint(w, "event: token_expired\ndata: {}\n\n")
		sink.setWriteDeadline()
		flusher.Flush()
	}
}

// sseSink 把事件流写成 SSE：已提交事件带 id（seq），供 Last-Event-ID 续传。
type sseSink struct {
	w            io.Writer
	f            http.Flusher
	rc           *http.ResponseController
	writeTimeout time.Duration
}

func (k sseSink) setWriteDeadline() {
	if k.rc == nil || k.writeTimeout <= 0 {
		return
	}
	// 每次写出前刷新截止时间，避免零窗口/停滞客户端永久阻塞写入协程。
	_ = k.rc.SetWriteDeadline(time.Now().Add(k.writeTimeout))
}

func (k sseSink) Event(e *v1.Event) error {
	b, err := pj.Marshal(e)
	if err != nil {
		return err
	}
	k.setWriteDeadline()
	_, err = fmt.Fprintf(k.w, "id: %d\nevent: event\ndata: %s\n\n", e.GetSeq(), b)
	return err
}

func (k sseSink) Delta(d live.Delta) error {
	if cancelled := d.Cancellation(); cancelled != nil {
		b, err := pj.Marshal(cancelled)
		if err != nil {
			return err
		}
		k.setWriteDeadline()
		_, err = fmt.Fprintf(k.w, "event: stream_cancelled\ndata: %s\n\n", b)
		return err
	}
	b, err := json.Marshal(d)
	if err != nil {
		return err
	}
	k.setWriteDeadline()
	_, err = fmt.Fprintf(k.w, "event: delta\ndata: %s\n\n", b)
	return err
}

func (k sseSink) Ping() error {
	k.setWriteDeadline()
	_, err := fmt.Fprint(k.w, ": ping\n\n")
	return err
}

func (k sseSink) Flush() error {
	k.setWriteDeadline()
	k.f.Flush()
	return nil
}
