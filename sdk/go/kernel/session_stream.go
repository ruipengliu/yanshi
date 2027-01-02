package kernel

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// ErrTokenExpired asks the caller to reconnect with a refreshed token.
var ErrTokenExpired = errors.New("session stream token expired")

// ErrSessionDeleted indicates that the session is no longer accessible.
var ErrSessionDeleted = errors.New("streamed session deleted")

// StreamHandler receives callbacks serially on the caller's goroutine. Event
// is required. Ready, Delta and Cancelled are optional. A callback error ends
// the subscription without acknowledging the failing frame.
type StreamHandler struct {
	Ready     func()
	Event     func(*v1.Event) error
	Delta     func(*v1.LiveDelta) error
	Cancelled func(*v1.StreamCancelled) error
}

// StreamSession opens one gateway SSE stream and returns the sequence of the
// last successfully handled durable event, or after if none were handled.
// Visible sequences may have gaps. Pass the returned cursor on reconnect.
// Drafts and cancellation notices are transient. An unannounced stream close
// returns io.ErrUnexpectedEOF. Only LF and CRLF terminate a line. The entire
// frame, including separators, is limited to MaxBodyBytes.
func (c *Client) StreamSession(ctx context.Context, sessionID string, after uint64, h StreamHandler) (uint64, error) {
	if sessionID == "" || h.Event == nil {
		return after, ErrInvalidRequest
	}
	req, err := c.request(ctx, http.MethodGet, sessionPath(sessionID)+"/stream", nil)
	if err != nil {
		return after, err
	}
	req.Header.Set("Accept", "text/event-stream")
	if after != 0 {
		req.Header.Set("Last-Event-ID", strconv.FormatUint(after, 10))
	}
	resp, err := c.send(req, http.StatusOK)
	if err != nil {
		return after, err
	}
	defer func() { _ = resp.Body.Close() }()
	media, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || media != "text/event-stream" {
		return after, ErrInvalidResponse
	}
	if h.Ready != nil {
		h.Ready()
	}
	return readSessionStream(ctx, resp.Body, sessionID, after, h)
}

type streamFrame struct {
	kind string
	id   uint64
	data []byte
	size int
}

func readSessionStream(ctx context.Context, r io.Reader, sid string, last uint64, h StreamHandler) (uint64, error) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 4096), MaxBodyBytes+1)
	// Count newlines toward the frame byte budget. A trailing partial line left by a disconnect cannot act as a frame delimiter.
	sc.Split(func(data []byte, _ bool) (int, []byte, error) {
		if i := bytes.IndexByte(data, '\n'); i >= 0 {
			return i + 1, data[:i+1], nil
		}
		return 0, nil, nil
	})
	var frame streamFrame
	for sc.Scan() {
		if err := ctx.Err(); err != nil {
			return last, err
		}
		raw := sc.Bytes()
		frame.size += len(raw)
		if frame.size > MaxBodyBytes {
			return last, ErrInvalidResponse
		}
		line := bytes.TrimSuffix(raw[:len(raw)-1], []byte("\r"))
		if len(line) > 0 {
			if err := frame.add(line); err != nil {
				return last, err
			}
			continue
		}
		if frame.kind == "" && frame.id == 0 && frame.data == nil {
			frame.size = 0
			continue
		}
		if err := frame.deliver(sid, last, h); err != nil {
			return last, err
		}
		if frame.id != 0 {
			last = frame.id
		}
		frame = streamFrame{}
	}
	if err := ctx.Err(); err != nil {
		return last, err
	}
	if err := sc.Err(); err != nil {
		if errors.Is(err, bufio.ErrTooLong) {
			return last, ErrInvalidResponse
		}
		return last, &TransportError{cause: err}
	}
	return last, io.ErrUnexpectedEOF
}

func (f *streamFrame) add(line []byte) error {
	if line[0] == ':' {
		return nil
	}
	key, value, ok := bytes.Cut(line, []byte(":"))
	if !ok {
		return ErrInvalidResponse
	}
	value = bytes.TrimPrefix(value, []byte(" "))
	switch string(key) {
	case "id":
		id, err := strconv.ParseUint(string(value), 10, 64)
		if err != nil || id == 0 || f.id != 0 {
			return ErrInvalidResponse
		}
		f.id = id
	case "event":
		if f.kind != "" || len(value) == 0 {
			return ErrInvalidResponse
		}
		f.kind = string(value)
	case "data":
		f.data = append(f.data, value...)
		f.data = append(f.data, '\n')
	default:
		return ErrInvalidResponse
	}
	return nil
}

func (f *streamFrame) deliver(sid string, last uint64, h StreamHandler) error {
	if len(f.data) == 0 || (f.kind != "event" && f.id != 0) {
		return ErrInvalidResponse
	}
	switch f.kind {
	case "event":
		e := &v1.Event{}
		if f.id <= last || protojson.Unmarshal(f.data, e) != nil || e.GetSessionId() != sid || e.GetSeq() != f.id || e.GetPayload() == nil {
			return ErrInvalidResponse
		}
		return h.Event(e)
	case "delta":
		d := &v1.LiveDelta{}
		if protojson.Unmarshal(f.data, d) != nil || d.GetSessionId() != sid || d.GetExecId() == "" {
			return ErrInvalidResponse
		}
		if h.Delta != nil {
			return h.Delta(d)
		}
	case "stream_cancelled":
		m := &v1.StreamCancelled{}
		if protojson.Unmarshal(f.data, m) != nil || m.GetStreamId() == "" || m.GetCancelId() == "" {
			return ErrInvalidResponse
		}
		if h.Cancelled != nil {
			return h.Cancelled(m)
		}
	case "token_expired", "session_deleted":
		body := bytes.TrimSpace(f.data)
		if len(body) == 0 || body[0] != '{' || !json.Valid(body) {
			return ErrInvalidResponse
		}
		if f.kind == "token_expired" {
			return ErrTokenExpired
		}
		return ErrSessionDeleted
	default:
		return ErrInvalidResponse
	}
	return nil
}
