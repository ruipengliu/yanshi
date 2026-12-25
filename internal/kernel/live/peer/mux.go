package peer

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

const (
	muxUpgrade = "yanshi-live-mux/v1"
	muxOpSub   = "sub"
	muxOpUnsub = "unsub"
)

type muxCmd struct {
	Op        string `json:"op"`
	SubID     uint64 `json:"sub_id"`
	SessionID string `json:"session_id,omitempty"`
}

type muxMsg struct {
	SubID uint64     `json:"sub_id"`
	Delta live.Delta `json:"delta"`
}

func (h Handler) serveMux(w http.ResponseWriter, r *http.Request) {
	hj, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "upgrade unsupported", http.StatusNotImplemented)
		return
	}
	conn, brw, err := hj.Hijack()
	if err != nil {
		return
	}
	defer func() { _ = conn.Close() }()
	if _, err := brw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: " + muxUpgrade + "\r\n\r\n"); err != nil {
		return
	}
	if err := brw.Flush(); err != nil {
		return
	}

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	stopClose := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopClose()

	var writeMu sync.Mutex
	enc := json.NewEncoder(brw)
	send := func(msg muxMsg) bool {
		writeMu.Lock()
		defer writeMu.Unlock()
		if err := enc.Encode(msg); err != nil {
			cancel()
			return false
		}
		if err := brw.Flush(); err != nil {
			cancel()
			return false
		}
		return true
	}

	var mu sync.Mutex
	subs := map[uint64]context.CancelFunc{}
	var wg sync.WaitGroup
	defer func() {
		cancel()
		wg.Wait()
	}()

	wg.Go(func() {
		ping := time.NewTicker(pingInterval)
		defer ping.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ping.C:
				writeMu.Lock()
				_, err := brw.WriteString("\n")
				if err == nil {
					err = brw.Flush()
				}
				writeMu.Unlock()
				if err != nil {
					cancel()
					return
				}
			}
		}
	})

	sc := bufio.NewScanner(brw.Reader)
	sc.Buffer(make([]byte, 0, 16*1024), 256*1024)
	for sc.Scan() {
		if len(sc.Bytes()) == 0 {
			continue
		}
		var cmd muxCmd
		if err := json.Unmarshal(sc.Bytes(), &cmd); err != nil {
			return
		}
		switch cmd.Op {
		case muxOpSub:
			if cmd.SubID == 0 || cmd.SessionID == "" || strings.Contains(cmd.SessionID, "/") {
				continue
			}
			mu.Lock()
			if _, exists := subs[cmd.SubID]; exists {
				mu.Unlock()
				continue
			}
			subCtx, subCancel := context.WithCancel(ctx)
			subs[cmd.SubID] = subCancel
			mu.Unlock()
			deltas, unsub := h.Local.Subscribe(cmd.SessionID)
			subID, sid := cmd.SubID, cmd.SessionID
			wg.Go(func() {
				defer func() {
					unsub()
					mu.Lock()
					delete(subs, subID)
					mu.Unlock()
				}()
				for {
					select {
					case <-subCtx.Done():
						return
					case d, open := <-deltas:
						if !open {
							send(muxMsg{SubID: subID, Delta: live.Delta{SessionID: sid, Disconnected: true}})
							return
						}
						if !send(muxMsg{SubID: subID, Delta: d}) {
							return
						}
					}
				}
			})
		case muxOpUnsub:
			mu.Lock()
			stop := subs[cmd.SubID]
			delete(subs, cmd.SubID)
			mu.Unlock()
			if stop != nil {
				stop()
			}
		}
	}
}

type muxSession struct {
	id    string
	subID uint64
	subs  map[*live.Queue]struct{}
}

type muxConn struct {
	bus      *Bus
	endpoint string
	ctx      context.Context
	cancel   context.CancelFunc
	wake     chan struct{}

	mu        sync.Mutex
	nextID    uint64
	sessions  map[string]*muxSession
	bySubID   map[uint64]*muxSession
	connected bool
	pending   []muxCmd
}

func newMuxConn(b *Bus, endpoint string) *muxConn {
	ctx, cancel := context.WithCancel(context.Background())
	return &muxConn{
		bus:      b,
		endpoint: endpoint,
		ctx:      ctx,
		cancel:   cancel,
		wake:     make(chan struct{}, 1),
		sessions: map[string]*muxSession{},
		bySubID:  map[uint64]*muxSession{},
	}
}

func (mc *muxConn) signal() {
	select {
	case mc.wake <- struct{}{}:
	default:
	}
}

func (mc *muxConn) run() {
	for mc.ctx.Err() == nil {
		fallback, err := mc.streamOnce()
		if fallback {
			mc.bus.fallbackToLegacy(mc.endpoint, mc)
			return
		}
		if mc.ctx.Err() != nil {
			return
		}
		if err != nil && mc.bus.Logger != nil {
			mc.bus.Logger.Debug("live peer mux stream ended", "err_code", tracing.ErrorCode(err))
		}
		if !mc.bus.sleep(mc.ctx) {
			return
		}
	}
}

var errMuxUnsupported = errors.New("live peer mux unsupported")

func (mc *muxConn) streamOnce() (bool, error) {
	req, err := http.NewRequestWithContext(mc.ctx, http.MethodGet, strings.TrimRight(mc.endpoint, "/")+Path, nil) //nolint:gosec // G704: operator-configured internal peer URL
	if err != nil {
		return false, err
	}
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", muxUpgrade)
	if mc.bus.Token != "" {
		req.Header.Set(tokenHeader, mc.bus.Token)
	}
	client := mc.bus.Client
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req) //nolint:gosec // G704: operator-configured internal peer URL
	if err != nil {
		return false, err
	}
	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusNotImplemented {
		_ = resp.Body.Close()
		return true, errMuxUnsupported
	}
	if resp.StatusCode != http.StatusSwitchingProtocols || resp.Header.Get("Upgrade") != muxUpgrade {
		_ = resp.Body.Close()
		return false, fmt.Errorf("live peer mux %s: http %d", mc.endpoint, resp.StatusCode)
	}
	rwc, ok := resp.Body.(io.ReadWriteCloser)
	if !ok {
		_ = resp.Body.Close()
		return true, errMuxUnsupported
	}
	defer func() { _ = rwc.Close() }()

	connCtx, cancelConn := context.WithCancel(mc.ctx)
	defer cancelConn()
	stopClose := context.AfterFunc(connCtx, func() { _ = rwc.Close() })
	defer stopClose()

	mc.mu.Lock()
	clear(mc.bySubID)
	mc.pending = mc.pending[:0]
	mc.connected = true
	for _, ms := range mc.sessions {
		mc.bySubID[ms.subID] = ms
		mc.pending = append(mc.pending, muxCmd{Op: muxOpSub, SubID: ms.subID, SessionID: ms.id})
	}
	mc.mu.Unlock()
	mc.signal()

	metrics.LivePeerStreams.Inc()
	defer metrics.LivePeerStreams.Dec()

	var wg sync.WaitGroup
	wg.Go(func() {
		enc := json.NewEncoder(rwc)
		for {
			mc.mu.Lock()
			cmds := mc.pending
			mc.pending = nil
			mc.mu.Unlock()
			for _, cmd := range cmds {
				if err := enc.Encode(cmd); err != nil {
					cancelConn()
					return
				}
			}
			select {
			case <-connCtx.Done():
				return
			case <-mc.wake:
			}
		}
	})
	defer func() {
		cancelConn()
		wg.Wait()
		mc.mu.Lock()
		mc.connected = false
		clear(mc.bySubID)
		mc.pending = nil
		mc.mu.Unlock()
	}()

	sc := bufio.NewScanner(rwc)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for sc.Scan() {
		if len(sc.Bytes()) == 0 {
			continue
		}
		var msg muxMsg
		if err := json.Unmarshal(sc.Bytes(), &msg); err != nil {
			return false, err
		}
		var empty bool
		mc.mu.Lock()
		ms := mc.bySubID[msg.SubID]
		if ms != nil && msg.Delta.SessionID == ms.id {
			d := msg.Delta
			d.Source = mc.endpoint
			if d.Disconnected {
				delete(mc.bySubID, msg.SubID)
				if mc.sessions[ms.id] == ms {
					delete(mc.sessions, ms.id)
				}
				for sub := range ms.subs {
					sub.Close()
				}
				empty = len(mc.sessions) == 0
			} else {
				for sub := range ms.subs {
					sub.Offer(d)
				}
			}
		}
		mc.mu.Unlock()
		if empty {
			mc.bus.closeEmptyMux(mc.endpoint, mc)
			return false, nil
		}
	}
	return false, sc.Err()
}

func (b *Bus) attachMux(endpoint, sessionID string, out *live.Queue) func() {
	b.mu.Lock()
	if b.legacy[endpoint] {
		b.mu.Unlock()
		return b.attachLegacy(endpoint, sessionID, out)
	}
	if b.muxes == nil {
		b.muxes = map[string]*muxConn{}
	}
	mc := b.muxes[endpoint]
	if mc == nil {
		mc = newMuxConn(b, endpoint)
		b.muxes[endpoint] = mc
		go mc.run()
	}
	mc.mu.Lock()
	ms := mc.sessions[sessionID]
	if ms == nil {
		mc.nextID++
		ms = &muxSession{id: sessionID, subID: mc.nextID, subs: map[*live.Queue]struct{}{}}
		mc.sessions[sessionID] = ms
		if mc.connected {
			mc.bySubID[ms.subID] = ms
			mc.pending = append(mc.pending, muxCmd{Op: muxOpSub, SubID: ms.subID, SessionID: sessionID})
			mc.signal()
		}
	}
	ms.subs[out] = struct{}{}
	mc.mu.Unlock()
	b.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			b.mu.Lock()
			if b.muxes[endpoint] != mc {
				// 若已回退到旧连接，取消由 legacy puller 管理。
				b.detachLegacy(endpoint, sessionID, out)
				b.mu.Unlock()
				return
			}
			mc.mu.Lock()
			if cur := mc.sessions[sessionID]; cur == ms {
				delete(ms.subs, out)
				if len(ms.subs) == 0 {
					delete(mc.sessions, sessionID)
					if mc.connected {
						delete(mc.bySubID, ms.subID)
						mc.pending = append(mc.pending, muxCmd{Op: muxOpUnsub, SubID: ms.subID})
						mc.signal()
					}
				}
			}
			empty := len(mc.sessions) == 0
			mc.mu.Unlock()
			if empty {
				delete(b.muxes, endpoint)
				mc.cancel()
			}
			b.mu.Unlock()
		})
	}
}

func (b *Bus) closeEmptyMux(endpoint string, mc *muxConn) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.muxes[endpoint] != mc {
		return
	}
	mc.mu.Lock()
	empty := len(mc.sessions) == 0
	mc.mu.Unlock()
	if empty {
		delete(b.muxes, endpoint)
		mc.cancel()
	}
}

func (b *Bus) fallbackToLegacy(endpoint string, mc *muxConn) {
	type carry struct {
		sid  string
		subs []*live.Queue
	}
	b.mu.Lock()
	if b.legacy == nil {
		b.legacy = map[string]bool{}
	}
	b.legacy[endpoint] = true
	if b.muxes[endpoint] == mc {
		delete(b.muxes, endpoint)
	}
	mc.mu.Lock()
	var carried []carry
	for sid, ms := range mc.sessions {
		subs := make([]*live.Queue, 0, len(ms.subs))
		for q := range ms.subs {
			subs = append(subs, q)
		}
		carried = append(carried, carry{sid: sid, subs: subs})
	}
	clear(mc.sessions)
	clear(mc.bySubID)
	mc.mu.Unlock()
	mc.cancel()
	b.mu.Unlock()

	for _, c := range carried {
		for _, q := range c.subs {
			b.attachLegacy(endpoint, c.sid, q)
		}
	}
}
