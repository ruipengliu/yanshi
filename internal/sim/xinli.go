package sim

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"yanshi/internal/lifecycle"
	"yanshi/internal/xinli"
)

var errXinliReplyLost = errors.New("simulated xinli response loss")

type flakyXinli struct {
	xinli.Store
	w *World
}

func (s flakyXinli) Update(ctx context.Context, o xinli.Owner, decide func(*xinli.Data) error) error {
	if !s.w.faults || !s.w.chance(.2) {
		return s.Store.Update(ctx, o, decide)
	}
	if s.w.chance(.5) {
		s.w.Stats.XinliFaultsBefore++
		return errXinliReplyLost
	}
	if err := s.Store.Update(ctx, o, decide); err != nil {
		return err
	}
	s.w.Stats.XinliFaultsAfter++
	return errXinliReplyLost
}

func (w *World) xinliStep() error {
	ctx := context.Background()
	i := w.rng.IntN(len(w.sessions))
	sid, eu := w.sessions[i], w.users[i]
	if len(w.deleted) > 0 && w.chance(.1) {
		sid = w.deleted[w.rng.IntN(len(w.deleted))]
	}
	n := w.rng.IntN(5)
	args := json.RawMessage(fmt.Sprintf(`{"exchange":"x%d.0","title":"项目%d","summary":"按原计划继续","project":{"match":"new","name":"项目%d"}}`, n, n, n))
	req := xinli.Request{Owner: xinli.Owner{BusinessLine: "bl", EndUser: eu}, SessionID: sid, CallID: fmt.Sprintf("xinli_%s_%d", sid, n), Tool: "file_exchange", Arguments: args}
	w.Stats.XinliCalls++
	first, err := w.core.Xinli.Invoke(ctx, req)
	deleted, derr := lifecycle.Deleted(ctx, w.deletions, sid)
	if derr != nil {
		return derr
	}
	if deleted {
		if err == nil {
			return errors.New("xinli accepted a write from a deleted session")
		}
		return nil
	}
	if w.chance(.3) {
		// 与进程重启一样重建业务对象，底下仍是同一个存储。
		w.Stats.XinliRestarts++
		x := xinli.New(w.core.Stores.Xinli)
		x.Now = w.clock.Now
		x.Deletions = w.deletions
		w.core.Xinli = x
	}
	again, rerr := w.core.Xinli.Invoke(ctx, req)
	if err == nil && rerr == nil {
		w.Stats.XinliReplays++
		if first != again {
			return errors.New("xinli replay changed committed result")
		}
	}
	if err != nil && !errors.Is(err, errXinliReplyLost) && !errors.Is(err, xinli.ErrDeleted) {
		return err
	}
	if rerr != nil && !errors.Is(rerr, errXinliReplyLost) && !errors.Is(rerr, xinli.ErrDeleted) {
		return rerr
	}
	d, err := w.core.Stores.Xinli.Read(ctx, req.Owner)
	if errors.Is(err, xinli.ErrDeleted) {
		return nil
	}
	if err != nil {
		return err
	}
	if w.chance(.2) {
		date := d.SessionDates[sid]
		if date == "" {
			date = w.clock.Now().Format(time.DateOnly)
		}
		if err := w.core.Xinli.RegisterDay(ctx, "bl", eu, sid, date); err != nil && !errors.Is(err, errXinliReplyLost) {
			return err
		}
	}
	if len(d.Projects) > 0 && w.chance(.3) {
		if err := w.core.Xinli.Bind(ctx, "bl", eu, d.Projects[0].ID, sid); err != nil && !errors.Is(err, errXinliReplyLost) {
			return err
		}
	}
	return nil
}

func (w *World) fingerprintXinli(h io.Writer) {
	for _, eu := range slices.Concat(w.users, w.deletedUsers) {
		d, err := w.core.Stores.Xinli.Read(context.Background(), xinli.Owner{BusinessLine: "bl", EndUser: eu})
		if err != nil {
			fmt.Fprintf(h, "xinli:%s:%v;", eu, err)
			continue
		}
		b, _ := json.Marshal(d)
		fmt.Fprintf(h, "xinli:%s:%s;", eu, b)
	}
}

func (w *World) checkXinli() error {
	ctx := context.Background()
	for _, eu := range w.deletedUsers {
		if _, err := w.core.Stores.Xinli.Read(ctx, xinli.Owner{BusinessLine: "bl", EndUser: eu}); !errors.Is(err, xinli.ErrDeleted) {
			return errors.New("deleted end user retained xinli business data")
		}
	}
	for _, eu := range w.users {
		d, err := w.core.Stores.Xinli.Read(ctx, xinli.Owner{BusinessLine: "bl", EndUser: eu})
		if err != nil {
			return err
		}
		for _, sid := range w.deleted {
			if _, ok := d.SessionDates[sid]; ok {
				return errors.New("deleted session retained xinli daily date")
			}
			for _, bound := range d.WeekSessions {
				if bound == sid {
					return errors.New("deleted session retained xinli weekly binding")
				}
			}
			for _, p := range d.Projects {
				if p.Session == sid {
					return errors.New("deleted session retained xinli project binding")
				}
			}
			for _, r := range d.Receipts {
				if r.Session == sid {
					return errors.New("deleted session retained xinli call receipt")
				}
			}
		}
	}
	return nil
}
