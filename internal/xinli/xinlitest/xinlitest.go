package xinlitest

import (
	"context"
	"errors"
	"sync"
	"testing"

	"yanshi/internal/xinli"
)

func Run(t *testing.T, factory func(*testing.T) xinli.Store) {
	ctx := context.Background()
	s := factory(t)
	k := xinli.Owner{BusinessLine: "bl", EndUser: "u"}
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			if err := s.Update(ctx, k, func(d *xinli.Data) error {
				d.NextC++
				return nil
			}); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	wantErr := errors.New("cancel update")
	if err := s.Update(ctx, k, func(d *xinli.Data) error { d.NextC = 999; return wantErr }); !errors.Is(err, wantErr) {
		t.Fatal(err)
	}
	d, err := s.Read(ctx, k)
	if err != nil || d.NextC != 20 {
		t.Fatalf("concurrent update or rollback lost data: %+v, %v", d, err)
	}
	d.NextC = 999
	other, err := s.Read(ctx, xinli.Owner{BusinessLine: "bl", EndUser: "other"})
	if err != nil || other.NextC != 0 {
		t.Fatalf("another user sees data: %+v, %v", other, err)
	}
	again, _ := s.Read(ctx, k)
	if again.NextC != 20 {
		t.Fatal("caller changed stored state through a read")
	}
	if err := s.Update(ctx, k, func(d *xinli.Data) error {
		d.Projects = []xinli.Project{{ID: "P-0001", Name: "办公室装修", Session: "project-session"}}
		d.Exchanges = []xinli.Exchange{{ID: "x1.0", Session: "day-session", Summary: "地板已定稿"}}
		d.WeekSessions["2026-10-19"] = "week-session"
		d.SessionDates["date-only"] = "2026-10-22"
		d.Receipts["call"] = xinli.Receipt{Session: "day-session", Text: "已收到"}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, sid := range []string{"project-session", "week-session", "day-session", "date-only"} {
		if err := s.DeleteSession(ctx, sid); err != nil {
			t.Fatal(err)
		}
	}
	d, err = s.Read(ctx, k)
	if err != nil || len(d.Exchanges) != 1 || d.Exchanges[0].Summary != "地板已定稿" || d.Projects[0].Session != "" || len(d.WeekSessions) != 0 || len(d.Receipts) != 0 || len(d.SessionDates) != 0 {
		t.Fatalf("session cleanup erased a summary or retained a binding: %+v, %v", d, err)
	}
	if err := s.DeleteEndUser(ctx, "bl", "u"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Read(ctx, k); !errors.Is(err, xinli.ErrDeleted) {
		t.Fatalf("deleted user still readable: %v", err)
	}
	if err := s.Update(ctx, k, func(*xinli.Data) error { t.Error("decision ran for deleted user"); return nil }); !errors.Is(err, xinli.ErrDeleted) {
		t.Fatalf("late write revived deleted user: %v", err)
	}
	if _, err := s.Read(ctx, xinli.Owner{BusinessLine: "other", EndUser: "u"}); err != nil {
		t.Fatalf("deletion crossed business lines: %v", err)
	}
}
