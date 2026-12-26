package reshard

import (
	"context"
	"fmt"
	"github.com/jackc/pgx/v5"
)

func checkEmpty(ctx context.Context, db interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, tables []tableMeta, slots []int) error {
	for _, t := range tables {
		var present bool
		if err := db.QueryRow(ctx, "SELECT EXISTS(SELECT FROM "+t.name+" WHERE "+t.filter()+")", slots).Scan(&present); err != nil {
			return err
		}
		if present {
			return fmt.Errorf("destination table %s contains data for selected slots", t.name)
		}
	}
	return nil
}
