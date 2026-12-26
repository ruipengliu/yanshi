package pg_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

func TestDatabaseSlotContract(t *testing.T) {
	ctx := t.Context()
	pool, _ := pgtest.Fresh(t)
	for name, key := range pg.Tables {
		if key.Class == pg.Global || name == "outbox" {
			continue
		}
		var column string
		if err := pool.QueryRow(ctx, `SELECT convert_from(trim(trailing '\x00'::bytea FROM tgargs),'UTF8') FROM pg_trigger
            WHERE tgrelid=to_regclass($1) AND tgname='enforce_slot_owner' AND tgenabled='O' AND tgtype=31`, name).Scan(&column); err != nil || column != key.Column {
			t.Fatalf("incomplete slot guard on %s: got column %q, want %q (%v)", name, column, key.Column, err)
		}
	}
	const alphabet = "0123456789abcdefghijklmnopqrstuv"
	users := make([]string, shard.SlotCount)
	sessions := make([]string, shard.SlotCount)
	for i := range shard.SlotCount {
		users[i] = fmt.Sprintf("用户-%d", i)
		sessions[i] = fmt.Sprintf("ses_v1_0%c%c_000_a-B_1", alphabet[i/32], alphabet[i%32])
		if i%2 == 0 {
			sessions[i] = "sbx_" + sessions[i]
		}
	}
	rows, err := pool.Query(ctx, `SELECT k,s,yanshi_user_slot(k),yanshi_session_slot(s) FROM unnest($1::text[],$2::text[]) AS x(k,s)`, users, sessions)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var user, sid string
		var u, s int
		if err := rows.Scan(&user, &sid, &u, &s); err != nil {
			t.Fatal(err)
		}
		want, err := shard.SessionSlotOf(strings.TrimPrefix(sid, "sbx_"))
		if err != nil || s != want || u != shard.Hash(user) {
			t.Fatalf("slot mismatch for sample %d", n)
		}
		n++
	}
	if rows.Err() != nil || n != shard.SlotCount {
		t.Fatalf("checked %d slots: %v", n, rows.Err())
	}
}

func TestSlotFunctionRejectsInvalidIdentifiers(t *testing.T) {
	ctx := t.Context()
	pool, _ := pgtest.Fresh(t)
	invalid := []string{
		"", "ses_v1_000_000_", "ses_v1_000_000_a/b", "ses_v1_100_000_user",
		"ses_v1_000_100_user", "ses_v1_00w_000_user", "ses_v1_000_00Z_user",
		"sbx_sbx_ses_v1_000_000_user", "ses_v1_000_000_用戶", "ses_v1_000_000_valid\n",
	}
	var accepted int
	if err := pool.QueryRow(ctx, `SELECT count(yanshi_session_slot(id))
		FROM unnest($1::text[]) AS ids(id)`, invalid).Scan(&accepted); err != nil || accepted != 0 {
		t.Fatalf("accepted %d invalid session keys, err=%v", accepted, err)
	}
	var strict bool
	if err := pool.QueryRow(ctx, `SELECT yanshi_session_slot(NULL) IS NULL AND yanshi_user_slot(NULL) IS NULL`).Scan(&strict); err != nil || !strict {
		t.Fatalf("null keys must remain null, err=%v", err)
	}
}
