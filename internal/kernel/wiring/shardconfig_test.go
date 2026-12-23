package wiring_test

import (
	"strings"
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
)

const newCellConfig = `{
 "version":"new-cell-v1",
 "table":{"shards":[0,7],"ranges":[{"first":0,"last":511,"shard":0},{"first":512,"last":1023,"shard":7}]},
 "databases":[{"id":0,"sql_dsn":"postgres://host/db0","direct_dsn":"postgres://host/db0"},{"id":7,"sql_dsn":"postgres://host/db7","direct_dsn":"postgres://host/db7"}]
}`

func TestShardDeploymentConfig(t *testing.T) {
	c, l, err := wiring.ParseShardConfig([]byte(newCellConfig))
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Databases) != 2 || l.Shards()[1] != 7 {
		t.Fatal("stable shard IDs treated as array indexes")
	}
	_, digest := l.Identity()
	for _, change := range []struct{ name, from, to string }{
		{"missing version", `"version":"new-cell-v1",`, ``},
		// 旧的兼容清单已删除（ADR-0051），残留的字段报错而不是被忽略。
		{"compatibility", `"databases":`, `"compatibility":{"version":"x","legacy_data_in_shard0":true,"entries":[]},"databases":`},
		{"same database", `"id":7,"sql_dsn":"postgres://host/db7","direct_dsn":"postgres://host/db7"`, `"id":7,"sql_dsn":"postgres://host/db0","direct_dsn":"postgres://host/db0"`},
		{"direct missing", `"direct_dsn":"postgres://host/db7"`, `"direct_dsn":""`},
		{"unknown shard", `"id":7`, `"id":8`},
		{"duplicate shard", `"id":7`, `"id":0`},
		{"missing id", `"id":7,`, ``},
		{"unknown field", `"databases":`, `"other":0,"databases":`},
		{"missing control shard", `"shard":0`, `"shard":null`},
		{"missing range start", `"first":0,`, ``},
		{"case duplicate id", `"id":7`, `"id":0,"ID":7`},
		{"case duplicate version", `"version":`, `"Version":"old","version":`},
		{"case duplicate dsn", `"sql_dsn":`, `"SQL_DSN":"other","sql_dsn":`},
		{"delimiter alias", `"sql_dsn":`, `"sqldsn":`},
		{"duplicate field", `"id":7`, `"id":7,"id":7`},
	} {
		t.Run(change.name, func(t *testing.T) {
			if _, _, err := wiring.ParseShardConfig([]byte(strings.Replace(newCellConfig, change.from, change.to, 1))); err == nil {
				t.Fatal("invalid configuration accepted")
			}
		})
	}
	if _, _, err := wiring.ParseShardConfig([]byte(newCellConfig + ` {}`)); err == nil {
		t.Fatal("trailing JSON accepted")
	}
	_, updated, err := wiring.ParseShardConfig([]byte(strings.ReplaceAll(newCellConfig, "postgres://host/", "postgres://another-host/")))
	if err != nil {
		t.Fatal(err)
	}
	_, otherDigest := updated.Identity()
	if digest != otherDigest {
		t.Fatal("DSNs leaked into route identity")
	}
	single := strings.Replace(newCellConfig, `"first":512,"last":1023,"shard":7`, `"first":512,"last":1023,"shard":0`, 1)
	if _, _, err := wiring.ParseShardConfig([]byte(single)); err != nil {
		t.Fatalf("all slots in shard 0: %v", err)
	}
}
