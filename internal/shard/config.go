package shard

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"fmt"
	"sort"
)

// ParseDeployment 把版本标签与槽位表作为一个原子部署版本载入；不打开数据库。
func ParseDeployment(data []byte) (Locator, error) {
	var c struct {
		Version string `json:"version"`
		Table   Config `json:"table"`
	}
	if err := DecodeConfig(data, &c); err != nil {
		return Locator{}, err
	}
	t, err := NewTable(c.Table)
	if err != nil {
		return Locator{}, err
	}
	return NewLocator(t, c.Version)
}

func (l Locator) digest() string {
	shards := make([]int, 0, len(l.table.known))
	for id := range l.table.known {
		shards = append(shards, id)
	}
	sort.Ints(shards)
	b, _ := json.Marshal(struct {
		Version string
		Slots   [SlotCount]int
		Shards  []int
	}{l.version, l.table.slots, shards})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// DecodeConfig 拒绝重复键、未知键和尾随数据。保留旧配置的大小写兼容性，
// 但相同字段的不同拼写也算重复，且不能省略 sql_dsn 等字段的下划线。
func DecodeConfig(data []byte, dest any) error {
	return jsonv2.Unmarshal(data, dest, jsonv2.RejectUnknownMembers(true),
		jsonv2.MatchCaseInsensitiveNames(true), json.MatchCaseSensitiveDelimiter(true))
}

// UnmarshalJSON 要求显式声明每个路由数字。控制库和首槽都是 0，不能从缺失字段或 null 推断。
func (c *Config) UnmarshalJSON(data []byte) error {
	var raw struct {
		Shards []*int `json:"shards"`
		Ranges []struct {
			First *int `json:"first"`
			Last  *int `json:"last"`
			Shard *int `json:"shard"`
		} `json:"ranges"`
	}
	if err := DecodeConfig(data, &raw); err != nil {
		return err
	}
	next := Config{Shards: make([]int, len(raw.Shards)), Ranges: make([]Range, len(raw.Ranges))}
	for i, id := range raw.Shards {
		if id == nil {
			return fmt.Errorf("shard: missing shard id at index %d", i)
		}
		next.Shards[i] = *id
	}
	for i, r := range raw.Ranges {
		if r.First == nil || r.Last == nil || r.Shard == nil {
			return fmt.Errorf("shard: range %d requires first, last and shard", i)
		}
		next.Ranges[i] = Range{First: *r.First, Last: *r.Last, Shard: *r.Shard}
	}
	*c = next
	return nil
}
