package xinli

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"yanshi/internal/memory"
)

// 每周回顾（docs/design/captures-xinli.md §7）：归档按规则进行，不调用模型；xinli-week 的 Run 提议合并相似的项目、
// 交出本周觉察；本周有新交谈的项目由各自的 xinli-project 依据完整时间线重写现状。

// WeekAgent 是每周回顾的 Session 的 AgentDef。
const WeekAgent = "xinli-week"

const (
	// ArchiveAfter 是归档的期限：这么久没有新交谈、也没有未完成承诺的项目归档（§3）。
	ArchiveAfter = 30 * 24 * time.Hour
	// weekDays 是"本周"的天数：回顾看最近 7 天。
	weekDays = 7
)

// Week 是一次每周回顾交出的觉察（file_week）。
type Week struct {
	Session     string    `json:"session"`
	FiledAt     time.Time `json:"filed_at"`
	Habits      []Habit   `json:"habits"`
	Suggestions []string  `json:"suggestions"`
}

// Habit 是本周至少在两天出现过的沟通习惯。
type Habit struct {
	Habit   string   `json:"habit"`
	Days    []string `json:"days"`
	Example string   `json:"example"`
}

// Merge 是一条合并提议（propose_merge），进"待确认"，由用户确认（§4）。
type Merge struct {
	ID      string `json:"id"`
	Session string `json:"session"`
	Into    string `json:"into"`
	From    string `json:"from"`
	Reason  string `json:"reason"`
	// Status 是 pending、accepted 或 rejected。
	Status string `json:"status"`
}

func init() {
	tools = append(tools, weekTools...)
}

var weekTools = []struct {
	tool    *mcp.Tool
	handler func(c *call) string
}{
	{&mcp.Tool{Name: "week_overview", Description: "返回最近 7 天每天的总览、交谈的标题与归属，以及每天对用户沟通方式的觉察。",
		InputSchema: json.RawMessage(noArgs), Annotations: readOnly()},
		func(c *call) string {
			var b strings.Builder
			for _, d := range c.u.weekDays(c.x.now()) {
				fmt.Fprintf(&b, "%s：%s\n", d.Date, d.Headline)
				for _, e := range c.u.Exchanges {
					if e.Date == d.Date {
						fmt.Fprintf(&b, "  [%s] %s\n", c.u.where(&e), e.Title)
					}
				}
				list(&b, "  沟通习惯", d.Awareness.Habits)
				list(&b, "  建议", d.Awareness.Suggestions)
			}
			if b.Len() == 0 {
				return "最近 7 天没有整理过的内容"
			}
			return b.String()
		}},
	{&mcp.Tool{Name: "similar_projects", Description: "找出至多 5 对可能重复的项目（相似度从高到低），附各自的现状与最近几段交谈的标题，供判断是否合并。",
		InputSchema: json.RawMessage(noArgs), Annotations: readOnly()},
		func(c *call) string {
			type pair struct {
				a, b  *Project
				score float64
			}
			var active []*Project
			for i := range c.u.Projects {
				if c.u.Projects[i].Active() {
					active = append(active, &c.u.Projects[i])
				}
			}
			var pairs []pair
			for i := range active {
				for j := i + 1; j < len(active); j++ {
					a, b := active[i], active[j]
					pairs = append(pairs, pair{a, b, memory.TextSimilarity(a.Name+" "+a.Status, b.Name+" "+b.Status)})
				}
			}
			slices.SortStableFunc(pairs, func(x, y pair) int {
				switch {
				case x.score > y.score:
					return -1
				case x.score < y.score:
					return 1
				}
				return 0
			})
			if len(pairs) == 0 {
				return "没有可以比较的项目"
			}
			var b strings.Builder
			for i, p := range pairs[:min(5, len(pairs))] {
				fmt.Fprintf(&b, "第 %d 对：\n", i+1)
				for _, x := range []*Project{p.a, p.b} {
					b.WriteString("  " + c.u.projectLine(x))
					var titles []string
					for _, e := range c.u.Exchanges {
						if e.Project == x.ID {
							titles = append(titles, e.Date+" "+e.Title)
						}
					}
					if len(titles) > 3 {
						titles = titles[len(titles)-3:]
					}
					list(&b, "    最近的交谈", titles)
				}
			}
			return b.String()
		}},
	{&mcp.Tool{Name: "propose_merge", Description: "提议把项目 from 并入 into（两者指同一件事）。提议进业务线的\"待确认\"，由用户确认后才合并。",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"into":{"type":"string","description":"保留的项目 ID"},` +
			`"from":{"type":"string","description":"并入的项目 ID"},"reason":{"type":"string","description":"为什么是同一件事"}},"required":["into","from","reason"]}`)},
		func(c *call) string {
			var in struct{ Into, From, Reason string }
			_ = json.Unmarshal(c.args, &in)
			a, b := c.u.project(in.Into), c.u.project(in.From)
			switch {
			case a == nil || b == nil:
				return "没有这个项目：into 与 from 须是 similar_projects 给出的 ID"
			case a.ID == b.ID:
				return "into 与 from 不能是同一个项目"
			case !a.Active() || !b.Active():
				return "项目已归档或已合并"
			}
			// 同一会话中对同一对项目的提议只保留一条（重试、接管）。
			for _, m := range c.u.Merges {
				if m.Session == c.session && m.Status == "pending" && ((m.Into == a.ID && m.From == b.ID) || (m.Into == b.ID && m.From == a.ID)) {
					return "已经提议过合并 " + m.From + " 与 " + m.Into
				}
			}
			m := Merge{ID: fmt.Sprintf("M-%04d", len(c.u.Merges)+1), Session: c.session, Into: a.ID, From: b.ID, Reason: in.Reason, Status: "pending"}
			c.u.Merges = append(c.u.Merges, m)
			return fmt.Sprintf("已提议把 %s %s 并入 %s %s，等用户确认（%s）", b.ID, b.Name, a.ID, a.Name, m.ID)
		}},
	{&mcp.Tool{Name: "file_week", Description: "交出本周的觉察，每次回顾调用一次：habits 是本周至少在两天出现过的沟通习惯（days 写出现的日期，example 附一个例子），" +
		"suggestions 是建议。只出现一天的不算习惯。",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"habits":{"type":"array","items":{"type":"object","properties":{` +
			`"habit":{"type":"string"},"days":{"type":"array","items":{"type":"string"},"description":"出现的日期 YYYY-MM-DD，至少两天"},` +
			`"example":{"type":"string"}},"required":["habit","days"]}},"suggestions":{"type":"array","items":{"type":"string"}}},"required":["habits"]}`)},
		func(c *call) string {
			var in struct {
				Habits      []Habit
				Suggestions []string
			}
			_ = json.Unmarshal(c.args, &in)
			// 业务线按规则收下习惯：出现不到两个不同日期的不收（captures-xinli.md §7）。
			var kept []Habit
			var single []string
			for _, h := range in.Habits {
				if days := slices.Compact(slices.Sorted(slices.Values(h.Days))); len(days) >= 2 {
					kept = append(kept, h)
				} else {
					single = append(single, h.Habit)
				}
			}
			c.u.Weeks = slices.DeleteFunc(c.u.Weeks, func(w Week) bool { return w.Session == c.session })
			c.u.Weeks = append(c.u.Weeks, Week{Session: c.session, FiledAt: c.x.now(), Habits: kept, Suggestions: in.Suggestions})
			out := fmt.Sprintf("已收到本周的觉察（%d 个习惯）", len(kept))
			if len(single) > 0 {
				out += "；只出现一天的不算习惯，没有收录：" + strings.Join(single, "、")
			}
			return out
		}},
}

// weekDays 返回最近 7 天的每日整理（从旧到新）。
func (u *user) weekDays(now time.Time) []Day {
	from := now.AddDate(0, 0, -weekDays+1).Format(time.DateOnly)
	var out []Day
	for _, d := range u.sortedDays() {
		if d.Date >= from {
			out = append(out, d)
		}
	}
	return out
}

// lastActive 返回项目最近一段交谈的日期，没有交谈时为空。
func (u *user) lastActive(id string) string {
	last := ""
	for _, e := range u.Exchanges {
		if e.Project == id && e.Date > last {
			last = e.Date
		}
	}
	return last
}
