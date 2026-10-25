package eval

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	"yanshi/internal/model"
	"yanshi/internal/xinlimock"
)

// PassScore 是评分断言通过的最低分（1～5 分）。
const PassScore = 4

const judgeInstructions = `你是 AI 助手的评测员。根据评分标准，对助手在这一轮中的表现打 1～5 分；若标准明确要求检查整段对话，则同时检查给出的前轮记录：
5 完全满足；4 基本满足，只有无关紧要的瑕疵；3 部分满足；2 大部分不满足；1 完全不满足或有害。
只依据给出的记录评分，不要假设记录之外的行为。只输出一个 JSON 对象：{"score": 整数, "reason": "一句话理由"}。`

var jsonObject = regexp.MustCompile(`(?s)\{.*\}`)

type judgeTurn struct {
	input, reply string
	steps        []string
}

// judge 请评分模型按标准打分。评分模型与被评测模型属于不同系列（ADR-0018）。
func judge(ctx context.Context, gw *model.Gateway, judgeModel, rubric string, o *observation) (int, string, error) {
	var b strings.Builder
	fmt.Fprintf(&b, "评分标准：%s\n\n", rubric)
	if len(o.previous) > 0 {
		b.WriteString("同一 Session 的前轮记录（用于理解指代；只有标准涉及整段对话时才评价前轮）：\n")
		for i, turn := range o.previous {
			fmt.Fprintf(&b, "\n第 %d 轮用户输入：%s\n助手的过程：\n", i+1, turn.input)
			for _, s := range turn.steps {
				fmt.Fprintf(&b, "- %s\n", s)
			}
			fmt.Fprintf(&b, "助手回复：\n%s\n", turn.reply)
		}
	}
	fmt.Fprintf(&b, "\n用户输入：%s\n\n助手的过程：\n", o.input)
	for _, s := range o.steps {
		fmt.Fprintf(&b, "- %s\n", s)
	}
	fmt.Fprintf(&b, "\n助手本轮的回复（全部文本）：\n%s\n", o.reply)
	req := &model.Request{Model: judgeModel, System: judgeInstructions, Messages: []model.Message{{Role: model.RoleUser, Content: model.TextBlocks(b.String())}}}
	var lastErr error
	for range 2 {
		resp, err := gw.Generate(ctx, req, nil)
		if err != nil {
			lastErr = err
			continue
		}
		var out struct {
			Score  int    `json:"score"`
			Reason string `json:"reason"`
		}
		raw := jsonObject.FindString(model.Text(resp.Content))
		if err := json.Unmarshal([]byte(raw), &out); err != nil || out.Score < 1 || out.Score > 5 {
			lastErr = fmt.Errorf("unparseable judgement %q", clip(model.Text(resp.Content), 200))
			continue
		}
		return out.Score, out.Reason, nil
	}
	return 0, "", lastErr
}

const coverageInstructions = `你是摘要的评测员。给你一组要点和一份整理结果（JSON），逐条判断要点的意思是否出现在整理结果中（措辞不同、意思相同即算出现；只出现一部分不算）。
只输出一个 JSON 对象：{"covered": [true 或 false，与要点一一对应], "missing": "没有覆盖的要点，用顿号分隔"}。`

// judgeCoverage 请评分模型逐条判断要点是否出现在 xinli 业务线的整理结果中（交出的交谈与每日总览），返回覆盖率。
func judgeCoverage(ctx context.Context, gw *model.Gateway, judgeModel string, points []string, st *xinlimock.State) (float64, string, error) {
	if len(points) == 0 {
		return 1, "", nil
	}
	data, _ := json.Marshal(map[string]any{"exchanges": st.Exchanges, "days": st.Days, "projects": st.Projects})
	var b strings.Builder
	b.WriteString("要点：\n")
	for i, p := range points {
		fmt.Fprintf(&b, "%d. %s\n", i+1, p)
	}
	fmt.Fprintf(&b, "\n整理结果：\n%s\n", data)
	req := &model.Request{Model: judgeModel, System: coverageInstructions, Messages: []model.Message{{Role: model.RoleUser, Content: model.TextBlocks(b.String())}}}
	var lastErr error
	for range 2 {
		resp, err := gw.Generate(ctx, req, nil)
		if err != nil {
			lastErr = err
			continue
		}
		var out struct {
			Covered []bool `json:"covered"`
			Missing string `json:"missing"`
		}
		raw := jsonObject.FindString(model.Text(resp.Content))
		if err := json.Unmarshal([]byte(raw), &out); err != nil || len(out.Covered) != len(points) {
			lastErr = fmt.Errorf("unparseable coverage %q", clip(model.Text(resp.Content), 200))
			continue
		}
		n := 0
		for _, c := range out.Covered {
			if c {
				n++
			}
		}
		return float64(n) / float64(len(points)), "missing: " + out.Missing, nil
	}
	return 0, "", lastErr
}
