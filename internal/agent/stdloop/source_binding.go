package stdloop

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"unicode"

	"golang.org/x/text/unicode/norm"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/memory"
	"yanshi/internal/capability/capname"
	"yanshi/internal/model"
	"yanshi/internal/runtime/decisionstep"
)

var (
	emailRE  = regexp.MustCompile(`[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}`)
	urlRE    = regexp.MustCompile(`https?://\S+`)
	digitsRE = regexp.MustCompile(`\p{Nd}[\p{Nd} \-]{5,}\p{Nd}`)
)

// grounded 先用 NFKC 对齐全角字符与分解、组合形式，防止字形绕过地址识别，也避免同一事实因编码形式不同而误报。
// 检索候选时仍核对邮箱、链接和号码，且 content 的字符二元组至少一半出现在用户输入中
// （允许"我对花生过敏"→"用户对花生过敏"这样的改写）。标识须单独核对，避免普通文字的覆盖掩盖未说过的地址或号码；
// 没有可比较的二元组不能证明有依据，不作为候选。
func grounded(content, user string) bool {
	content = norm.NFKC.String(content)
	user = norm.NFKC.String(user)
	compact := func(s string) string { return strings.NewReplacer(" ", "", "-", "").Replace(s) }
	for _, re := range []*regexp.Regexp{emailRE, urlRE} {
		for _, id := range re.FindAllString(content, -1) {
			if !strings.Contains(user, id) {
				return false
			}
		}
	}
	for _, id := range digitsRE.FindAllString(content, -1) {
		if !strings.Contains(compact(user), compact(id)) {
			return false
		}
	}
	grams := bigrams(content)
	if len(grams) == 0 {
		return false
	}
	have := bigrams(user)
	hit := 0
	for g := range grams {
		if have[g] {
			hit++
		}
	}
	return 2*hit >= len(grams)
}

// bigrams 收录所有 Unicode 字母、附加符号与数字，避免外语或汉字扩展区落入识别盲区。
// 保留附加符号以免抹掉文字差异；其余字符忽略，继续跨标点、空白拼接，沿用既有覆盖语义。
func bigrams(s string) map[string]bool {
	var rs []rune
	for _, r := range strings.ToLower(s) {
		if unicode.IsLetter(r) || unicode.IsMark(r) || unicode.IsNumber(r) {
			rs = append(rs, r)
		}
	}
	out := map[string]bool{}
	for i := 0; i+1 < len(rs); i++ {
		out[string(rs[i:i+2])] = true
	}
	return out
}

func sourceTexts(step decisionstep.Step) []decisionstep.SourceText {
	if step.SourceRunID == "" {
		return nil
	}
	var out []decisionstep.SourceText
	floor, ceiling := step.Compaction.GetThroughSeq(), step.Request.GetFactsThrough()
	for _, source := range step.SourceTexts {
		if source.EventSeq > floor && source.EventSeq <= ceiling {
			out = append(out, source)
		}
	}
	for _, e := range step.Request.GetNewFacts() {
		if e.GetSeq() > floor && e.GetSeq() <= ceiling {
			texts, _ := decisionstep.DirectSourceText(e, step.SourceRunID, step.DelegatedInputID)
			out = append(out, texts...)
		}
	}
	return out
}

// bindSourceWrites 只向 L0 提出候选。模型参数原样保留，改写后的命令使用整块原文。
func bindSourceWrites(step decisionstep.Step, response *model.Response) {
	var sources []decisionstep.SourceText
	for i, call := range response.ToolCalls {
		if call.GetCapability() != capname.MemorySaveCapability {
			continue
		}
		// 绑定只能来自本轮可核验的输入，不能沿用提供商返回的候选。
		if call.SourceBinding != nil || call.SourceBoundArgumentsJson != "" {
			call = proto.CloneOf(call)
			call.SourceBinding, call.SourceBoundArgumentsJson = nil, ""
			response.ToolCalls[i] = call
		}
		original, ok := decisionstep.ParseSourceWriteParams([]byte(call.GetArgumentsJson()))
		if !ok {
			continue
		}
		if sources == nil {
			sources = sourceTexts(step)
		}
		var pick decisionstep.SourceText
		for _, source := range sources {
			// 绑定会保存整块原文。混合输入中的安全偏好仍可按普通命令独立审核。
			if memory.SensitiveNumber(source.Text) {
				continue
			}
			if source.Text != original.Content && !grounded(original.Content, source.Text) {
				continue
			}
			if pick.EventSeq != 0 {
				pick = decisionstep.SourceText{}
				break
			}
			pick = source
		}
		if pick.EventSeq == 0 {
			continue
		}
		final, _ := json.Marshal(decisionstep.SourceWriteParams{Category: original.Category, Content: pick.Text})
		bound := proto.CloneOf(call)
		bound.SourceBinding = &v1.SourceBinding{EventSeq: pick.EventSeq, Selector: pick.Selector,
			SourceSha256: fmt.Sprintf("%x", sha256.Sum256([]byte(pick.Text))), RuleVersion: decisionstep.SourceRuleVersion}
		bound.SourceBoundArgumentsJson = string(final)
		response.ToolCalls[i] = bound
	}
}
