package runtime

import (
	"regexp"
	"strings"
)

// 空白与旧控制台 Markdown 的 JavaScript \s 一致，Unicode 空白也会结束 URL。
const markdownSpace = `\x09-\x0d\x20\x{00a0}\x{1680}\x{2000}-\x{200a}\x{2028}\x{2029}\x{202f}\x{205f}\x{3000}\x{feff}`

var (
	markdownFence = regexp.MustCompile("^[" + markdownSpace + "]*" + "```")
	markdownQuote = regexp.MustCompile(`^[` + markdownSpace + `]*>[` + markdownSpace + `]?`)
	// JavaScript 的点号不匹配这些行终止符。
	markdownTable = regexp.MustCompile(`^[` + markdownSpace + `]*\|[^\n\r\x{2028}\x{2029}]*\|[` + markdownSpace + `]*$`)
	markdownRule  = regexp.MustCompile(`^[` + markdownSpace + `]*\|[` + markdownSpace + `:\-\|]+\|[` + markdownSpace + `]*$`)
	markdownToken = regexp.MustCompile("(`[^`]+`)" +
		`|(\*\*([^*]+)\*\*)|(\*([^*` + markdownSpace + `][^*]*)\*)` +
		`|!\[[^\]]*\]\(([^)` + markdownSpace + `]+)\)|\[[^\]]+\]\(([^)` + markdownSpace + `]+)\)|(https://[^` + markdownSpace + `<>()]+)`)
)

type markdownTarget struct {
	uri   string
	image bool
}

// markdownTargets 读取旧控制台实际解释为链接或图片语法的内容。代码、链接标签等纯文本不产生引用。
func markdownTargets(text string) []markdownTarget {
	lines := strings.Split(strings.NewReplacer("\r\n", "\n", "\r", "\n").Replace(text), "\n")
	var out []markdownTarget
	var following [][]string
	for len(lines) != 0 || len(following) != 0 {
		if len(lines) == 0 {
			last := len(following) - 1
			lines, following = following[last], following[:last]
		}
		line := lines[0]
		switch {
		case markdownFence.MatchString(line):
			lines = lines[1:]
			for len(lines) != 0 {
				end := markdownFence.MatchString(lines[0])
				lines = lines[1:]
				if end {
					break
				}
			}
		case markdownQuote.MatchString(line):
			var quoted []string
			for _, nested := range lines {
				prefix := markdownQuote.FindStringIndex(nested)
				if prefix == nil {
					break
				}
				quoted = append(quoted, nested[prefix[1]:])
			}
			if rest := lines[len(quoted):]; len(rest) != 0 {
				following = append(following, rest)
			}
			lines = quoted
		case len(lines) > 1 && markdownTable.MatchString(line) && markdownRule.MatchString(lines[1]):
			out = markdownCells(out, line)
			lines = lines[2:]
			for len(lines) != 0 && markdownTable.MatchString(lines[0]) {
				out = markdownCells(out, lines[0])
				lines = lines[1:]
			}
		default:
			out = markdownInlineTargets(out, line)
			lines = lines[1:]
		}
	}
	return out
}

func markdownCells(out []markdownTarget, line string) []markdownTarget {
	for cell := range strings.SplitSeq(line, "|") {
		out = markdownInlineTargets(out, cell)
	}
	return out
}

func markdownInlineTargets(out []markdownTarget, line string) []markdownTarget {
	for _, token := range markdownToken.FindAllStringSubmatch(line, -1) {
		switch {
		case token[3] != "":
			out = markdownInlineTargets(out, token[3])
		case token[5] != "":
			out = markdownInlineTargets(out, token[5])
		case token[6] != "":
			out = append(out, markdownTarget{uri: token[6], image: true})
		case token[7] != "":
			out = append(out, markdownTarget{uri: token[7]})
		case token[8] != "":
			out = append(out, markdownTarget{uri: token[8]})
		}
	}
	return out
}

// markdownArtifactRefs 执行旧端的链接规则。HTTPS 链接可点击，HTTPS 图片及其他协议只显示占位文字。
func markdownArtifactRefs(text string) []string {
	var refs []string
	for _, target := range markdownTargets(text) {
		if !allowedMarkdownTarget(target) {
			continue
		}
		if strings.HasPrefix(target.uri, "artifact://") {
			refs = append(refs, target.uri)
		}
	}
	return refs
}

func allowedMarkdownTarget(target markdownTarget) bool {
	return strings.HasPrefix(target.uri, "artifact://") || (!target.image && strings.HasPrefix(target.uri, "https://"))
}
