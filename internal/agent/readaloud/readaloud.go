// Package readaloud 选择入口 A 的朗读来源并清理口语文本。
package readaloud

import (
	"regexp"
	"strings"
	"unicode/utf8"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/model"
)

// MaxSpeakRunes 是一段朗读的字数上限。
const MaxSpeakRunes = 600

type Policy struct{}

func (Policy) SelectSpeech(events []*v1.Event, runID string) (eventID, text string) {
	eventID, text = Reply(events, runID)
	return eventID, Speakable(text)
}

// Reply 选择指定 Run 在可见历史中最后一条有文字的助手回复。
func Reply(events []*v1.Event, runID string) (eventID, text string) {
	for i := len(events) - 1; i >= 0; i-- {
		m := events[i].GetAssistantMessage()
		if m.GetRunId() == runID {
			if text := strings.TrimSpace(model.Text(m.GetContent())); text != "" {
				return events[i].GetId(), text
			}
		}
	}
	return "", ""
}

var (
	mdLink   = regexp.MustCompile(`!?\[([^\]]*)\]\([^)]*\)`)
	mdMarker = regexp.MustCompile(`(?m)^[ \t]*(#{1,6}[ \t]+|[-*+][ \t]+|>[ \t]*|\d+\.[ \t]+)`)
	mdInline = strings.NewReplacer("**", "", "__", "", "`", "", "|", "，", "~~", "")
)

// Speakable 把 Markdown 回复改写为适合朗读的文字：去掉标题、列表与强调的记号，链接只读文字，再截到 MaxSpeakRunes。
func Speakable(text string) string {
	text = mdLink.ReplaceAllString(text, "$1")
	text = mdMarker.ReplaceAllString(text, "")
	text = strings.TrimSpace(mdInline.Replace(text))
	if utf8.RuneCountInString(text) <= MaxSpeakRunes {
		return text
	}
	r := []rune(text)[:MaxSpeakRunes]
	for i := len(r) - 1; i > MaxSpeakRunes/2; i-- {
		if strings.ContainsRune("。！？!?\n", r[i]) {
			return string(r[:i+1])
		}
	}
	return string(r)
}
