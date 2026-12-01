package runtime

import (
	"encoding/json"
	"errors"
	"strings"

	"yanshi/internal/interactionwire"
)

type questionPresentation struct {
	text   []string
	images []string
}

// questionView 按 Web 客户端的大小写与重复键语义读取实际显示的内容。Go SDK 还接受大小写折叠后的文本字段。
func questionView(args string) (questionPresentation, error) {
	var view questionPresentation
	if len(args) > interactionwire.MaxPayloadBytes {
		return view, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(args), &fields); err != nil {
		return view, err
	}
	err := errors.Join(view.addText(fields, "question"), view.addItems(fields["options"], true), view.addItems(fields["fields"], false))
	// encoding/json 的结构体匹配可能选中与 Web 不同的值，审核两种读法。
	var native struct {
		Question string
		Options  []struct{ Label, Description string }
		Fields   []struct{ Label string }
	}
	if err := json.Unmarshal([]byte(args), &native); err == nil {
		view.text = append(view.text, native.Question)
		for _, option := range native.Options {
			view.text = append(view.text, option.Label, option.Description)
		}
		for _, field := range native.Fields {
			view.text = append(view.text, field.Label)
		}
	}
	return view, err
}

func (q *questionPresentation) addItems(raw json.RawMessage, withImage bool) error {
	if len(raw) == 0 {
		return nil
	}
	var items []map[string]json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return err
	}
	var shape error
	for _, item := range items {
		shape = errors.Join(shape, q.addText(item, "label"), q.addText(item, "description"))
		if raw := item["image"]; withImage && len(raw) != 0 {
			var uri string
			if err := json.Unmarshal(raw, &uri); err != nil {
				shape = errors.Join(shape, err)
			} else {
				q.images = append(q.images, uri)
				// 旧控制台把图标地址显示在悬停提示里。
				if strings.HasPrefix(uri, "icon:") {
					q.text = append(q.text, uri)
				}
			}
		}
	}
	return shape
}

func (q *questionPresentation) addText(fields map[string]json.RawMessage, key string) error {
	if raw := fields[key]; len(raw) != 0 {
		var text string
		if err := json.Unmarshal(raw, &text); err != nil {
			return err
		}
		if text != "" {
			q.text = append(q.text, text)
		}
	}
	return nil
}

func (q questionPresentation) visibleText() string {
	return strings.Join(q.text, "\n")
}
