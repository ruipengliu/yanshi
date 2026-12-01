package modelgw

import (
	"encoding/json"
	"strings"

	"yanshi/internal/model"
)

func operationReviewText(resp *model.Response, reviewJSON bool) string {
	text := model.Text(resp.Content)
	var review strings.Builder
	review.WriteString(text)
	review.WriteString(resp.Reasoning)
	if reviewJSON && json.Valid([]byte(text)) {
		// 逐个读取解码后的字段名与字符串值，保留重复字段中的文字。
		dec := json.NewDecoder(strings.NewReader(text))
		dec.UseNumber()
		for {
			token, err := dec.Token()
			if err != nil {
				break
			}
			if value, ok := token.(string); ok {
				review.WriteByte('\n')
				review.WriteString(value)
			}
		}
	}
	for _, call := range resp.ToolCalls {
		review.WriteString(call.GetArgumentsJson())
	}
	return review.String()
}
