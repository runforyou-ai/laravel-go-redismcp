package redismcp

import (
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"
)

func truncateString(s string, maxChars int) string {
	if maxChars <= 0 || utf8.RuneCountInString(s) <= maxChars {
		return s
	}
	var b strings.Builder
	b.Grow(maxChars + 16)
	n := 0
	for _, r := range s {
		if n >= maxChars {
			break
		}
		b.WriteRune(r)
		n++
	}
	b.WriteString("…(truncated)")
	return b.String()
}

func formatRedisString(raw string, maxLen int) any {
	if !utf8.ValidString(raw) {
		return fmt.Sprintf("<binary %d bytes>", len(raw))
	}
	trimmed := strings.TrimSpace(raw)
	if len(raw) <= maxLen && json.Valid([]byte(raw)) && (strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[")) {
		var parsed any
		if json.Unmarshal([]byte(raw), &parsed) == nil {
			return parsed
		}
	}
	return truncateString(raw, maxLen)
}

func formatRedisReply(v any, maxItems, maxValueLen int) (value any, truncated bool) {
	switch x := v.(type) {
	case nil:
		return nil, false
	case bool, int64, int32, int, uint64, float64, float32:
		return x, false
	case string:
		formatted := formatRedisString(x, maxValueLen)
		if s, ok := formatted.(string); ok && strings.HasSuffix(s, "…(truncated)") {
			return formatted, true
		}
		return formatted, false
	case []byte:
		return formatRedisReply(string(x), maxItems, maxValueLen)
	case []any:
		limit := len(x)
		if maxItems > 0 && limit > maxItems {
			limit = maxItems
			truncated = true
		}
		out := make([]any, limit)
		for i := range limit {
			item, itemTrunc := formatRedisReply(x[i], maxItems, maxValueLen)
			out[i] = item
			if itemTrunc {
				truncated = true
			}
		}
		return out, truncated
	case map[any]any:
		out := make(map[string]any, min(len(x), maxItems))
		count := 0
		for k, val := range x {
			if maxItems > 0 && count >= maxItems {
				truncated = true
				break
			}
			item, itemTrunc := formatRedisReply(val, maxItems, maxValueLen)
			out[fmt.Sprint(k)] = item
			if itemTrunc {
				truncated = true
			}
			count++
		}
		return out, truncated
	default:
		formatted := truncateString(fmt.Sprint(x), maxValueLen)
		return formatted, strings.HasSuffix(formatted, "…(truncated)")
	}
}
