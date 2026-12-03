package dingtalk

import (
	"encoding/json"
	"strings"
)

// renderNativeElements consumes the ordered native runs exactly once. The flat
// text on the enclosing block is an alternate representation, not another run.
func renderNativeElements(payload textBlock, depth int, state *renderState) string {
	var out strings.Builder
	var images []string
	hasRunText := false
	for _, raw := range payload.Elements {
		var element struct {
			ElementType string          `json:"elementType"`
			Text        json.RawMessage `json:"text"`
		}
		if err := json.Unmarshal(raw, &element); err != nil {
			state.warnings["invalid_inline_json"] = struct{}{}
			continue
		}
		var rendered string
		if strings.EqualFold(element.ElementType, "text") && len(element.Text) > 0 && element.Text[0] == '{' {
			rendered = renderInlines([]json.RawMessage{element.Text}, depth, state)
		} else {
			rendered = renderInlines([]json.RawMessage{raw}, depth, state)
		}
		if strings.EqualFold(element.ElementType, "image") {
			images = append(images, rendered)
		} else if rendered != "" {
			hasRunText = true
		}
		out.WriteString(rendered)
	}
	if hasRunText || payload.Text == "" {
		return out.String()
	}

	// Some blocks only supply aggregate text and a separate set of images.
	// Use object replacement characters when present to retain their positions.
	parts := strings.Split(payload.Text, "\uFFFC")
	if len(parts) == len(images)+1 {
		var withImages strings.Builder
		for i, part := range parts {
			if i > 0 {
				withImages.WriteString(images[i-1])
			}
			withImages.WriteString(escapeText(part))
		}
		return withImages.String()
	}
	return escapeText(payload.Text) + out.String()
}

// Column wrappers contain ordered arrays of blocks. Stop at each block and
// hand it to the general renderer, rather than scanning metadata for images.
func renderColumnContents(builder *strings.Builder, raw json.RawMessage, depth int, state *renderState) bool {
	if depth > maxRenderDepth || len(raw) == 0 {
		return false
	}
	if raw[0] == '[' {
		var entries []json.RawMessage
		if err := json.Unmarshal(raw, &entries); err != nil {
			return false
		}
		found := false
		for _, entry := range entries {
			if renderColumnContents(builder, entry, depth+1, state) {
				found = true
			}
		}
		return found
	}
	if blockChildType(raw) != "" {
		renderBlock(builder, raw, depth, state)
		return true
	}
	var wrapper map[string]json.RawMessage
	if err := json.Unmarshal(raw, &wrapper); err != nil {
		return false
	}
	for _, key := range []string{"columns", "column", "blocks", "children", "content"} {
		if renderColumnContents(builder, wrapper[key], depth+1, state) {
			return true
		}
	}
	return false
}
