package dingtalk

import (
	"encoding/json"
	"errors"
	"net/url"
	"strings"
)

var errCompleteContent = errors.New("unsupported or incomplete official DingTalk document content")

// renderCompleteContent uses one authorized revision for both text and media.
// In particular, images in table cells are emitted at the cell that owns them.
func renderCompleteContent(title string, n *nativeImages, original renderResult, docID string, blocks []json.RawMessage) (renderResult, error) {
	raw, err := n.fullContent()
	if err != nil {
		return renderResult{}, err
	}
	var root []any
	if err := json.Unmarshal(raw, &root); err != nil || len(root) < 2 || root[0] != "root" {
		return renderResult{}, errCompleteContent
	}
	writer := completeDocument{state: renderState{images: n, nodeID: docID, warnings: map[string]struct{}{}}, identities: map[string]string{}}
	var body strings.Builder
	if title = oneLine(title); title != "" {
		writeParagraph(&body, "# "+escapeText(title))
	}
	if err := writer.write(&body, root, 0); err != nil {
		return renderResult{}, err
	}
	if n.err != nil {
		return renderResult{}, n.err
	}
	if err := writer.verifySourceImages(blocks); err != nil {
		return renderResult{}, err
	}
	if n.occurrences == 0 || int64(body.Len()) > n.limit {
		return renderResult{}, errCompleteContent
	}
	original.Markdown = strings.TrimSpace(body.String()) + "\n"
	original.videos = writer.state.videos
	return original, nil
}

type completeDocument struct {
	state      renderState
	identities map[string]string
	images     []completeImage
}

func jsonmlNode(v any) (string, map[string]any, []any, error) {
	node, ok := v.([]any)
	if !ok || len(node) < 1 {
		return "", nil, nil, errCompleteContent
	}
	tag, ok := node[0].(string)
	if !ok {
		return "", nil, nil, errCompleteContent
	}
	if len(node) > 1 {
		if attrs, ok := node[1].(map[string]any); ok {
			return tag, attrs, node[2:], nil
		}
	}
	return tag, nil, node[1:], nil
}

func (doc *completeDocument) write(b *strings.Builder, value any, depth int) error {
	if depth > 96 || int64(b.Len()) > doc.state.images.limit {
		return errCompleteContent
	}
	if text, ok := value.(string); ok {
		b.WriteString(escapeText(text))
		return nil
	}
	tag, attr, children, err := jsonmlNode(value)
	if err != nil {
		return err
	}
	field := func(k string) string { s, _ := attr[k].(string); return s }
	var prefix, suffix string
	switch tag {
	case "root", "container", "span", "tag":
	case "p":
		if list, ok := attr["list"].(map[string]any); ok {
			prefix = "- "
			if ordered, _ := list["isOrdered"].(bool); ordered {
				prefix = "1. "
			}
		}
		suffix = "\n\n"
	case "h1", "h2", "h3", "h4", "h5", "h6":
		prefix = strings.Repeat("#", int(tag[1]-'0')) + " "
		suffix = "\n\n"
	case "img":
		src, id := field("src"), ""
		extra, _ := attr["extraData"].(map[string]any)
		id, _ = extra["resourceId"].(string)
		loc := imageLocation{Src: src, officialID: id}
		identity := id
		if id == "" && strings.HasPrefix(src, inlineSVGPrefix) {
			loc.officialInline = true
			identity = src
		}
		if identity == "" {
			return errCompleteContent
		}
		if uuid := field("uuid"); uuid != "" {
			if previous, ok := doc.identities[uuid]; ok && previous != identity {
				return errCompleteContent
			}
			doc.identities[uuid] = identity
		}
		doc.images = append(doc.images, completeImage{uuid: field("uuid"), src: src, id: id})
		b.WriteString(doc.state.image(loc))
		return doc.state.images.err
	case "table":
		var rows [][]string
		maxColumns := 0
		for _, row := range children {
			kind, _, cells, err := jsonmlNode(row)
			if err != nil || kind != "tr" {
				return errCompleteContent
			}
			maxColumns = max(maxColumns, len(cells))
			// renderTable pads every row to the widest row. Bound this prior to allocation.
			if int64(maxColumns)*int64(len(children)) > min(doc.state.images.limit/3, 1<<20) {
				return errCompleteContent
			}
			var columns []string
			for _, cell := range cells {
				kind, _, content, err := jsonmlNode(cell)
				if err != nil || kind != "tc" {
					return errCompleteContent
				}
				var col strings.Builder
				for _, part := range content {
					if err := doc.write(&col, part, depth+3); err != nil {
						return err
					}
				}
				columns = append(columns, strings.NewReplacer("|", "\\|", "\n", "<br>").Replace(strings.TrimSpace(col.String())))
			}
			rows = append(rows, columns)
		}
		renderTable(b, rows)
		return nil
	case "br", "sectionBr":
		b.WriteByte('\n')
		return nil
	case "tab":
		b.WriteByte('\t')
		return nil
	case "hr":
		b.WriteString("\n---\n\n")
		return nil
	case "inlineCode":
		prefix = "`"
		suffix = "`"
	case "code":
		text := field("code")
		if text == "" && len(children) > 0 {
			break
		}
		renderCodeBlock(b, block{Code: codeBlock{Text: text, Title: field("title"), Syntax: field("syntax")}}, 0, &doc.state)
		return nil
	case "a":
		raw := field("href")
		u, err := url.Parse(raw)
		if link, ok := safeURL(raw); ok && err == nil && u.User == nil && u.RawQuery == "" {
			prefix = "["
			suffix = "](" + link + ")"
		}
	case "toc":
		writeParagraph(b, escapeText(field("title")))
		return nil
	case "card":
		if field("cardType") == "url" {
			metadata, _ := attr["metadata"].(map[string]any)
			info, _ := metadata["urlInfo"].(map[string]any)
			title, _ := info["title"].(string)
			desc, _ := info["desc"].(string)
			address, _ := metadata["url"].(string)
			u, err := url.Parse(address)
			if title == "" && err == nil {
				title = u.Hostname()
			}
			if title == "" {
				return errCompleteContent
			}
			label := escapeText(oneLine(title))
			if link, ok := safeURL(address); ok && err == nil && u.User == nil && u.RawQuery == "" {
				label = "[" + label + "](" + link + ")"
			}
			writeParagraph(b, label)
			writeParagraph(b, escapeText(oneLine(desc)))
			return nil
		}
		size, _ := attr["size"].(float64)
		attachment := attachmentBlock{Name: field("name"), ResourceID: field("resourceId"), Type: field("type"), ViewType: field("viewType"), Size: int64(size)}
		if attachment.Name == "" {
			return errCompleteContent
		}
		renderAttachmentBlock(b, block{Attachment: attachment}, 0, &doc.state)
		return nil
	default:
		return errCompleteContent
	}
	b.WriteString(prefix)
	for _, child := range children {
		if err := doc.write(b, child, depth+1); err != nil {
			return err
		}
	}
	b.WriteString(suffix)
	return nil
}

type completeImage struct{ uuid, src, id string }

// Match each application-visible occurrence against a distinct occurrence in
// the full user-authorized tree. Converted Word documents sometimes omit uuids
// on individual images, in which case only an exact resource or src may match.
func (doc *completeDocument) verifySourceImages(blocks []json.RawMessage) error {
	used := make([]bool, len(doc.images))
	var verify func(any, int) error
	verify = func(value any, depth int) error {
		if depth > 96 {
			return errCompleteContent
		}
		switch v := value.(type) {
		case []any:
			for _, child := range v {
				if err := verify(child, depth+1); err != nil {
					return err
				}
			}
		case map[string]any:
			if v["elementType"] == "image" || v["blockType"] == "image" {
				uuid, _ := v["elementId"].(string)
				if uuid == "" {
					uuid, _ = v["blockId"].(string)
				}
				var src, id string
				for _, loc := range []any{v["image"], v["properties"], v} {
					m, _ := loc.(map[string]any)
					if src == "" {
						src, _ = m["src"].(string)
					}
					if id == "" {
						id, _ = m["resourceId"].(string)
					}
				}
				fallback := -1
				for i, im := range doc.images {
					if used[i] || id != "" && id != im.id {
						continue
					}
					if uuid != "" && im.uuid != "" {
						if uuid == im.uuid {
							used[i] = true
							return nil
						}
						continue
					}
					if fallback < 0 && (id != "" && id == im.id || src != "" && src == im.src) {
						fallback = i
					}
				}
				if fallback < 0 {
					return errCompleteContent
				}
				used[fallback] = true
				return nil
			}
			for _, child := range v {
				if err := verify(child, depth+1); err != nil {
					return err
				}
			}
		}
		return nil
	}
	for _, raw := range blocks {
		var tree any
		if err := json.Unmarshal(raw, &tree); err != nil {
			return errCompleteContent
		}
		if err := verify(tree, 0); err != nil {
			return err
		}
	}
	return nil
}
