package dingtalk

import (
	"encoding/json"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
)

const maxRenderDepth = 32

type block struct {
	imageLocation
	Image         imageLocation     `json:"image"`
	Columns       json.RawMessage   `json:"columns"`
	BlockType     string            `json:"blockType"`
	Paragraph     textBlock         `json:"paragraph"`
	Heading       headingBlock      `json:"heading"`
	Blockquote    textBlock         `json:"blockquote"`
	OrderedList   listBlock         `json:"orderedList"`
	UnorderedList listBlock         `json:"unorderedList"`
	Table         tableBlock        `json:"table"`
	Code          codeBlock         `json:"code"`
	Attachment    attachmentBlock   `json:"attachment"`
	Unknown       unknownBlock      `json:"unknown"`
	Children      []json.RawMessage `json:"children"`
}

type textBlock struct {
	Elements []json.RawMessage `json:"elements"`
	Text     string            `json:"text"`
}

type headingBlock struct {
	Level flexibleInt `json:"level"`
	Text  string      `json:"text"`
}

type listBlock struct {
	textBlock
	List struct {
		Level flexibleInt `json:"level"`
	} `json:"list"`
}

type tableBlock struct {
	Cells json.RawMessage `json:"cells"`
}

// codeBlock is the payload the Blocks API returns for a code block:
// {"syntax":"bash","text":"...","title":"..."}. The language key is syntax
// (not "language", as some public references assume) and title is optional.
type codeBlock struct {
	Text   string `json:"text"`
	Syntax string `json:"syntax"`
	Title  string `json:"title"`
}

// attachmentBlock identifies a file stored in the document. The payload has no
// download URL: resourceId is an opaque identifier, not a resolvable address.
type attachmentBlock struct {
	Name        string `json:"name"`
	Size        int64  `json:"size"`
	Type        string `json:"type"`
	ViewType    string `json:"viewType"`
	ResourceID  string `json:"resourceId"`
	URL         string `json:"url"`
	Src         string `json:"src"`
	ResourceURL string `json:"resourceUrl"`
}

// unknownBlock is the payload of a block whose real type the API did not map:
// {"rawType":"..."}. It carries no body text, only the original type name.
type unknownBlock struct {
	RawType string `json:"rawType"`
	Text    string `json:"text"`
}

type inline struct {
	imageLocation
	Image       imageLocation     `json:"image"`
	ElementType string            `json:"elementType"`
	Text        string            `json:"text"`
	Bold        bool              `json:"bold"`
	Italic      bool              `json:"italic"`
	Strike      bool              `json:"strike"`
	Stike       bool              `json:"stike"` // DingTalk payloads have used this misspelling.
	Fonts       string            `json:"fonts"`
	Properties  inlineProperties  `json:"properties"`
	Children    []json.RawMessage `json:"children"`
}

type inlineProperties struct {
	imageLocation
	Code string `json:"code"`
	Href string `json:"href"`
}

func renderDocument(title string, blocks []json.RawMessage) renderResult {
	return renderDocumentWithImages(title, blocks, nil, "")
}

type renderState struct {
	nodeID   string
	warnings map[string]struct{}
	images   *nativeImages
	videoIDs map[string]bool
	videos   []videoAttachment
}

func renderDocumentWithImages(
	title string, blocks []json.RawMessage, images *nativeImages, nodeID string,
) renderResult {
	var builder strings.Builder
	if title = strings.TrimSpace(title); title != "" {
		title = strings.NewReplacer("\r", " ", "\n", " ").Replace(title)
		builder.WriteString("# ")
		builder.WriteString(escapeText(title))
		builder.WriteString("\n\n")
	}

	state := &renderState{warnings: make(map[string]struct{}), images: images, nodeID: nodeID}
	for _, raw := range blocks {
		renderBlock(&builder, raw, 0, state)
	}

	markdown := strings.TrimSpace(builder.String())
	if markdown != "" {
		markdown += "\n"
	}
	unknownTypes := make([]string, 0, len(state.warnings))
	for blockType := range state.warnings {
		unknownTypes = append(unknownTypes, blockType)
	}
	sort.Strings(unknownTypes)
	return renderResult{Markdown: markdown, UnknownTypes: unknownTypes, videos: state.videos}
}

func renderBlock(
	builder *strings.Builder,
	raw json.RawMessage,
	depth int,
	state *renderState,
) {
	if depth > maxRenderDepth {
		state.warnings["max_depth"] = struct{}{}
		return
	}

	var value block
	if err := json.Unmarshal(raw, &value); err != nil {
		state.warnings["invalid_json"] = struct{}{}
		return
	}

	blockType := strings.ToLower(strings.TrimSpace(value.BlockType))
	switch blockType {
	case "paragraph":
		var text string
		if len(value.Paragraph.Elements) != 0 {
			text = renderNativeElements(value.Paragraph, depth+1, state)
		} else {
			text = renderInlines(value.Children, depth+1, state)
			if text == "" {
				text = escapeText(value.Paragraph.Text)
			}
		}
		writeParagraph(builder, text)
	case "heading":
		text := renderInlines(value.Children, depth+1, state)
		if text == "" {
			text = escapeText(value.Heading.Text)
		}
		if text == "" {
			return
		}
		level := int(value.Heading.Level)
		if level < 1 {
			level = 1
		} else if level > 6 {
			level = 6
		}
		fmt.Fprintf(builder, "%s %s\n\n", strings.Repeat("#", level), text)
	case "blockquote":
		text := renderInlines(value.Children, depth+1, state)
		if text == "" {
			text = escapeText(value.Blockquote.Text)
		}
		if text == "" {
			return
		}
		for _, line := range strings.Split(text, "\n") {
			fmt.Fprintf(builder, "> %s\n", line)
		}
		builder.WriteByte('\n')
	case "orderedlist", "unorderedlist":
		renderListBlock(builder, value, blockType, depth, 0, state)
	case "callout", "columns":
		if len(value.Children) == 0 {
			if blockType == "columns" && renderColumnContents(builder, value.Columns, depth+1, state) {
				return
			}
			// The Blocks API only returns first-level blocks. A container with
			// no inlined children is indistinguishable from an empty callout,
			// so surface it instead of silently dropping nested body text.
			state.warnings["nested_blocks_unavailable"] = struct{}{}
			return
		}
		renderChildBlocks(builder, value.Children, depth, state)
	case "table":
		renderTable(builder, state.parseTableCells(value.Table.Cells))
	case "code":
		renderCodeBlock(builder, value, depth, state)
	case "image":
		writeParagraph(builder, state.image(value.Image.or(value.imageLocation)))
	case "attachment":
		if state.images != nil &&
			strings.HasPrefix(strings.ToLower(value.Attachment.Type), "image/") && value.Attachment.ResourceID != "" {
			writeParagraph(builder, state.image(imageLocation{ResourceID: value.Attachment.ResourceID}))
			return
		}
		renderAttachmentBlock(builder, value, depth, state)
	case "":
		state.warnings["missing_block_type"] = struct{}{}
	default:
		marker := blockType
		if rawType := strings.TrimSpace(value.Unknown.RawType); rawType != "" {
			// The payload of this block carries no body text, only the real
			// type name, so keep that name in the marker instead of the
			// uninformative "unknown": it is what the metadata and the sync
			// warning report.
			marker = "unknown:" + rawType
		}
		state.warnings[marker] = struct{}{}
		// Some unmodelled blocks still carry their body text: the live `sdt`
		// block is a table of contents and holds the whole thing. The type stays
		// unknown — the marker above still reports it — but the text must not be
		// dropped just because the presentation semantics are not modelled.
		if text := strings.TrimSpace(value.Unknown.Text); text != "" {
			writeParagraph(builder, escapeText(text))
		}
		// Preserve useful content when DingTalk introduces a container block
		// before the connector learns its presentation semantics.
		renderChildBlocks(builder, value.Children, depth, state)
	}
}

// renderListBlock renders one list block.
//
// Documented shape: children are inline elements and one block is one item —
// nesting comes from list.level (0-based) and the items of one list are linked
// by a shared listId across sibling blocks, not by structural nesting. The
// child walk below also accepts block children, which the contract does not
// produce: the previous implementation rendered inline children *or* block
// children (never both), so a payload outside the contract lost whichever kind
// it did not pick, sometimes without even an unknown-type marker.
//
// minLevel is the smallest indent level this list may use; pass 0 for a
// top-level list.
func renderListBlock(
	builder *strings.Builder,
	value block,
	blockType string,
	depth int,
	minLevel int,
	state *renderState,
) {
	if depth > maxRenderDepth {
		state.warnings["max_depth"] = struct{}{}
		return
	}

	level, marker := int(value.UnorderedList.List.Level), "- "
	if blockType == "orderedlist" {
		level, marker = int(value.OrderedList.List.Level), "1. "
	}
	if level < minLevel {
		level = minLevel
	}
	if level < 0 {
		level = 0
	} else if level > maxRenderDepth {
		level = maxRenderDepth
	}
	indent := strings.Repeat("  ", level)

	// Inline children are the current item's own text and block children are
	// further items, so walk the children in payload order: consecutive inline
	// elements form one item, and every block child becomes its own item.
	// The live Blocks API delivers one block per list item, with the item text
	// in the block's own text field and no children at all: across every list
	// block of nine production documents there is no children, no list.level
	// and no listId. Every other text-bearing block type already falls back to
	// its own text field; lists were the one that did not, so their content was
	// dropped without even an unknown-type marker — the type is known, it just
	// carried nothing the renderer read.
	ownPayload := value.UnorderedList.textBlock
	if blockType == "orderedlist" {
		ownPayload = value.OrderedList.textBlock
	}
	ownText := escapeText(strings.TrimSpace(ownPayload.Text))
	if len(ownPayload.Elements) > 0 {
		ownText = renderNativeElements(ownPayload, depth+1, state)
	}
	if ownText != "" {
		writeListItem(builder, indent, marker, ownText)
	}

	var pending strings.Builder
	flush := func() {
		if text := pending.String(); text != "" {
			writeListItem(builder, indent, marker, text)
		}
		pending.Reset()
	}
	for _, child := range value.Children {
		childType := blockChildType(child)
		if childType == "" {
			if len(ownPayload.Elements) > 0 {
				continue
			}
			if ownText != "" {
				// A shape the API does not produce. The item text is already in
				// the block's own field, so a second bullet would duplicate it;
				// surface the shape instead of guessing which one is the item.
				state.warnings["list_text_and_inline_children"] = struct{}{}
				continue
			}
			pending.WriteString(renderInlines([]json.RawMessage{child}, depth+1, state))
			continue
		}
		flush()
		if childType == "orderedlist" || childType == "unorderedlist" {
			var nested block
			if err := json.Unmarshal(child, &nested); err != nil {
				state.warnings["invalid_json"] = struct{}{}
				continue
			}
			// Outside the documented contract: the Blocks API returns lists
			// flat (one block per item, siblings linked by listId, nesting
			// carried by list.level), so a list child that is itself a list
			// should not appear. If one does, keep it below its parent rather
			// than at the same indent, and never drop it.
			renderListBlock(builder, nested, childType, depth+1, level+1, state)
			continue
		}
		var item strings.Builder
		renderBlock(&item, child, depth+1, state)
		if text := strings.TrimSpace(item.String()); text != "" {
			writeListItem(builder, indent, marker, text)
		}
	}
	flush()
}

// blockChildType reports the block type of a list child, or "" when the child
// is an inline element (including an untyped text run) rather than a block.
func blockChildType(raw json.RawMessage) string {
	var probe struct {
		BlockType   string `json:"blockType"`
		ElementType string `json:"elementType"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		return ""
	}
	if strings.TrimSpace(probe.ElementType) != "" {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(probe.BlockType))
}

// writeListItem writes one list item. Continuation lines of a multi-line item
// are aligned under the first line so the value cannot escape its bullet.
func writeListItem(builder *strings.Builder, indent string, marker string, text string) {
	lines := strings.Split(text, "\n")
	builder.WriteString(indent)
	builder.WriteString(marker)
	builder.WriteString(lines[0])
	builder.WriteByte('\n')
	if len(lines) == 1 {
		return
	}
	continuation := strings.Repeat(" ", len(indent)+len(marker))
	for _, line := range lines[1:] {
		if line = strings.TrimRight(line, " \t"); line == "" {
			continue
		}
		builder.WriteString(continuation)
		builder.WriteString(line)
		builder.WriteByte('\n')
	}
}

func renderChildBlocks(
	builder *strings.Builder,
	children []json.RawMessage,
	depth int,
	state *renderState,
) {
	for _, child := range children {
		var kind struct {
			ElementType string `json:"elementType"`
		}
		if blockChildType(child) == "" && json.Unmarshal(child, &kind) == nil &&
			strings.EqualFold(kind.ElementType, "image") {
			writeParagraph(builder, renderInlines([]json.RawMessage{child}, depth+1, state))
			continue
		}
		renderBlock(builder, child, depth+1, state)
	}
}

func renderInlines(
	children []json.RawMessage,
	depth int,
	state *renderState,
) string {
	if depth > maxRenderDepth {
		state.warnings["inline_max_depth"] = struct{}{}
		return ""
	}

	var builder strings.Builder
	for _, raw := range children {
		var value inline
		if err := json.Unmarshal(raw, &value); err != nil {
			state.warnings["invalid_inline_json"] = struct{}{}
			continue
		}

		elementType := strings.ToLower(strings.TrimSpace(value.ElementType))
		switch elementType {
		case "", "text":
			builder.WriteString(styleText(value.Text, value))
		case "sticker":
			builder.WriteString(escapeText(value.Properties.Code))
		case "image":
			builder.WriteString(state.image(value.Image.or(value.Properties.or(value.imageLocation))))
		case "link":
			label := renderInlines(value.Children, depth+1, state)
			href, ok := safeURL(value.Properties.Href)
			if !ok {
				builder.WriteString(label)
			} else if label == "" {
				fmt.Fprintf(&builder, "[%s](%s)", escapeLabel(href), href)
			} else {
				fmt.Fprintf(&builder, "[%s](%s)", label, href)
			}
		default:
			state.warnings["inline_"+elementType] = struct{}{}
			// Inline types this renderer does not model can carry their text in
			// children instead of in a text field (slot is documented that way),
			// so falling back to children keeps the run from vanishing.
			if text := escapeText(value.Text); text != "" {
				builder.WriteString(text)
			} else {
				builder.WriteString(renderInlines(value.Children, depth+1, state))
			}
		}
	}
	return builder.String()
}

func styleText(text string, value inline) string {
	text = strings.ReplaceAll(text, "\x00", "")
	if text == "" {
		return ""
	}
	if strings.EqualFold(value.Fonts, "monospace") {
		text = codeSpan(text)
	} else {
		text = escapeText(text)
	}
	if value.Bold {
		text = "**" + text + "**"
	}
	if value.Italic {
		text = "*" + text + "*"
	}
	if value.Strike || value.Stike {
		text = "~~" + text + "~~"
	}
	return text
}

func safeURL(value string) (string, bool) {
	value = strings.TrimSpace(value)
	parsed, err := url.Parse(value)
	if err != nil || parsed.Scheme == "" {
		return "", false
	}
	switch strings.ToLower(parsed.Scheme) {
	case "http", "https", "mailto":
		return strings.NewReplacer(
			"\\", "%5C",
			" ", "%20",
			"(", "%28",
			")", "%29",
			"<", "%3C",
			">", "%3E",
		).Replace(value), true
	default:
		return "", false
	}
}

func writeParagraph(builder *strings.Builder, text string) {
	if text != "" {
		builder.WriteString(text)
		builder.WriteString("\n\n")
	}
}

// renderCodeBlock renders a code block as a fenced code block. The language
// comes from syntax, and a non-empty title becomes a bold line above the fence.
// A block without text stays unmodelled: an empty fence would only be noise, so
// the loss is still reported instead.
func renderCodeBlock(
	builder *strings.Builder,
	value block,
	depth int,
	state *renderState,
) {
	if strings.TrimSpace(value.Code.Text) == "" {
		state.warnings["code"] = struct{}{}
		// The documented shape carries no children, but a payload outside the
		// contract must not lose them.
		renderChildBlocks(builder, value.Children, depth, state)
		return
	}
	if title := oneLine(value.Code.Title); title != "" {
		fmt.Fprintf(builder, "**%s**\n\n", escapeText(title))
	}
	fence := strings.Repeat("`", codeFenceLength(value.Code.Text))
	builder.WriteString(fence)
	builder.WriteString(codeInfo(value.Code.Syntax))
	builder.WriteByte('\n')
	builder.WriteString(value.Code.Text)
	if !strings.HasSuffix(value.Code.Text, "\n") {
		builder.WriteByte('\n')
	}
	builder.WriteString(fence)
	builder.WriteString("\n\n")
}

// codeFenceLength returns a fence longer than the longest backtick run inside
// text, so code that itself contains a fence cannot end the block early.
func codeFenceLength(text string) int {
	longest := 0
	for _, run := range strings.FieldsFunc(text, func(r rune) bool { return r != '`' }) {
		if len(run) > longest {
			longest = len(run)
		}
	}
	if longest < 2 {
		return 3
	}
	return longest + 1
}

// codeInfo returns the info string of the fence, or "" when the syntax value
// cannot be one: a backtick or a line break would break the fence line, and
// dropping it loses nothing because the code text is written verbatim.
func codeInfo(syntax string) string {
	syntax = strings.TrimSpace(syntax)
	if syntax == "" || strings.ContainsAny(syntax, "`\r\n") {
		return ""
	}
	return syntax
}

// renderAttachmentBlock renders an attachment as one plain line: the payload
// holds no download URL, so the renderer names the file instead of fabricating
// a link that cannot be resolved. An attachment without a name stays
// unmodelled and is reported.
func renderAttachmentBlock(
	builder *strings.Builder,
	value block,
	depth int,
	state *renderState,
) {
	name := oneLine(value.Attachment.Name)
	if name == "" {
		state.warnings["attachment"] = struct{}{}
		renderChildBlocks(builder, value.Children, depth, state)
		return
	}
	if v, ok := galleryVideo(value.Attachment); ok && !state.videoIDs[v.ID] {
		if state.videoIDs == nil {
			state.videoIDs = make(map[string]bool)
		}
		state.videoIDs[v.ID] = true
		state.videos = append(state.videos, v)
	}
	line := "Attachment: " + escapeText(name)
	if size := humanSize(value.Attachment.Size); size != "" {
		line += " (" + size + ")"
	}
	writeParagraph(builder, line+videoAttachmentReference(state.nodeID, value.Attachment))
}

// humanSize formats a byte count with one decimal place. A size of zero or
// below means the API did not report one, so it is omitted rather than shown
// as "0.0 B".
func humanSize(size int64) string {
	if size <= 0 {
		return ""
	}
	const unit = 1024
	switch {
	case size < unit:
		return fmt.Sprintf("%.1f B", float64(size))
	case size < unit*unit:
		return fmt.Sprintf("%.1f KB", float64(size)/unit)
	case size < unit*unit*unit:
		return fmt.Sprintf("%.1f MB", float64(size)/(unit*unit))
	default:
		return fmt.Sprintf("%.1f GB", float64(size)/(unit*unit*unit))
	}
}

// oneLine collapses a value that is rendered inline so an embedded line break
// cannot split the surrounding Markdown construct.
func oneLine(value string) string {
	return strings.TrimSpace(strings.NewReplacer("\r", " ", "\n", " ").Replace(value))
}

func renderTable(builder *strings.Builder, rows [][]string) {
	columns := 0
	for _, row := range rows {
		if len(row) > columns {
			columns = len(row)
		}
	}
	if columns == 0 {
		return
	}

	writeTableRow(builder, normalizeRow(rows[0], columns))
	separator := make([]string, columns)
	for index := range separator {
		separator[index] = "---"
	}
	writeTableRow(builder, separator)
	for _, row := range rows[1:] {
		writeTableRow(builder, normalizeRow(row, columns))
	}
	builder.WriteByte('\n')
}

func normalizeRow(row []string, columns int) []string {
	normalized := make([]string, columns)
	copy(normalized, row)
	return normalized
}

func writeTableRow(builder *strings.Builder, row []string) {
	fmt.Fprintf(builder, "| %s |\n", strings.Join(row, " | "))
}

func escapeText(value string) string {
	value = strings.ReplaceAll(value, "\x00", "")
	value = strings.ReplaceAll(value, "\\", "\\\\")
	return strings.NewReplacer(
		"`", "\\`",
		"*", "\\*",
		"_", "\\_",
		"{", "\\{",
		"}", "\\}",
		"[", "\\[",
		"]", "\\]",
		"<", "\\<",
		">", "\\>",
		"#", "\\#",
		"+", "\\+",
		"-", "\\-",
		"!", "\\!",
	).Replace(value)
}

func escapeLabel(value string) string {
	value = strings.ReplaceAll(value, "\\", "\\\\")
	value = strings.ReplaceAll(value, "[", "\\[")
	return strings.ReplaceAll(value, "]", "\\]")
}

func escapeTableCell(value string) string {
	value = escapeText(value)
	value = strings.ReplaceAll(value, "|", "\\|")
	value = strings.ReplaceAll(value, "\r\n", "<br>")
	return strings.ReplaceAll(value, "\n", "<br>")
}

func codeSpan(value string) string {
	delimiter := "`"
	for strings.Contains(value, delimiter) {
		delimiter += "`"
	}
	if len(delimiter) == 1 {
		return delimiter + value + delimiter
	}
	return delimiter + " " + value + " " + delimiter
}

type flexibleInt int

func (f *flexibleInt) UnmarshalJSON(data []byte) error {
	*f = 0
	if len(data) == 0 || string(data) == "null" {
		return nil
	}
	var n int
	if err := json.Unmarshal(data, &n); err == nil {
		*f = flexibleInt(n)
		return nil
	}
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return nil
	}
	s = strings.ToLower(strings.TrimSpace(s))
	s = strings.TrimPrefix(s, "heading-")
	s = strings.TrimPrefix(s, "h")
	n, err := strconv.Atoi(s)
	if err != nil {
		return nil
	}
	*f = flexibleInt(n)
	return nil
}

func (state *renderState) parseTableCells(raw json.RawMessage) [][]string {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var rows [][]string
	if err := json.Unmarshal(raw, &rows); err == nil {
		for _, row := range rows {
			for i, cell := range row {
				row[i] = escapeTableCell(cell)
			}
		}
		return rows
	}
	var generic [][]any
	if err := json.Unmarshal(raw, &generic); err != nil {
		return nil
	}
	out := make([][]string, len(generic))
	for i, row := range generic {
		out[i] = make([]string, len(row))
		for j, cell := range row {
			out[i][j], _ = state.tableCellText(cell, 0)
		}
	}
	return out
}

// Table cells sometimes carry a flattened text fallback in addition to the
// original child runs. Preserve the child order when a picture is present.
func (state *renderState) tableCellText(cell any, depth int) (string, bool) {
	if depth > maxRenderDepth {
		state.warnings["max_depth"] = struct{}{}
		return "", false
	}
	switch value := cell.(type) {
	case string:
		return escapeTableCell(value), false
	case float64:
		return strconv.FormatFloat(value, 'f', -1, 64), false
	case bool:
		return strconv.FormatBool(value), false
	case map[string]any:
		if value["elementType"] == "image" || value["blockType"] == "image" {
			var media struct {
				imageLocation
				Properties imageLocation
				Image      imageLocation
			}
			raw, _ := json.Marshal(value)
			if json.Unmarshal(raw, &media) != nil {
				state.warnings["invalid_table_image"] = struct{}{}
				return "", false
			}
			loc := media.Properties.or(media.imageLocation)
			if value["blockType"] == "image" {
				loc = media.Image.or(media.imageLocation)
			}
			rendered := state.image(loc)
			return rendered, rendered != ""
		}
		children, _ := value["children"].([]any)
		var runs strings.Builder
		hasPicture := false
		hasText := false
		for _, child := range children {
			text, picture := state.tableCellText(child, depth+1)
			runs.WriteString(text)
			hasPicture = hasPicture || picture
			hasText = hasText || (!picture && text != "")
		}
		fallback, _ := value["text"].(string)
		if strings.TrimSpace(fallback) != "" {
			if !hasPicture {
				return escapeTableCell(fallback), false
			}
			if !hasText {
				return escapeTableCell(fallback) + runs.String(), true
			}
		}
		return runs.String(), hasPicture
	default:
		return "", false
	}
}
