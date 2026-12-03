package dingtalk

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNativeElementArraysPreserveOrder(t *testing.T) {
	const runs = `[{"elementType":"text","text":{"text":"before","bold":true}},
		{"elementType":"image","image":{"src":"https://example.org/p.png"}},
		{"elementType":"text","text":"after"}]`
	const body = `{"text":"beforeafter","elements":` + runs + `}`
	const paragraph = `{"blockType":"paragraph","paragraph":` + body + `,
		"children":[{"elementType":"text","text":"beforeafter"}]}`
	blocks := []json.RawMessage{
		rawJSON(paragraph),
		rawJSON(`{"blockType":"orderedList","orderedList":` + body + `}`),
		rawJSON(`{"blockType":"unorderedList","unorderedList":` + body + `}`),
		rawJSON(`{"blockType":"columns","columns":{"columns":[{"blocks":[` + paragraph + `]}]}}`),
	}
	result := renderDocument("", blocks)
	const row = "**before**![image](https://example.org/p.png)after"
	require.Equal(t, row+"\n\n1. "+row+"\n- "+row+"\n"+row+"\n", result.Markdown)
	require.Empty(t, result.UnknownTypes)
}

func TestNativeRelativeImageDegradesWithCount(t *testing.T) {
	const pic = `{"elementType":"image","image":{"src":"/core/api/resources/img/test-only"}}`
	raw := `{"blockType":"paragraph","paragraph":{"text":"left\uFFFCmid\uFFFCright","elements":[` +
		pic + "," + pic + `]}}`
	api := documentImagesAPI{get: (&client{}).nativeImageReader(context.Background(), "doc").fetch}
	item, err := renderFetchedADOC(context.Background(), api, "scope", "space", node{ID: "doc"}, nil,
		[]json.RawMessage{rawJSON(raw)})
	require.NoError(t, err)
	require.Contains(t, string(item.Content), "leftmidright")
	require.Equal(t, "true", item.Metadata["adoc_media_incomplete"])
	require.Equal(t, "2", item.Metadata["adoc_images_omitted"])
	require.Contains(t, strings.Split(item.Metadata["unknown_block_types"], ","), "image_authorized_reader_required")
	require.NotContains(t, string(item.Content), "test-only")
}
