package dingtalk

import (
	"bytes"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
	"strings"
	"testing"

	"github.com/Tencent/WeKnora/internal/infrastructure/adocmedia"
	"github.com/stretchr/testify/require"
)

func TestCompleteContentBindsEachTableImageInOrder(t *testing.T) {
	fragment := `["root",{},["p",{},["span",{},"before"],["img",{"uuid":"first","src":"/core/api/resources/img/a","extraData":{"resourceId":"asset-a"}}]],["table",{},["tr",{},["tc",{},["p",{},["span",{},"in cell"],["img",{"uuid":"second","src":"/core/api/resources/img/b","extraData":{"resourceId":"asset-b"}}]]]]],["p",{},["a",{"href":"https://example.com/a?signature=secret"},["span",{},"caption"]]]]`
	n := &nativeImages{limit: adocmedia.MaxBundleBytes, fullContent: func() ([]byte, error) { return []byte(fragment), nil }}
	var ids, refs []string
	n.fetch = func(location imageLocation, _ int64) ([]byte, error) {
		ids = append(ids, location.officialID)
		var b bytes.Buffer
		img := image.NewRGBA(image.Rect(0, 0, 3, 3))
		img.Set(1, 1, color.RGBA{R: uint8(len(ids)), A: 255})
		require.NoError(t, png.Encode(&b, img))
		ref, err := adocmedia.ImageRef(b.Bytes())
		require.NoError(t, err)
		refs = append(refs, ref.OriginalRef)
		return b.Bytes(), nil
	}
	rendered, err := renderCompleteContent("title", n, renderResult{}, "node", nil)
	require.NoError(t, err)
	require.Equal(t, []string{"asset-a", "asset-b"}, ids)
	last := -1
	for _, token := range []string{"before", refs[0], "in cell", refs[1], "caption"} {
		idx := strings.Index(rendered.Markdown, token)
		require.Greater(t, idx, last)
		last = idx
	}
	require.NotContains(t, rendered.Markdown, "signature")
	require.NotContains(t, rendered.Markdown, "/core/")
}

func TestCompleteContentRejectsUnidentifiedImage(t *testing.T) {
	for _, fragment := range []string{
		`["root",{},["img",{"src":"/core/api/resources/img/missing"}]]`,
		`["root",{},["unknown",{},["span",{},"body"]]]`,
		`["root",{},["p",{},["span",{},"text without expected pictures"]]]`,
	} {
		n := &nativeImages{limit: adocmedia.MaxBundleBytes, fullContent: func() ([]byte, error) { return []byte(fragment), nil }}
		_, err := renderCompleteContent("", n, renderResult{}, "node", nil)
		require.ErrorIs(t, err, errCompleteContent)
	}
}

func TestCompleteSourceImageEvidence(t *testing.T) {
	doc := completeDocument{images: []completeImage{{uuid: "a", src: "/path/one", id: "one"}, {src: "/path/two", id: "two"}}}
	for _, tc := range []struct {
		block string
		ok    bool
	}{
		{`[{"elementId":"a","elementType":"image","image":{"src":"/rotated"}}]`, true},
		{`[{"elementId":"x","elementType":"image","image":{"src":"/path/two"}}]`, true},
		{`[{"elementId":"x","elementType":"image","image":{"src":"/missing"}}]`, false},
		{`[{"elementId":"a","elementType":"image"},{"elementId":"a","elementType":"image"}]`, false},
		{`[{"elementId":"a","elementType":"image","image":{"resourceId":"different"}}]`, false},
	} {
		err := doc.verifySourceImages([]json.RawMessage{json.RawMessage(tc.block)})
		if tc.ok {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, errCompleteContent)
		}
	}
}
