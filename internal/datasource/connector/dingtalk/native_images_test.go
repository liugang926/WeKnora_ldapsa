package dingtalk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"image"
	"image/color"
	"image/png"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Tencent/WeKnora/internal/infrastructure/adocmedia"
	"github.com/Tencent/WeKnora/internal/infrastructure/docparser"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/types/interfaces"
	"github.com/stretchr/testify/require"
)

type documentImagesAPI struct {
	*fakeAPI
	get func(imageLocation, int64) ([]byte, error)
}

func (f documentImagesAPI) nativeImageReader(context.Context, string) *nativeImages {
	return &nativeImages{fetch: f.get}
}

type savedDocumentImages struct {
	interfaces.FileService
	count int
}

func (s *savedDocumentImages) SaveBytes(_ context.Context, data []byte, _ uint64, name string, _ bool) (string, error) {
	s.count++
	return "local://images/" + name, nil
}

func TestNativeDocumentImagesRoundTrip(t *testing.T) {
	pic := image.NewRGBA(image.Rect(0, 0, 80, 80))
	pic.Set(3, 5, color.White)
	var pngBody bytes.Buffer
	require.NoError(t, png.Encode(&pngBody, pic))
	calls := 0
	api := documentImagesAPI{get: func(loc imageLocation, limit int64) ([]byte, error) {
		calls++
		require.Equal(t, imageLocation{ResourceID: "id"}, loc)
		require.Greater(t, limit, int64(pngBody.Len()))
		return pngBody.Bytes(), nil
	}}
	blocks := []json.RawMessage{
		rawJSON(`{"blockType":"paragraph","children":[{"elementType":"text","text":"before"},{"elementType":"image","properties":{"resourceId":"id","src":"https://example.invalid/a?signature=secret"}},{"elementType":"text","text":"after"}]}`),
		rawJSON(`{"blockType":"table","table":{"cells":[["A","B"],[{"children":[{"elementType":"text","text":"left|"},{"elementType":"image","properties":{"resourceId":"id"}},{"elementType":"text","text":"right"}]},"last"]]}}`),
		rawJSON(`{"blockType":"image","image":{"resourceId":"id"}}`),
		rawJSON(`{"blockType":"attachment","attachment":{"name":"instructions.mp4","url":"https://alidocs.dingtalk.com/i/nodes/doc?iframeQuery=anchorId%3Dclip01"}}`),
	}
	var previous []byte
	for attempt := 1; attempt <= 2; attempt++ {
		item, err := renderFetchedADOC(context.Background(), api, "scope", "space", node{ID: "doc"}, nil, blocks)
		require.NoError(t, err)
		require.Equal(t, attempt, calls)
		require.Equal(t, adocmedia.ContentType, item.ContentType)
		require.True(t, strings.HasSuffix(item.FileName, "."+adocmedia.Extension))
		require.NotContains(t, string(item.Content), "signature=")
		if previous != nil {
			require.Equal(t, previous, item.Content)
		}
		previous = item.Content
		reader, err := docparser.NewReader(context.Background(), "builtin", adocmedia.Extension, false, docparser.ReaderDeps{})
		require.NoError(t, err)
		result, err := reader.Read(context.Background(), &types.ReadRequest{FileContent: item.Content, FileType: adocmedia.Extension})
		require.NoError(t, err)
		require.Len(t, result.ImageRefs, 1)
		require.Equal(t, pngBody.Bytes(), result.ImageRefs[0].ImageData)
		saved := new(savedDocumentImages)
		md, assets, err := docparser.NewImageResolver().ResolveAndStore(context.Background(), result, saved, 7)
		require.NoError(t, err)
		require.Equal(t, 1, saved.count)
		require.NotEmpty(t, assets)
		link := "![image](" + assets[0].ServingURL + ")"
		require.Equal(t, 3, strings.Count(md, link))
		require.Contains(t, md, "before"+link+"after")
		require.Contains(t, md, "Attachment: instructions.mp4 · [在钉钉查看视频附件](https://alidocs.dingtalk.com/i/nodes/doc?iframeQuery=anchorId%3Dclip01)")
		require.Contains(t, md, `| left\|`+link+"right | last |")
	}
}

func TestNativeDocumentImageFailureDoesNotPublishPartialReplacement(t *testing.T) {
	api := documentImagesAPI{get: func(imageLocation, int64) ([]byte, error) { return nil, errors.New("test media unavailable") }}
	item, err := renderFetchedADOC(context.Background(), api, "scope", "space", node{ID: "doc"}, nil, []json.RawMessage{rawJSON(`{"blockType":"image","image":{"resourceId":"id"}}`)})
	require.Error(t, err)
	require.Empty(t, item.Content)
}

func TestNativeImageSignedTargetIsScopedToDocument(t *testing.T) {
	var hits int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1.0/oauth2/accessToken":
			_, _ = io.WriteString(w, `{"accessToken":"approval-for-test","expireIn":7200}`)
		case "/v1.0/doc/docs/resources/selected-node/image-resource/downloadInfo":
			hits++
			require.Equal(t, "GET", r.Method)
			require.Equal(t, "approval-for-test", r.Header.Get("x-acs-dingtalk-access-token"))
			require.Equal(t, "union/user", r.URL.Query().Get("operatorId"))
			_, _ = io.WriteString(w, `{"success":true,"result":{"downloadUrl":"http://127.0.0.1/path?secret=fake","size":15}}`)
		default:
			t.Errorf("unexpected API %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()
	client := testClient(srv)
	media := client.nativeImageReader(context.Background(), "selected-node")
	_, err := media.fetch(imageLocation{ResourceID: "image-resource"}, adocmedia.MaxImageBytes)
	require.EqualError(t, err, "invalid document image location")
	_, err = media.fetch(imageLocation{ResourceID: "../other-node"}, adocmedia.MaxImageBytes)
	require.EqualError(t, err, "invalid document image resource ID")
	require.Equal(t, 1, hits)
}
