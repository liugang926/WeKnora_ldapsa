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

	"github.com/Tencent/WeKnora/internal/types/interfaces"
	"github.com/stretchr/testify/require"
)

type documentImagesAPI struct {
	*fakeAPI
	get   func(imageLocation, int64) ([]byte, error)
	limit int64
}

func (f documentImagesAPI) nativeImageReader(context.Context, string) *nativeImages {
	limit := f.limit
	if limit == 0 {
		limit = adocmedia.MaxBundleBytes
	}
	return &nativeImages{limit: limit, fetch: f.get}
}

type savedDocumentImages struct {
	interfaces.FileService
	count int
}

func (s *savedDocumentImages) SaveBytes(_ context.Context, _ []byte, _ uint64, name string, _ bool) (string, error) {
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
		rawJSON(`{
  "blockType": "paragraph",
  "children": [
    {
      "elementType": "text",
      "text": "before"
    },
    {
      "elementType": "image",
      "properties": {
        "resourceId": "id",
        "src": "https://example.invalid/a?signature=secret"
      }
    },
    {
      "elementType": "text",
      "text": "after"
    }
  ]
}`),
		rawJSON(`{
  "blockType": "table",
  "table": {
    "cells": [
      [
        "A",
        "B"
      ],
      [
        {
          "children": [
            {
              "elementType": "text",
              "text": "left|"
            },
            {
              "elementType": "image",
              "properties": {
                "resourceId": "id"
              }
            },
            {
              "elementType": "text",
              "text": "right"
            }
          ]
        },
        "last"
      ]
    ]
  }
}`),
		rawJSON(`{"blockType":"image","image":{"resourceId":"id"}}`),
		rawJSON(`{
  "blockType": "attachment",
  "attachment": {
    "name": "instructions.mp4",
    "url": "https://alidocs.dingtalk.com/i/nodes/doc?iframeQuery=anchorId%3Dclip01"
  }
}`),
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
		result, err := adocmedia.Decode(item.Content)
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
		require.Contains(t, md, "Attachment: instructions.mp4 · [在钉钉查看视频附件]("+
			"https://alidocs.dingtalk.com/i/nodes/doc?iframeQuery=anchorId%3Dclip01)")
		require.Contains(t, md, `| left\|`+link+"right | last |")
	}
}

func TestNativeDocumentImageFailureMarksTextFallback(t *testing.T) {
	api := documentImagesAPI{get: func(imageLocation, int64) ([]byte, error) {
		return nil, errors.New("test media unavailable")
	}}
	item, err := renderFetchedADOC(context.Background(), api, "scope", "space", node{ID: "doc"}, nil,
		[]json.RawMessage{rawJSON(`{"blockType":"image","image":{"resourceId":"id"}}`)})
	require.NoError(t, err)
	require.Equal(t, "true", item.Metadata[adocmedia.IncompleteMetadata])
	require.Equal(t, "text/markdown", item.ContentType)
	require.NotContains(t, string(item.Content), "![")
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
			_, _ = io.WriteString(w,
				`{"success":true,"result":{"downloadUrl":"http://127.0.0.1/path?secret=fake","size":15}}`)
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

func TestNativeImageSourceLimitIncludesFramingAndText(t *testing.T) {
	var b bytes.Buffer
	require.NoError(t, png.Encode(&b, image.NewRGBA(image.Rect(0, 0, 32, 32))))
	blocks := []json.RawMessage{
		rawJSON(`{"blockType":"paragraph","paragraph":{"text":"retain the document body"}}`),
		rawJSON(`{"blockType":"image","image":{"resourceId":"one"}}`),
	}
	api := documentImagesAPI{get: func(imageLocation, int64) ([]byte, error) { return b.Bytes(), nil }}
	read := func() (string, []byte, string) {
		item, err := renderFetchedADOC(context.Background(), api, "scope", "space", node{ID: "doc"}, nil, blocks)
		require.NoError(t, err)
		return item.ContentType, item.Content, item.Metadata[adocmedia.IncompleteMetadata]
	}
	_, full, _ := read()
	api.limit = int64(len(full))
	mime, exact, warning := read()
	require.Equal(t, adocmedia.ContentType, mime)
	require.Equal(t, full, exact)
	require.Empty(t, warning)
	api.limit--
	mime, body, warning := read()
	require.Equal(t, "text/markdown", mime)
	require.Contains(t, string(body), "retain the document body")
	require.NotContains(t, string(body), "images/")
	require.Equal(t, "true", warning)
}

func TestNativeImageBudgetIsCumulative(t *testing.T) {
	var b bytes.Buffer
	require.NoError(t, png.Encode(&b, image.NewRGBA(image.Rect(0, 0, 16, 16))))
	var budgets []int64
	n := &nativeImages{limit: int64(2*b.Len() + 10), fetch: func(_ imageLocation, budget int64) ([]byte, error) {
		budgets = append(budgets, budget)
		return b.Bytes(), nil
	}}
	r := &renderState{images: n, warnings: map[string]struct{}{}}
	require.NotEmpty(t, r.image(imageLocation{ResourceID: "one"}))
	require.NotEmpty(t, r.image(imageLocation{ResourceID: "two"}))
	require.Empty(t, r.image(imageLocation{ResourceID: "three"}))
	require.Len(t, budgets, 2)
	require.Equal(t, budgets[0]-int64(b.Len()+4), budgets[1])
}

// IncompleteMediaFixture uses a genuine connector fetch so its signed metadata
// is verified at exactly the same publication boundary as a complete refresh.
func IncompleteMediaFixture() *Connector {
	_, api, _ := artifactFixture()
	api.blocks["doc"] = append(api.blocks["doc"], rawJSON(`{"blockType":"image","image":{"resourceId":"missing"}}`))
	return testConnector(documentImagesAPI{fakeAPI: api, get: func(imageLocation, int64) ([]byte, error) {
		return nil, errors.New("unavailable")
	}})
}

func TestPartialMediaCursorRetriesUnchangedNode(t *testing.T) {
	c := IncompleteMediaFixture()
	cfg := testConfig("w")
	items, cursor, err := c.FetchAllFromCursor(context.Background(), cfg, cfg.ResourceIDs, nil)
	require.NoError(t, err)
	require.Len(t, items, 1)
	require.Equal(t, "true", items[0].Metadata[adocmedia.IncompleteMetadata])
	again, _, err := c.FetchIncremental(context.Background(), cfg, cursor)
	require.NoError(t, err)
	require.Len(t, again, 1)
}
