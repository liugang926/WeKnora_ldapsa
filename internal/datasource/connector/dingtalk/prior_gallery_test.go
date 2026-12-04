package dingtalk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"image"
	"image/color"
	"image/png"
	"strings"
	"testing"

	"github.com/Tencent/WeKnora/internal/infrastructure/adocmedia"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/stretchr/testify/require"
)

func TestPriorGalleryRetainsFreshBodyAndDeduplicatesRetries(t *testing.T) {
	var encoded bytes.Buffer
	pic := image.NewRGBA(image.Rect(0, 0, 2, 2))
	pic.Set(0, 0, color.White)
	require.NoError(t, png.Encode(&encoded, pic))
	previous, err := adocmedia.ImageRef(encoded.Bytes())
	require.NoError(t, err)
	ctx, invocation := BeginOriginalFetch(context.Background())
	priorDigest := "first"
	reader := func(_ context.Context, doc, workspace, scope string) (string, []types.ImageRef, error) {
		require.Equal(t, []string{"doc", "space", "scope"}, []string{doc, workspace, scope})
		return priorDigest, []types.ImageRef{previous, previous}, nil
	}
	ctx = WithPriorGalleryReader(ctx, reader)
	api := documentImagesAPI{get: func(imageLocation, int64) ([]byte, error) { return nil, errors.New("unavailable") }}
	blocks := []json.RawMessage{
		rawJSON(`{"blockType":"paragraph","children":[{"elementType":"text","text":"updated body"}]}`),
		rawJSON(`{"blockType":"image","image":{"resourceId":"inaccessible"}}`),
	}
	var digest string
	for range 2 {
		item, err := renderFetchedADOC(ctx, api, "scope", "space", node{ID: "doc"}, nil, blocks)
		require.NoError(t, err)
		bundle, err := adocmedia.Decode(item.Content)
		require.NoError(t, err)
		require.Contains(t, bundle.MarkdownContent, "updated body")
		require.Contains(t, bundle.MarkdownContent, "上次同步保留的图片")
		require.Equal(t, 1, strings.Count(bundle.MarkdownContent, previous.OriginalRef))
		require.Len(t, bundle.ImageRefs, 1)
		require.Equal(t, "true", item.Metadata[adocmedia.IncompleteMetadata])
		scope := syncScope{ResourceID: "scope", Reference: resourceReference{WorkspaceID: "space"}}
		sealFetchedArtifact(ctx, &item, scope, node{ID: "doc"}, "config")
		proof, err := VerifyOriginalFetchedArtifactForInvocation(invocation, &item)
		require.NoError(t, err)
		require.Equal(t, priorDigest, proof.PreservedPublicationDigest)
		if digest != "" {
			require.Equal(t, digest, proof.ItemDigest)
		}
		digest = proof.ItemDigest
		priorDigest = digest
	}
}

func TestPriorGalleryUnionRespectsLimitsAndLeavesNoDanglingReferences(t *testing.T) {
	var base bytes.Buffer
	require.NoError(t, png.Encode(&base, image.NewRGBA(image.Rect(0, 0, 1, 1))))
	var prior []types.ImageRef
	for i := range adocmedia.MaxImages {
		data := append(bytes.Clone(base.Bytes()), byte(i))
		img, err := adocmedia.ImageRef(data)
		require.NoError(t, err)
		prior = append(prior, img)
	}
	current, err := adocmedia.ImageRef(base.Bytes())
	require.NoError(t, err)
	fresh := &nativeImages{
		limit:  adocmedia.MaxBundleBytes,
		byPath: map[string]bool{current.OriginalRef: true},
		data:   [][]byte{current.ImageData},
	}
	markdown := "new text\n![image](" + current.OriginalRef + ")"
	data, limited, err := historicalGallery(markdown, fresh, prior)
	require.NoError(t, err)
	require.True(t, limited)
	bundle, err := adocmedia.Decode(data)
	require.NoError(t, err)
	require.Len(t, bundle.ImageRefs, adocmedia.MaxImages)
	require.Contains(t, bundle.MarkdownContent, "new text")
	require.NotContains(t, bundle.MarkdownContent, current.OriginalRef)
	require.Equal(t, adocmedia.MaxImages, strings.Count(bundle.MarkdownContent, "!["))
	retry, _, err := historicalGallery(markdown, fresh, bundle.ImageRefs)
	require.NoError(t, err)
	require.Equal(t, data, retry)

	// Lowering the source limit can leave room for text only.
	fresh.limit = int64(len(markdown) + len(current.ImageData))
	data, limited, err = historicalGallery(markdown, fresh, prior)
	require.NoError(t, err)
	require.True(t, limited)
	require.Nil(t, data)
}

func TestPreviousGalleryScopeChangePublishesCurrentTextOnly(t *testing.T) {
	ctx, invocation := BeginOriginalFetch(context.Background())
	ctx = WithPriorGalleryReader(ctx, func(context.Context, string, string, string) (string, []types.ImageRef, error) {
		return "previous-digest", nil, nil
	})
	api := documentImagesAPI{get: func(imageLocation, int64) ([]byte, error) { return nil, errors.New("unavailable") }}
	blocks := []json.RawMessage{
		rawJSON(`{"blockType":"paragraph","children":[{"elementType":"text","text":"refetched body"}]}`),
		rawJSON(`{"blockType":"image","image":{"resourceId":"unavailable"}}`),
	}
	item, err := renderFetchedADOC(ctx, api, "scope", "space", node{ID: "doc"}, nil, blocks)
	require.NoError(t, err)
	require.Contains(t, string(item.Content), "refetched body")
	require.NotContains(t, string(item.Content), "![")
	require.Contains(t, item.Metadata["unknown_block_types"], "previous_gallery_scope_changed")
	scope := syncScope{ResourceID: "scope", Reference: resourceReference{WorkspaceID: "space"}}
	sealFetchedArtifact(ctx, &item, scope, node{ID: "doc"}, "config")
	proof, err := VerifyOriginalFetchedArtifactForInvocation(invocation, &item)
	require.NoError(t, err)
	require.Equal(t, "previous-digest", proof.PreservedPublicationDigest)
}
