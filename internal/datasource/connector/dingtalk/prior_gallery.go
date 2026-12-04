package dingtalk

import (
	"context"
	"strings"

	"github.com/Tencent/WeKnora/internal/infrastructure/adocmedia"
	"github.com/Tencent/WeKnora/internal/types"
)

// PriorGalleryReader reads only the admitted original matching the current
// node. Its snapshots are consulted after the upstream document itself was
// read successfully, and only when native media is incomplete.
type PriorGalleryReader func(context.Context, string, string, string) (string, []types.ImageRef, error)
type priorGalleryKey struct{}
type priorGalleryPublication string

// WithPriorGalleryReader installs a source-scoped verified publication reader.
func WithPriorGalleryReader(ctx context.Context, read PriorGalleryReader) context.Context {
	return context.WithValue(ctx, priorGalleryKey{}, read)
}

// Build a clearly separated historical gallery. Old bundle records identify
// image bytes by hash and cannot identify their current position upstream.
func historicalGallery(markdown string, fresh *nativeImages, previous []types.ImageRef) ([]byte, error) {
	var out strings.Builder
	out.WriteString(markdown)
	images := append([][]byte(nil), fresh.data...)
	seen := make(map[string]bool, len(previous)+len(fresh.byPath))
	for path := range fresh.byPath {
		seen[path] = true
	}
	added := false
	for _, img := range previous {
		if seen[img.OriginalRef] {
			continue
		}
		if !added {
			out.WriteString("\n\n## 上次同步保留的图片\n\n本次未能取回全部原图。以下为上个已发布版本的图片。\n")
			added = true
		}
		out.WriteString("\n![上次同步保留的图片](")
		out.WriteString(img.OriginalRef)
		out.WriteString(")\n")
		seen[img.OriginalRef] = true
		images = append(images, img.ImageData)
	}
	return adocmedia.EncodeLimited(out.String(), images, int(fresh.limit))
}
