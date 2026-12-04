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
type (
	PriorGalleryReader      func(context.Context, string, string, string) (string, []types.ImageRef, error)
	priorGalleryKey         struct{}
	priorGalleryPublication string
)

// WithPriorGalleryReader installs a source-scoped verified publication reader.
func WithPriorGalleryReader(ctx context.Context, read PriorGalleryReader) context.Context {
	return context.WithValue(ctx, priorGalleryKey{}, read)
}

// Build a clearly separated historical gallery. Old bundle records identify
// image bytes by hash and cannot identify their current position upstream.
func historicalGallery(markdown string, fresh *nativeImages, previous []types.ImageRef) ([]byte, bool, error) {
	const heading = "\n\n## 上次同步保留的图片\n\n本次未能取回全部原图。以下为上个已发布版本的图片。\n"
	var historical strings.Builder
	var images [][]byte
	retained := make(map[string]bool)
	recordsBytes := 0
	limited := false
	add := func(img types.ImageRef, old bool) {
		if retained[img.OriginalRef] {
			return
		}
		var label string
		if old && !fresh.byPath[img.OriginalRef] {
			label = "\n![上次同步保留的图片](" + img.OriginalRef + ")\n"
			if historical.Len() == 0 {
				label = heading + label
			}
		}
		recordBytes := 4 + len(img.ImageData)
		textBytes := len(markdown) + historical.Len() + len(label)
		if !adocmedia.FitsBundle(textBytes, recordsBytes+recordBytes, len(images)+1, int(fresh.limit)) {
			limited = true
			return
		}
		historical.WriteString(label)
		retained[img.OriginalRef] = true
		images = append(images, img.ImageData)
		recordsBytes += recordBytes
	}
	// Consider already published images first. Equal hashes share a single
	// record, and matching current references retain their inline positions.
	for _, img := range previous {
		add(img, true)
	}
	var replacements []string
	for _, data := range fresh.data {
		img, err := adocmedia.ImageRef(data)
		if err != nil {
			return nil, false, err
		}
		add(img, false)
		if !retained[img.OriginalRef] {
			replacements = append(replacements, "![image]("+img.OriginalRef+")", "")
		}
	}
	if len(images) == 0 {
		// The caller rerenders text without any local image references.
		return nil, limited, nil
	}
	if len(replacements) != 0 {
		markdown = strings.NewReplacer(replacements...).Replace(markdown)
	}
	data, err := adocmedia.EncodeLimited(markdown+historical.String(), images, int(fresh.limit))
	return data, limited, err
}
