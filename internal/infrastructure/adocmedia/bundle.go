// Package adocmedia carries a native document's rendered text and its ordered
// image resources through the ordinary immutable file ingestion pipeline.
package adocmedia

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"image"
	// Register image decoders used by DecodeConfig.
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"unicode/utf8"

	"github.com/Tencent/WeKnora/internal/types"
	// Register the WebP decoder alongside the standard formats.
	_ "golang.org/x/image/webp"
)

// Native document media format and resource limits.
const (
	Extension          = "adocmedia"
	ContentType        = "application/vnd.weknora.adoc-media"
	MaxImageBytes      = 10 << 20
	MaxBundleBytes     = 160 << 20
	defaultBundleBytes = 128 << 20
	MaxImages          = 256
	IncompleteMetadata = "adoc_media_incomplete"
	maxTextBytes       = 16 << 20
	magic              = "WK-ADOC-MEDIA\x01"
)

var errInvalid = errors.New("invalid native document image bundle")

// ImageRef computes the only path permitted in a bundle. It cannot name a
// filesystem object or prescribe a storage key. The caller owns data.
func ImageRef(data []byte) (types.ImageRef, error) {
	if len(data) == 0 || len(data) > MaxImageBytes {
		return types.ImageRef{}, errInvalid
	}
	cfg, format, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil || cfg.Width <= 0 || cfg.Height <= 0 || cfg.Width > 32*1024*1024/cfg.Height {
		return types.ImageRef{}, errInvalid
	}
	switch format {
	case "png", "jpeg", "gif", "webp":
	default:
		return types.ImageRef{}, errInvalid
	}
	name := fmt.Sprintf("%x.%s", sha256.Sum256(data), format)
	return types.ImageRef{
		Filename: name, OriginalRef: "images/" + name,
		MimeType: "image/" + format, ImageData: data,
	}, nil
}

// Encode uses only length-prefixed uncompressed records. There are no archive
// paths, compression ratios, timestamps or transient download URLs.
func Encode(text string, images [][]byte) ([]byte, error) {
	return EncodeLimited(text, images, defaultBundleBytes)
}

// FitsBundle reports whether the text and image records fit the encoded bundle.
// recordsBytes includes the four-byte length of each image record.
func FitsBundle(textBytes, recordsBytes, imageCount, limit int) bool {
	return textBytes <= maxTextBytes && imageCount <= MaxImages &&
		len(magic)+4+textBytes+recordsBytes <= min(limit, MaxBundleBytes)
}

// EncodeLimited includes text and all framing in the per-document ceiling.
func EncodeLimited(text string, images [][]byte, limit int) ([]byte, error) {
	limit = min(limit, MaxBundleBytes)
	if !FitsBundle(len(text), 0, len(images), limit) || !utf8.ValidString(text) {
		return nil, errInvalid
	}
	size := len(magic) + 4 + len(text)
	for _, data := range images {
		if len(data) == 0 || len(data) > MaxImageBytes || len(data)+4 > limit-size {
			return nil, errInvalid
		}
		size += len(data) + 4
	}
	buf := make([]byte, 0, size)
	buf = append(buf, magic...)
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(text)))
	buf = append(buf, text...)
	for _, data := range images {
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(data)))
		buf = append(buf, data...)
	}
	return buf, nil
}

func readRecord(buf []byte, limit int) (data, rest []byte, err error) {
	if len(buf) < 4 {
		return nil, nil, errInvalid
	}
	n := uint64(binary.BigEndian.Uint32(buf[:4]))
	buf = buf[4:]
	if n > uint64(limit) || n > uint64(len(buf)) {
		return nil, nil, errInvalid
	}
	return buf[:n], buf[n:], nil
}

// Decode validates the bundle and extracts its text and image references.
func Decode(buf []byte) (*types.ReadResult, error) {
	if len(buf) > MaxBundleBytes || !bytes.HasPrefix(buf, []byte(magic)) {
		return nil, errInvalid
	}
	text, buf, err := readRecord(buf[len(magic):], maxTextBytes)
	if err != nil || !utf8.Valid(text) {
		return nil, errInvalid
	}
	result := &types.ReadResult{MarkdownContent: string(text)}
	for len(buf) > 0 {
		if len(result.ImageRefs) >= MaxImages {
			return nil, errInvalid
		}
		data, rest, err := readRecord(buf, MaxImageBytes)
		if err != nil {
			return nil, err
		}
		ref, err := ImageRef(data)
		if err != nil {
			return nil, err
		}
		result.ImageRefs = append(result.ImageRefs, ref)
		buf = rest
	}
	return result, nil
}
