package adocmedia

import (
	"bytes"
	"context"
	"encoding/base64"
	"image"
	"image/color"
	"image/png"
	"os/exec"
	"strings"
	"testing"
)

func TestNativeSVGValidation(t *testing.T) {
	const open = `<svg xmlns="http://www.w3.org/2000/svg">`
	for _, tc := range []struct {
		name, document string
		valid          bool
	}{
		{"local drawing", open + `<path fill="url(#grad)"/></svg>`, true},
		{"external image", open + `<image href="https://example.org/img.png"/></svg>`, false},
		{"external style", open + `<path style="fill:url(https://example.org/a)"/></svg>`, false},
		{"active", open + `<script/></svg>`, false},
		{"truncated", open, false},
		{"doctype", `<!DOCTYPE svg>` + open + `</svg>`, false},
		{"unrelated root", `<html/>`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := staticSVG([]byte(tc.document)); got != tc.valid {
				t.Fatalf("accepted = %t", got)
			}
		})
	}
}

func TestNormalizeNativeRaster(t *testing.T) {
	var encoded bytes.Buffer
	if err := png.Encode(&encoded, image.NewNRGBA(image.Rect(0, 0, 2, 3))); err != nil {
		t.Fatal(err)
	}
	got, err := NormalizeNativeImage(context.Background(), encoded.Bytes())
	if err != nil || !bytes.Equal(encoded.Bytes(), got) {
		t.Fatal("raster did not pass through")
	}
}

func TestRenderNativeSVG(t *testing.T) {
	for _, tool := range []string{"ffmpeg", "prlimit"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skip("runtime requires " + tool)
		}
	}
	svg := []byte(`<svg xmlns="http://www.w3.org/2000/svg" width="33" height="44"><rect width="33" height="44" fill="red"/></svg>`)
	data, err := NormalizeNativeImage(context.Background(), svg)
	if err != nil {
		t.Fatal(err)
	}
	img, err := png.Decode(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if img.Bounds() != image.Rect(0, 0, 33, 44) || color.NRGBAModel.Convert(img.At(10, 10)) != (color.NRGBA{R: 255, A: 255}) {
		t.Fatal("incorrect size or color")
	}
}

func TestEmbeddedRasterValidation(t *testing.T) {
	var encoded bytes.Buffer
	if err := png.Encode(&encoded, image.NewNRGBA(image.Rect(0, 0, 2, 3))); err != nil {
		t.Fatal(err)
	}
	raw := "data:image/png;base64," + base64.StdEncoding.EncodeToString(encoded.Bytes())
	pixels := 6
	if !validateEmbeddedRaster(raw, &pixels) || pixels != 0 || validateEmbeddedRaster(raw, &pixels) {
		t.Fatal("unexpected embedded pixel budget")
	}
	for _, tc := range []struct {
		element, href string
		valid         bool
	}{
		{"image", raw, true}, {"use", raw, false}, {"image", strings.Replace(raw, "png", "jpeg", 1), false}, {"image", "data:image/svg+xml;base64,PHN2Zy8+", false}, {"image", raw + "!", false},
	} {
		in := `<svg xmlns="http://www.w3.org/2000/svg"><` + tc.element + ` href="` + tc.href + `"/></svg>`
		if staticSVG([]byte(in)) != tc.valid {
			t.Errorf("unexpected validation for %s, expected %t", tc.element, tc.valid)
		}
	}
}

func TestStripLegacySVGDeclaration(t *testing.T) {
	svg := `<svg xmlns="http://www.w3.org/2000/svg"/>`
	input := []byte(`<?xml version="1.0"?>` + "\n" + svg10Declaration + "\n" + svg)
	if got := strings.TrimSpace(string(stripKnownSVGProlog(input))); got != svg {
		t.Fatal("legacy declaration not stripped")
	}
	input = []byte(strings.TrimSuffix(svg10Declaration, ">") + " []>" + svg)
	if staticSVG(stripKnownSVGProlog(input)) {
		t.Fatal("accepted nonstandard declaration")
	}
}

func TestStaticDrawingStyles(t *testing.T) {
	for _, tc := range []struct {
		rules string
		valid bool
	}{
		{".cls-1{fill:#abc;stroke-width:1.5;font-family:'Source Sans 3';}", true},
		{".cls-2{fill:url(https://other.invalid/);}", false},
		{"@import 'x';.cls-1{fill:#fff}", false},
		{".cls-1{font-family:url(x)}", false},
		{".cls-1{fill:#fff}<script/>", false},
	} {
		src := `<svg xmlns="http://www.w3.org/2000/svg"><defs><style>` + tc.rules + `</style></defs></svg>`
		if got := staticSVG([]byte(src)); got != tc.valid {
			t.Errorf("got %t for %q", got, tc.rules)
		}
	}
}
