package adocmedia

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/xml"
	"errors"
	"image"
	"io"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// NormalizeNativeImage retains supported raster bytes exactly. Static SVG
// attachments are rasterized before they can enter a bundle or reach a browser.
func NormalizeNativeImage(ctx context.Context, data []byte) ([]byte, error) {
	if _, err := ImageRef(data); err == nil {
		return data, nil
	}
	if len(data) == 0 || len(data) > MaxImageBytes {
		return nil, errInvalid
	}
	data = stripKnownSVGProlog(data)
	if !staticSVG(data) {
		return nil, errInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	// Debian's ffmpeg uses librsvg. A pipe supplies no base URI for relative
	// resources. Bound the decoder process as well as the returned PNG bytes.
	cmd := exec.CommandContext(ctx, "prlimit", "--as=2147483648", "--cpu=10", "--", "ffmpeg", "-nostdin", "-v", "error", "-max_alloc", "134217728", "-protocol_whitelist", "pipe", "-threads", "1", "-f", "image2pipe", "-frame_size", strconv.Itoa(len(data)), "-c:v", "librsvg", "-i", "pipe:0", "-frames:v", "1", "-threads", "1", "-c:v", "png", "-f", "image2pipe", "pipe:1")
	cmd.Stdin = bytes.NewReader(data)
	var output limitedPNG
	cmd.Stdout = &output
	if err := cmd.Run(); err != nil {
		return nil, errors.New("native SVG rasterization failed")
	}
	encoded := output.Bytes()
	ref, err := ImageRef(encoded)
	if err != nil || ref.MimeType != "image/png" {
		return nil, errInvalid
	}
	return encoded, nil
}

// Remove only the literal public declaration emitted by the legacy SVG
// exporter, before both XML validation and rendering. No DTD is loaded.
const svg10Declaration = `<!DOCTYPE svg PUBLIC "-//W3C//DTD SVG 1.0//EN" "http://www.w3.org/TR/2001/REC-SVG-20010904/DTD/svg10.dtd">`

func stripKnownSVGProlog(data []byte) []byte {
	head := bytes.TrimSpace(data)
	if bytes.HasPrefix(head, []byte("<?xml ")) {
		_, tail, ok := bytes.Cut(head, []byte("?>"))
		if !ok {
			return data
		}
		head = bytes.TrimSpace(tail)
	}
	if tail, ok := bytes.CutPrefix(head, []byte(svg10Declaration)); ok {
		return tail
	}
	return data
}

type limitedPNG struct{ buf bytes.Buffer }

func (w *limitedPNG) Write(p []byte) (int, error) {
	if len(p) > MaxImageBytes-w.buf.Len() {
		return 0, errInvalid
	}
	return w.buf.Write(p)
}
func (w *limitedPNG) Bytes() []byte { return w.buf.Bytes() }

func staticSVG(data []byte) bool {
	d := xml.NewDecoder(bytes.NewReader(data))
	depth, elements := 0, 0
	remainingRasterPixels := 32 * 1024 * 1024
	for {
		tok, err := d.Token()
		if err == io.EOF {
			return elements > 0 && depth == 0
		}
		if err != nil {
			return false
		}
		switch v := tok.(type) {
		case xml.StartElement:
			if depth == 0 && (elements != 0 || v.Name.Local != "svg" || v.Name.Space != "http://www.w3.org/2000/svg") {
				return false
			}
			depth++
			elements++
			if depth > 128 || elements > 100000 {
				return false
			}
			switch strings.ToLower(v.Name.Local) {
			case "script", "foreignobject", "animate", "animatetransform", "animatemotion", "set":
				return false
			}
			for _, a := range v.Attr {
				key := strings.ToLower(a.Name.Local)
				if key == "href" && strings.HasPrefix(a.Value, "data:") {
					if v.Name.Local != "image" || v.Name.Space != "http://www.w3.org/2000/svg" || (a.Name.Space != "" && a.Name.Space != "http://www.w3.org/1999/xlink") || !validateEmbeddedRaster(a.Value, &remainingRasterPixels) {
						return false
					}
					continue
				}
				value := strings.ToLower(strings.TrimSpace(a.Value))
				if strings.HasPrefix(key, "on") || key == "base" || (key == "href" && !strings.HasPrefix(value, "#")) || strings.Contains(value, "@import") || strings.Contains(value, "\\") {
					return false
				}
				for {
					_, rest, found := strings.Cut(value, "url(")
					if !found {
						break
					}
					target, end, ok := strings.Cut(rest, ")")
					if !ok || !strings.HasPrefix(strings.Trim(strings.TrimSpace(target), "'\""), "#") {
						return false
					}
					value = end
				}
			}
			if strings.EqualFold(v.Name.Local, "style") {
				if v.Name.Local != "style" || v.Name.Space != "http://www.w3.org/2000/svg" || !readDrawingStyles(d, v.Name) {
					return false
				}
				depth--
			}
		case xml.EndElement:
			depth--
		case xml.Directive:
			return false
		case xml.ProcInst:
			if v.Target != "xml" || elements > 0 {
				return false
			}
		case xml.CharData:
			if depth == 0 && len(bytes.TrimSpace(v)) != 0 {
				return false
			}
		}
	}
}

// Validate embedded raster data before passing the SVG to librsvg. The pixel
// budget applies across the document, including repeated embedded resources.
func validateEmbeddedRaster(value string, remainingPixels *int) bool {
	header, payload, ok := strings.Cut(value, ",")
	if !ok || len(payload) == 0 || base64.StdEncoding.DecodedLen(len(payload)) > MaxImageBytes {
		return false
	}
	switch header {
	case "data:image/png;base64", "data:image/jpeg;base64":
	default:
		return false
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(payload)
	if err != nil {
		return false
	}
	cfg, format, err := image.DecodeConfig(bytes.NewReader(raw))
	if err != nil || header != "data:image/"+format+";base64" || cfg.Width <= 0 || cfg.Height <= 0 || cfg.Width > *remainingPixels/cfg.Height {
		return false
	}
	if _, _, err := image.Decode(bytes.NewReader(raw)); err != nil {
		return false
	}
	*remainingPixels -= cfg.Width * cfg.Height
	return true
}

var drawingClass = regexp.MustCompile(`^\.cls-[0-9]{1,6}$`)
var drawingColor = regexp.MustCompile(`^#(?:[0-9A-Fa-f]{3}|[0-9A-Fa-f]{6})$`)
var drawingNumber = regexp.MustCompile(`^-?(?:[0-9]{1,6}(?:\.[0-9]{1,8})?|\.[0-9]{1,8})$`)
var drawingFont = regexp.MustCompile(`^[\pL\pN -]{1,80}$`)

// Exported diagrams use simple class rules. Parse that grammar in full so
// active CSS, URLs, nested rules and escape sequences cannot enter librsvg.
func readDrawingStyles(d *xml.Decoder, name xml.Name) bool {
	var css strings.Builder
	for {
		tok, err := d.Token()
		if err != nil {
			return false
		}
		switch v := tok.(type) {
		case xml.CharData:
			if css.Len()+len(v) > 128*1024 {
				return false
			}
			css.Write(v)
		case xml.EndElement:
			return v.Name == name && validDrawingRules(css.String())
		default:
			return false
		}
	}
}
func validDrawingRules(css string) bool {
	for css = strings.TrimSpace(css); css != ""; css = strings.TrimSpace(css) {
		selector, rest, ok := strings.Cut(css, "{")
		if !ok || !drawingClass.MatchString(strings.TrimSpace(selector)) {
			return false
		}
		var block string
		block, css, ok = strings.Cut(rest, "}")
		if !ok {
			return false
		}
		for _, decl := range strings.Split(block, ";") {
			if strings.TrimSpace(decl) == "" {
				continue
			}
			key, value, ok := strings.Cut(decl, ":")
			if !ok {
				return false
			}
			value = strings.TrimSpace(value)
			switch strings.TrimSpace(key) {
			case "fill", "stroke":
				if value != "none" && !drawingColor.MatchString(value) {
					return false
				}
			case "fill-rule":
				if value != "evenodd" && value != "nonzero" {
					return false
				}
			case "stroke-linecap", "stroke-linejoin":
				if value != "round" {
					return false
				}
			case "font-size", "stroke-width", "letter-spacing":
				if !drawingNumber.MatchString(value) {
					return false
				}
			case "font-family":
				if len(value) >= 2 && value[0] == '\'' && value[len(value)-1] == '\'' {
					value = value[1 : len(value)-1]
				}
				if !drawingFont.MatchString(value) {
					return false
				}
			default:
				return false
			}
		}
	}
	return true
}
