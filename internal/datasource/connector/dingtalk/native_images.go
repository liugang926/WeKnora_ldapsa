package dingtalk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/Tencent/WeKnora/internal/common"
	"github.com/Tencent/WeKnora/internal/infrastructure/adocmedia"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/utils"
)

// An ID is scoped to the document being read. URLs carried by an image may
// be transient; neither their credentials nor their spelling identify an image.
type imageLocation struct {
	ResourceID  string `json:"resourceId"`
	Src         string `json:"src"`
	ResourceURL string `json:"resourceUrl"`
	ImageURL    string `json:"imageUrl"`
	DownloadURL string `json:"downloadUrl"`
}

func (loc imageLocation) or(other imageLocation) imageLocation {
	if loc.ResourceID == "" {
		loc.ResourceID = other.ResourceID
	}
	if loc.address() == "" {
		loc.Src = other.address()
	}
	return loc
}

func (loc imageLocation) address() string {
	for _, s := range []string{loc.Src, loc.ResourceURL, loc.ImageURL, loc.DownloadURL} {
		if s != "" {
			return s
		}
	}
	return ""
}

// ErrNativeMediaAuthorization indicates that the source needs a DingTalk media grant.
var ErrNativeMediaAuthorization = errors.New("native image requires an authorized media reader")

type nativeImages struct {
	occurrences int
	fetch       func(imageLocation, int64) ([]byte, error)
	byLocation  map[imageLocation]string
	byPath      map[string]bool
	data        [][]byte
	limit       int64
	omit        bool
	size        int
	err         error
}

func (state *renderState) image(loc imageLocation) string {
	if state.images == nil {
		if s, ok := safeURL(loc.address()); ok {
			return fmt.Sprintf("![image](%s)", s)
		}
		return ""
	}
	state.images.occurrences++
	if state.images.omit {
		return ""
	}
	if loc.ResourceID == "" && loc.address() == "" {
		if state.images.err == nil {
			state.images.err = errors.New("missing native image source")
		}
		state.warnings["image_source_unavailable"] = struct{}{}
		return ""
	}
	n := state.images
	if n.err != nil {
		return ""
	}
	if loc.ResourceID != "" {
		loc = imageLocation{ResourceID: loc.ResourceID}
	}
	if ref, ok := n.byLocation[loc]; ok {
		return ref
	}
	if len(n.byLocation) >= adocmedia.MaxImages {
		n.err = errors.New("native document image limit exceeded")
		return ""
	}
	budget := min(int64(adocmedia.MaxImageBytes), n.limit-int64(n.size)-4)
	if budget <= 0 {
		n.err = errors.New("native document image byte limit exceeded")
		return ""
	}
	data, err := n.fetch(loc, budget)
	if err != nil {
		n.err = err
		return ""
	}
	img, err := adocmedia.ImageRef(data)
	if err != nil {
		n.err = errors.New("unreadable native document image")
		return ""
	}
	if n.byPath == nil {
		n.byPath = make(map[string]bool)
		n.byLocation = make(map[imageLocation]string)
	}
	if int64(len(data)) > budget {
		n.err = errDocumentTooLarge
		return ""
	}
	// Distinct locations consume the transfer budget even for identical pixels.
	n.size += len(data) + 4
	if !n.byPath[img.OriginalRef] {
		n.byPath[img.OriginalRef] = true
		n.data = append(n.data, data)
	}
	ref := "![image](" + img.OriginalRef + ")"
	n.byLocation[loc] = ref
	return ref
}

func (c *client) nativeImageReader(ctx context.Context, docID string) *nativeImages {
	official := newOfficialMedia(docID, c.officialMediaToken)
	var httpClient *http.Client
	limit := min(int64(adocmedia.MaxBundleBytes), c.maxDownloadBytes())
	return &nativeImages{limit: limit, fetch: func(loc imageLocation, limit int64) ([]byte, error) {
		address := loc.address()
		limit = min(limit, c.maxDownloadBytes())
		if loc.ResourceID != "" {
			if loc.ResourceID == "." || loc.ResourceID == ".." || strings.ContainsAny(loc.ResourceID, "/\\?#%") {
				return nil, errors.New("invalid document image resource ID")
			}
			var result struct {
				Success bool `json:"success"`
				Result  struct {
					DownloadURL string `json:"downloadUrl"`
					Size        int64  `json:"size"`
				} `json:"result"`
			}
			path := "/v1.0/doc/docs/resources/" + url.PathEscape(docID) + "/" +
				url.PathEscape(loc.ResourceID) + "/downloadInfo?" + url.Values{"operatorId": {c.operator}}.Encode()
			if err := c.doJSON(ctx, http.MethodGet, path, nil, true, &result); err != nil {
				var apiErr *apiError
				if errors.As(err, &apiErr) {
					return nil, fmt.Errorf("DingTalk document image lookup rejected (HTTP %d)", apiErr.status)
				}
				return nil, errors.New("DingTalk document image lookup failed")
			}
			if !result.Success {
				return nil, errors.New("DingTalk document image lookup failed")
			}
			if result.Result.Size > limit {
				return nil, errDocumentTooLarge
			}
			address = result.Result.DownloadURL
		}
		if loc.ResourceID == "" && strings.HasPrefix(address, "/core/api/resources/img/") {
			if provider, ok := ctx.Value(mediaTokenProviderKey{}).(func(context.Context) (string, error)); ok {
				token, err := provider(ctx)
				if err != nil {
					return nil, err
				}
				if token != "" && (official == nil || token != official.token) {
					official = newOfficialMedia(docID, token)
				}
			}
			resolved, err := official.resolve(ctx, address)
			if err != nil {
				return nil, err
			}
			address = resolved
		}
		dest, err := url.Parse(address)
		if err != nil || dest.Hostname() == "" || dest.User != nil ||
			(dest.Scheme != "https" && (loc.ResourceID != "" || dest.Scheme != "http" || dest.RawQuery != "")) {
			return nil, errors.New("invalid document image location")
		}
		if httpClient == nil {
			httpClient = utils.NewSSRFSafeHTTPClient(utils.SSRFSafeHTTPClientConfig{
				Timeout: 30 * time.Second, MaxRedirects: 3, SameOriginRedirectsOnly: true,
			})
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
		if err != nil {
			return nil, errors.New("invalid document image location")
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			return nil, errors.New("could not fetch document image")
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Range") != "" {
			return nil, fmt.Errorf("document image download rejected (HTTP %d)", resp.StatusCode)
		}
		if resp.ContentLength > limit {
			return nil, errDocumentTooLarge
		}
		data, err := readLimited(resp.Body, limit)
		if err != nil {
			return nil, errors.New("incomplete or oversized document image")
		}
		return data, nil
	}}
}

func renderFetchedADOC(
	ctx context.Context, api dingTalkAPI, sourceResourceID, workspaceID string,
	doc node, folders []string, blocks []json.RawMessage,
) (types.FetchedItem, error) {
	n := api.nativeImageReader(ctx, doc.ID)
	rendered := renderDocumentWithImages(doc.title(), blocks, n, doc.ID)
	if ctx.Err() != nil {
		return types.FetchedItem{}, ctx.Err()
	}
	var data []byte
	if n != nil && n.err == nil && len(n.data) > 0 {
		data, n.err = adocmedia.EncodeLimited(rendered.Markdown, n.data, int(n.limit))
	}
	incomplete := n != nil && n.err != nil
	var priorDigest string
	if incomplete {
		var galleryWarning string
		if read, ok := ctx.Value(priorGalleryKey{}).(PriorGalleryReader); ok {
			digest, previous, err := read(ctx, doc.ID, workspaceID, sourceResourceID)
			if err != nil {
				return types.FetchedItem{}, err
			}
			priorDigest = digest
			if digest != "" && previous == nil {
				galleryWarning = "previous_gallery_scope_changed"
			}
			if len(previous) > 0 || len(n.data) > 0 {
				var limited bool
				data, limited, err = historicalGallery(rendered.Markdown, n, previous)
				if err != nil {
					return types.FetchedItem{}, err
				}
				if limited {
					galleryWarning = "previous_gallery_budget_exceeded"
				}
			}
		}
		// Strip even successful image references when falling back to plain Markdown.
		if data == nil {
			rendered = renderDocumentWithImages(doc.title(), blocks, &nativeImages{omit: true}, doc.ID)
		}
		if galleryWarning != "" {
			rendered.UnknownTypes = append(rendered.UnknownTypes, galleryWarning)
		}
		rendered.UnknownTypes = append(rendered.UnknownTypes, "image_import_incomplete")
		reason := "image_import_incomplete"
		if errors.Is(n.err, ErrNativeMediaAuthorization) {
			reason = "image_authorized_reader_required"
			rendered.UnknownTypes = append(rendered.UnknownTypes, reason)
		}
		common.PipelineWarn(ctx, "DingTalkConnector", "native_images_omitted", map[string]interface{}{
			"node_id": doc.ID, "reason": reason, "occurrences": n.occurrences,
		})
		if data == nil && int64(len(rendered.Markdown)) > n.limit {
			return types.FetchedItem{}, errDocumentTooLarge
		}
	}
	warnUnknownBlockTypes(ctx, doc, rendered)
	item := fetchedDocument(sourceResourceID, workspaceID, doc, rendered, folders)
	if priorDigest != "" {
		item.OriginalArtifact = priorGalleryPublication(priorDigest)
	}
	if incomplete {
		item.Metadata[adocmedia.IncompleteMetadata] = "true"
		item.Metadata["adoc_images_omitted"] = strconv.Itoa(n.occurrences)
	}
	if data != nil {
		item.Content = data
		item.ContentType = adocmedia.ContentType
		item.FileName = strings.TrimSuffix(item.FileName, ".md") + "." + adocmedia.Extension
	}
	return item, nil
}
