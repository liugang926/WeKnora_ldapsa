package dingtalk

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/Tencent/WeKnora/internal/types"
)

const (
	videoManifestKey = "adoc_video_attachments"
	videoPathKey     = "adoc_video_document_path"
)

var errVideoUnavailable = errors.New("DingTalk video is no longer available in the selected source")

type videoAttachment struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	resource string
}

func galleryVideo(a attachmentBlock) (videoAttachment, bool) {
	if !isVideoAttachment(a) || strings.TrimSpace(a.Name) == "" || !validDocResourceID(a.ResourceID) {
		return videoAttachment{}, false
	}
	return videoAttachment{ID: artifactHash([]byte(a.ResourceID)), Name: oneLine(a.Name), resource: a.ResourceID}, true
}

func validDocResourceID(s string) bool {
	return len(s) <= 4096 && validateExternalID("resource", s) == nil && s != "." && s != ".." &&
		!strings.ContainsAny(s, "/\\?#%")
}

// ResolvePublishedVideo checks the current selected hierarchy and the live document
// attachment before exchanging its real resource ID for a short-lived playback URL.
func ResolvePublishedVideo(
	ctx context.Context, cfg *types.DataSourceConfig, doc *types.Knowledge, nodeID, key string,
) (string, error) {
	raw, err := hex.DecodeString(key)
	if err != nil || len(raw) != 32 || doc == nil || cfg == nil {
		return "", errVideoUnavailable
	}
	meta := doc.GetMetadata()
	var published []videoAttachment
	if json.Unmarshal([]byte(meta[videoManifestKey]), &published) != nil ||
		!slices.ContainsFunc(published, func(v videoAttachment) bool { return v.ID == key }) {
		return "", errVideoUnavailable
	}
	path, scope := meta[videoPathKey], meta["source_resource_id"]
	if !selectedVideoPath(cfg.ResourceIDs, scope, path, nodeID) {
		return "", errVideoUnavailable
	}
	parsed, err := parseConfig(cfg)
	if err != nil {
		return "", err
	}
	c := newClient(parsed)
	workspaces, err := c.listWorkspaces(ctx)
	if err != nil {
		return "", errVideoUnavailable
	}
	selections, failures, err := resolveSyncScopes(ctx, c, workspaces, []string{path}, parseDocumentSettings(cfg))
	if err != nil || len(failures) != 0 || len(selections) != 1 ||
		selections[0].Document == nil || !selections[0].Document.isOnlineDocument() {
		return "", errVideoUnavailable
	}
	blocks, err := c.documentBlocks(ctx, nodeID)
	if err != nil {
		return "", errVideoUnavailable
	}
	for _, v := range renderDocumentWithImages("", blocks, nil, nodeID).videos {
		if v.ID == key {
			return c.videoDownloadURL(ctx, nodeID, v.resource)
		}
	}
	return "", errVideoUnavailable
}

func selectedVideoPath(selected []string, scope, path, nodeID string) bool {
	if !slices.Contains(selected, scope) {
		return false
	}
	parent, err := decodeResourceReference(scope)
	if err != nil {
		return false
	}
	target, err := decodeResourceReference(path)
	if err != nil || nodeID == "" || target.NodeID != nodeID || target.WorkspaceID != parent.WorkspaceID {
		return false
	}
	if parent.NodeID == "" {
		return true
	}
	if parent.NodeID == nodeID {
		return slices.Equal(parent.Ancestors, target.Ancestors)
	}
	n := len(parent.Ancestors)
	return len(target.Ancestors) > n && slices.Equal(parent.Ancestors, target.Ancestors[:n]) &&
		target.Ancestors[n] == parent.NodeID
}

func (c *client) videoDownloadURL(ctx context.Context, nodeID, resourceID string) (string, error) {
	var reply struct {
		Success bool
		Result  struct{ DownloadURL string }
	}
	endpoint := "/v1.0/doc/docs/resources/" + url.PathEscape(nodeID) + "/" +
		url.PathEscape(resourceID) + "/downloadInfo?" +
		url.Values{"operatorId": {c.operator}}.Encode()
	if err := c.doJSON(ctx, http.MethodGet, endpoint, nil, true, &reply); err != nil || !reply.Success {
		return "", errVideoUnavailable
	}
	u, err := url.Parse(reply.Result.DownloadURL)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Fragment != "" || u.Port() != "" {
		return "", errVideoUnavailable
	}
	host := strings.ToLower(u.Hostname())
	if !strings.HasSuffix(host, ".aliyuncs.com") && !strings.HasSuffix(host, ".dingtalk.com") {
		return "", errVideoUnavailable
	}
	return u.String(), nil
}
