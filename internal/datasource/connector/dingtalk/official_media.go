package dingtalk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Domestic document MCP product endpoint published in the official DWS
// internal/syncdata/endpoints.go. The source cannot override the host or path.
const officialDocGateway = "https://mcp-gw.dingtalk.com/server/" +
	"91e17caf44f6ca1ed9c6ce614221a518ac93300ece63ca8d7e9b133f912e0607"

// officialMedia is local to one document read. Callers must have already
// authorized and read that node through the source's application credentials.
type officialMedia struct {
	nodeID  string
	token   string
	http    *http.Client
	refs    map[string]string
	missing bool
}

func newOfficialMedia(nodeID, token string) *officialMedia {
	if nodeID == "" || token == "" {
		return nil
	}
	return &officialMedia{nodeID: nodeID, token: token, http: &http.Client{
		Timeout: 30 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}}
}

// resolve converts an exact image src seen in BOTH the OpenAPI and the MCP
// response for this node into a transient signed URL. No URL is a durable ID.
func (m *officialMedia) resolve(ctx context.Context, src string) (string, error) {
	if m == nil {
		return "", ErrNativeMediaAuthorization
	}
	if m.refs == nil {
		refs, err := m.index(ctx)
		if err != nil {
			return "", err
		}
		m.refs = refs
	}
	id := m.refs[src]
	if _, known := m.refs[src]; !known && m.missing {
		return "", errNeedsComplete
	}
	if id == "" {
		return "", errors.New("official document blocks lack an unambiguous matching media resource")
	}
	return m.attachmentURL(ctx, id)
}

func (m *officialMedia) attachmentURL(ctx context.Context, id string) (string, error) {
	if id == "" || len(id) > 4096 {
		return "", errors.New("invalid official image resource")
	}
	data, err := m.call(ctx, "download_doc_attachment", map[string]any{"nodeId": m.nodeID, "resourceId": id})
	if err != nil {
		return "", err
	}
	var address string
	err = walkOfficialMedia(data, m.nodeID, 0, func(record map[string]any) error {
		if h := record["headers"]; h != nil {
			if headers, ok := h.(map[string]any); !ok || len(headers) != 0 {
				return errors.New("official document media requires unsupported storage headers")
			}
		}
		for _, key := range []string{"downloadUrl", "resourceUrl", "imageUrl", "url"} {
			raw, _ := record[key].(string)
			if raw == "" {
				continue
			}
			u, err := url.Parse(raw)
			if err != nil || u.Scheme != "https" || u.User != nil || u.Hostname() == "" {
				return errors.New("invalid official document media download URL")
			}
			if address != "" && address != raw {
				return errors.New("ambiguous official document media download URL")
			}
			address = raw
			break
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	if address == "" {
		return "", errors.New("official document media did not return a secure download URL")
	}
	return address, nil
}

func (m *officialMedia) index(ctx context.Context) (map[string]string, error) {
	// DWS media-list requests the native element tree in one tools/call.
	data, err := m.call(ctx, "list_document_blocks", map[string]any{"nodeId": m.nodeID, "format": "element"})
	if err != nil {
		return nil, err
	}
	refs := make(map[string]string)

	err = walkOfficialMedia(data, m.nodeID, 0, func(record map[string]any) error {
		if im, ok := record["image"].(map[string]any); ok {
			if src, _ := im["src"].(string); strings.HasPrefix(src, "/core/api/resources/img/") && im["resourceId"] == nil {
				m.missing = true
			}
		}
		return collectOfficialMedia(record, refs)
	})
	return refs, err
}

// Complete content carries the resourceId on the same JSONML img node as
// its source and keeps items inside structures omitted by the element view.
func (m *officialMedia) completeContent(ctx context.Context) ([]byte, error) {
	payload, err := m.call(ctx, "get_document_content", map[string]any{"nodeId": m.nodeID, "format": "jsonml"})
	if err != nil {
		return nil, err
	}
	if payload["success"] != true || payload["nodeId"] != m.nodeID {
		return nil, errors.New("official document content does not match requested node")
	}
	raw, _ := payload["jsonml"].(string)
	if raw == "" {
		return nil, errors.New("missing official document content")
	}
	return []byte(raw), nil
}

func collectOfficialMedia(record map[string]any, refs map[string]string) error {
	id, _ := record["resourceId"].(string)
	if strings.TrimSpace(id) == "" || len(id) > 4096 {
		return nil
	}
	for _, key := range []string{"src", "resourceUrl", "imageUrl", "downloadUrl"} {
		src, _ := record[key].(string)
		if !strings.HasPrefix(src, "/core/api/resources/img/") {
			continue
		}
		if previous, seen := refs[src]; seen && previous != id {
			refs[src] = "" // permanent ambiguity for this fetch
		} else {
			refs[src] = id
		}
		if len(refs) > 5000 {
			return errors.New("official document media index exceeds limit")
		}
	}
	return nil
}

// Keep the complete response tree so a wrapper's node or required headers cannot be discarded.
func walkOfficialMedia(value any, node string, depth int, visit func(map[string]any) error) error {
	if depth > 64 {
		return errors.New("official document media response exceeds nesting limit")
	}
	switch v := value.(type) {
	case []any:
		for _, child := range v {
			if err := walkOfficialMedia(child, node, depth+1, visit); err != nil {
				return err
			}
		}
	case map[string]any:
		if id, present := v["nodeId"]; present && id != node {
			return errors.New("official document media node mismatch")
		}
		if err := visit(v); err != nil {
			return err
		}
		for _, child := range v {
			if err := walkOfficialMedia(child, node, depth+1, visit); err != nil {
				return err
			}
		}
	}
	return nil
}

// DWS uses JSON-RPC tools/call over HTTPS and returns a JSON object in
// result.content[].text. The dedicated MCP bearer stays on the fixed gateway.
func (m *officialMedia) call(ctx context.Context, name string, args map[string]any) (map[string]any, error) {
	body, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": map[string]any{"name": name, "arguments": args},
	})
	if err != nil {
		return nil, errors.New("invalid official document media request")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, officialDocGateway, bytes.NewReader(body))
	if err != nil {
		return nil, errors.New("invalid official document media endpoint")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Bearer "+m.token)
	req.Header.Set("x-user-access-token", m.token)
	resp, err := m.http.Do(req)
	if err != nil {
		return nil, errors.New("official document media gateway unavailable")
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return nil, ErrNativeMediaAuthorization
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("official document media gateway rejected request (HTTP %d)", resp.StatusCode)
	}
	raw, err := readLimited(resp.Body, 4<<20)
	var envelope struct {
		ID      int
		JSONRPC string
		Error   json.RawMessage
		Result  struct {
			IsError           bool
			StructuredContent map[string]any
			Content           []struct{ Type, Text string }
		}
	}
	if err != nil || json.Unmarshal(raw, &envelope) != nil || envelope.ID != 3 || envelope.JSONRPC != "2.0" ||
		(len(envelope.Error) != 0 && string(envelope.Error) != "null") || envelope.Result.IsError {
		return nil, errors.New("invalid or unsuccessful official document media response")
	}
	data := envelope.Result.StructuredContent
	if data == nil {
		if len(envelope.Result.Content) != 1 {
			return nil, errors.New("invalid official document media payload")
		}
		part := envelope.Result.Content[0]
		if part.Type != "text" || json.Unmarshal([]byte(part.Text), &data) != nil {
			return nil, errors.New("invalid official document media content")
		}
	}
	return data, nil
}
