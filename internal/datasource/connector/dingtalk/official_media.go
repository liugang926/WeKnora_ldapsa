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

	"github.com/google/uuid"
)

// Domestic document MCP product endpoint published in the official DWS
// internal/syncdata/endpoints.go. The source cannot override the host or path.
const officialDocGateway = "https://mcp-gw.dingtalk.com/server/" +
	"91e17caf44f6ca1ed9c6ce614221a518ac93300ece63ca8d7e9b133f912e0607"

// officialMedia is local to one document read. Callers must have already
// authorized and read that node through the source's application credentials.
type officialMedia struct {
	nodeID string
	token  string
	http   *http.Client
	refs   map[string]string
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
		return "", errors.New("official document media authorization is not configured")
	}
	if m.refs == nil {
		refs, err := m.index(ctx)
		if err != nil {
			return "", err
		}
		m.refs = refs
	}
	id := m.refs[src]
	if id == "" {
		return "", errors.New("official document blocks lack an unambiguous matching media resource")
	}
	data, err := m.call(ctx, "download_doc_attachment", map[string]any{"nodeId": m.nodeID, "resourceId": id})
	if err != nil {
		return "", err
	}
	if headers, ok := data["headers"].(map[string]any); ok && len(headers) != 0 {
		return "", errors.New("official document media requires unsupported storage headers")
	}
	for _, key := range []string{"downloadUrl", "resourceUrl", "imageUrl", "url"} {
		raw, _ := data[key].(string)
		u, err := url.Parse(raw)
		if err == nil && u.Scheme == "https" && u.User == nil && u.Hostname() != "" {
			return raw, nil
		}
	}
	return "", errors.New("official document media did not return a secure download URL")
}

func (m *officialMedia) index(ctx context.Context) (map[string]string, error) {
	const pageSize = 50
	refs := make(map[string]string)
	for start := 0; start < 5000; start += pageSize {
		data, err := m.call(ctx, "list_document_blocks", map[string]any{
			"nodeId": m.nodeID, "format": "element", "startIndex": start, "endIndex": start + pageSize - 1,
		})
		if err != nil {
			return nil, err
		}
		blocks, ok := data["blocks"].([]any)
		if !ok {
			return nil, errors.New("official document media response has no block list")
		}
		if err := collectOfficialMedia(blocks, refs, 0); err != nil {
			return nil, err
		}
		if more, known := data["hasMore"].(bool); known {
			if !more {
				return refs, nil
			}
			if len(blocks) != pageSize {
				return nil, errors.New("inconsistent official document media pagination")
			}
		} else if len(blocks) < pageSize {
			return refs, nil
		}
	}
	return nil, errors.New("official document media exceeds block limit")
}

func collectOfficialMedia(value any, refs map[string]string, depth int) error {
	if depth > 64 || len(refs) > 5000 {
		return errors.New("official document media index exceeds limit")
	}
	switch v := value.(type) {
	case []any:
		for _, child := range v {
			if err := collectOfficialMedia(child, refs, depth+1); err != nil {
				return err
			}
		}
	case map[string]any:
		id, _ := v["resourceId"].(string)
		if parsed, err := uuid.Parse(id); err == nil && parsed.String() == strings.ToLower(id) {
			for _, key := range []string{"src", "resourceUrl", "imageUrl"} {
				src, _ := v[key].(string)
				if strings.HasPrefix(src, "/core/api/resources/img/") {
					if previous, seen := refs[src]; seen && previous != id {
						refs[src] = "" // permanent ambiguity for this fetch
					} else {
						refs[src] = id
					}
				}
			}
		}
		for _, child := range v {
			if err := collectOfficialMedia(child, refs, depth+1); err != nil {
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
	defer resp.Body.Close()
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
	for i := 0; i < 8; i++ {
		inner, ok := data["result"].(map[string]any)
		if !ok {
			inner, ok = data["data"].(map[string]any)
		}
		if !ok {
			return data, nil
		}
		data = inner
	}
	return nil, errors.New("invalid official document media wrapper")
}
