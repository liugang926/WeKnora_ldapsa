package dingtalk

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/Tencent/WeKnora/internal/types"
)

type officialTestTransport func(*http.Request) (*http.Response, error)

func (f officialTestTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestOfficialMediaBindsSourceAndNode(t *testing.T) {
	const src = "/core/api/resources/img/test"
	const id = "resource-1"
	m := newOfficialMedia("permitted-node", "dedicated-test-token")
	calls := 0
	m.http.Transport = officialTestTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.String() != officialDocGateway || req.Header.Get("x-user-access-token") != m.token {
			t.Fatal("authorization target")
		}
		var rpc struct {
			Params struct {
				Name      string
				Arguments map[string]any
			}
		}
		if err := json.NewDecoder(req.Body).Decode(&rpc); err != nil {
			t.Fatal(err)
		}
		args := rpc.Params.Arguments
		if args["nodeId"] != "permitted-node" {
			t.Fatal("wrong node")
		}
		var payload string
		switch rpc.Params.Name {
		case "list_document_blocks":
			if args["format"] != "element" || len(args) != 2 {
				t.Fatal("expected element format")
			}
			payload = `{"result":{"elements":[{"element":{"image":{"src":"` + src + `","resourceId":"` + id + `"}}}]}}`
		case "download_doc_attachment":
			if args["resourceId"] != id {
				t.Fatal("unbound attachment")
			}
			payload = `{"attachment":{"result":{"downloadUrl":"https://media.example.test/image.png"}}}`
		default:
			t.Fatal("unexpected call")
		}
		calls++
		wire, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 3, "result": map[string]any{
			"content": []map[string]string{{"type": "text", "text": payload}},
		}})
		if err != nil {
			t.Fatal(err)
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(string(wire)))}, nil
	})
	got, err := m.resolve(context.Background(), src)
	if err != nil || got != "https://media.example.test/image.png" || calls != 2 {
		t.Fatalf("resolve result=%q calls=%d error=%v", got, calls, err)
	}
	if _, err = m.resolve(context.Background(), src+"2"); err == nil || calls != 2 {
		t.Fatal("unknown source must not trigger a download")
	}
}

func TestOfficialMediaRejectsAmbiguousAndMissingResource(t *testing.T) {
	const src = "/core/api/resources/img/protected"
	refs := map[string]string{}
	for _, id := range []string{
		"", "550e8400-e29b-41d4-a716-446655440000",
		"550e8400-e29b-41d4-a716-446655440001", "550e8400-e29b-41d4-a716-446655440000",
	} {
		if err := collectOfficialMedia(map[string]any{"src": src, "resourceId": id}, refs); err != nil {
			t.Fatal(err)
		}
	}
	if refs[src] != "" || newOfficialMedia("node", "") != nil {
		t.Fatal("ambiguous or unconfigured media accepted")
	}
}

func TestOfficialMediaCredentialsArePerSource(t *testing.T) {
	t.Setenv("SYSTEM_AES_KEY", "")
	source := &types.DataSourceConfig{Type: types.ConnectorTypeDingTalk, Credentials: map[string]any{
		"client_id": "same-app", "client_secret": "same-secret", "operator_id": "operator",
		"official_doc_media_token": "per-source-test-token",
	}}
	if _, err := source.ToJSON(); err == nil {
		t.Fatal("stored the media token without an encryption key")
	}
	t.Setenv("SYSTEM_AES_KEY", strings.Repeat("k", 32))
	stored, err := source.ToJSON()
	if err != nil || strings.Contains(string(stored), "per-source-test-token") {
		t.Fatal("credential not encrypted")
	}
	parsed, err := (&types.DataSource{Config: stored}).ParseConfig()
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := parseConfig(parsed)
	if err != nil {
		t.Fatal(err)
	}
	first := newClient(cfg)
	delete(parsed.Credentials, "official_doc_media_token")
	cfg, err = parseConfig(parsed)
	if err != nil {
		t.Fatal(err)
	}
	second := newClient(cfg)
	if first.creds != second.creds || first.officialMediaToken != "per-source-test-token" ||
		second.officialMediaToken != "" {
		t.Fatal("the document MCP authorization must be stored separately from the shared application token")
	}
}

func TestOfficialMediaRejectsForeignNodeAndStorageHeaders(t *testing.T) {
	const src = "/core/api/resources/img/test"
	for _, payload := range []string{
		`{"nodeId":"foreign","result":{"downloadUrl":"https://example.com/a"}}`,
		`{"headers":{"x-storage":"unused"},"data":{"downloadUrl":"https://example.com/a"}}`,
		`{"data":{"result":{"headers":["required"],"downloadUrl":"https://example.com/a"}}}`,
	} {
		m := newOfficialMedia("permitted", "test-token")
		m.refs = map[string]string{src: "resource-1"}
		m.http.Transport = officialTestTransport(func(_ *http.Request) (*http.Response, error) {
			wire := `{"jsonrpc":"2.0","id":3,"result":{"structuredContent":` + payload + "}}"
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(wire))}, nil
		})
		if got, err := m.resolve(context.Background(), src); err == nil || got != "" {
			t.Fatal("unsafe storage response accepted")
		}
	}
}

func TestOfficialCompleteContentIsBoundToRequestedNode(t *testing.T) {
	for _, node := range []string{"source-node", "other-node", ""} {
		m := newOfficialMedia("source-node", "test-token")
		m.http.Transport = officialTestTransport(func(req *http.Request) (*http.Response, error) {
			var rpc struct {
				Params struct {
					Name      string
					Arguments map[string]string
				}
			}
			if err := json.NewDecoder(req.Body).Decode(&rpc); err != nil {
				t.Fatal(err)
			}
			if rpc.Params.Name != "get_document_content" || rpc.Params.Arguments["nodeId"] != m.nodeID || rpc.Params.Arguments["format"] != "jsonml" {
				t.Fatal("unexpected complete document request")
			}
			body, _ := json.Marshal(map[string]any{"id": 3, "jsonrpc": "2.0", "result": map[string]any{"structuredContent": map[string]any{"nodeId": node, "success": true, "jsonml": "test-content"}}})
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(string(body)))}, nil
		})
		content, err := m.completeContent(context.Background())
		if node == m.nodeID {
			if err != nil || string(content) != "test-content" {
				t.Fatal("failed to read bound content")
			}
		} else if err == nil || len(content) > 0 {
			t.Fatal("accepted content for a different node")
		}
	}
}

func TestElementJSONCannotSupplyTrustedAttachmentID(t *testing.T) {
	var loc imageLocation
	if err := json.Unmarshal([]byte(`{"officialID":"other-file","officialInline":true}`), &loc); err != nil {
		t.Fatal(err)
	}
	if loc.officialID != "" || loc.officialInline {
		t.Fatal("untrusted attachment binding")
	}
}

func TestMissingResourceCannotUseAnotherImage(t *testing.T) {
	const first = "/core/api/resources/img/a"
	const second = "/core/api/resources/img/b"
	m := newOfficialMedia("node", "grant")
	m.refs = map[string]string{first: "id-a"}
	m.missing = true
	// Even when source A occurs twice, B cannot acquire A's resource.
	u, err := m.resolve(context.Background(), second)
	if err != errNeedsComplete || u != "" {
		t.Fatal("missing image did not require authoritative source")
	}
}
