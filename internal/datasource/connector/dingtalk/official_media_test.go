package dingtalk

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
)

type officialTestTransport func(*http.Request) (*http.Response, error)

func (f officialTestTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestOfficialMediaBindsSourceAndNode(t *testing.T) {
	const src = "/core/api/resources/img/test"
	const id = "550e8400-e29b-41d4-a716-446655440000"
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
			if args["format"] != "element" {
				t.Fatal("expected element format")
			}
			payload = `{"blocks":[{"element":{"image":{"src":"` + src + `","resourceId":"` + id + `"}}}],"hasMore":false}`
		case "download_doc_attachment":
			if args["resourceId"] != id {
				t.Fatal("unbound attachment")
			}
			payload = `{"downloadUrl":"https://media.example.test/image.png"}`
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
	for _, id := range []string{"", "550e8400-e29b-41d4-a716-446655440000",
		"550e8400-e29b-41d4-a716-446655440001", "550e8400-e29b-41d4-a716-446655440000"} {
		if err := collectOfficialMedia(map[string]any{"src": src, "resourceId": id}, refs, 0); err != nil {
			t.Fatal(err)
		}
	}
	if refs[src] != "" || newOfficialMedia("node", "") != nil {
		t.Fatal("ambiguous or unconfigured media accepted")
	}
}
