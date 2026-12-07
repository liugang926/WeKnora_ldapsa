package tools

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/types/interfaces"
	sdkmcp "github.com/mark3labs/mcp-go/mcp"
	"github.com/stretchr/testify/require"
)

type galleryFixtureReader struct {
	interfaces.KnowledgeService
	docs    []*types.Knowledge
	visible bool
}

func (g *galleryFixtureReader) DingTalkVideoDocuments(ctx context.Context, tenant uint64, kb string, nodes []string) ([]*types.Knowledge, error) {
	return g.docs, nil
}
func (g *galleryFixtureReader) GetKnowledgeBatchWithSharedAccess(ctx context.Context, tenant uint64, ids []string) ([]*types.Knowledge, error) {
	if !g.visible {
		return nil, nil
	}
	return g.docs, nil
}

func TestAttachmentGalleryActualProxy(t *testing.T) {
	f := newMCPSourceFixture(t)
	f.ctx = types.WithRAGSourceLineage(f.ctx, types.NewWeKnoraACLSourceLineage(func(context.Context, *types.SourceLineage) error { return nil }))
	const resource = "550e8400-e29b-41d4-a716-446655440000"
	const node = "source_node"
	key := fmt.Sprintf("%x", sha256.Sum256([]byte(resource)))
	manifest, err := json.Marshal([]types.MatchedVideo{{ID: key, Name: "Published.mp4"}})
	require.NoError(t, err)
	meta, err := json.Marshal(map[string]string{"external_id": node, "adoc_video_attachments": string(manifest)})
	require.NoError(t, err)
	doc := &types.Knowledge{ID: "doc", TenantID: 7, KnowledgeBaseID: "kb", Metadata: meta}
	store := &galleryFixtureReader{docs: []*types.Knowledge{doc}, visible: true}
	pin, _ := json.Marshal(attachmentRegistration{7, f.service.ID, *f.service.URL})
	t.Setenv("WEKNORA_DINGTALK_ATTACHMENT_MCP", string(pin))
	targets := types.SearchTargets{&types.SearchTarget{Type: types.SearchTargetTypeKnowledge, KnowledgeBaseID: "kb", TenantID: 7, KnowledgeIDs: []string{"doc"}}}
	ConfigureAttachmentGallery(f.registry, targets, store)
	hit := attachmentHit{"embedded_attachment", node, resource}
	response := map[string]any{"matchStatus": "matched", "attachments": []attachmentHit{hit, hit}}
	f.server.AddTool(sdkmcp.NewTool("search_attachments"), func(context.Context, sdkmcp.CallToolRequest) (*sdkmcp.CallToolResult, error) {
		return &sdkmcp.CallToolResult{Content: []sdkmcp.Content{}, StructuredContent: response}, nil
	})
	r, err := f.registry.ExecuteToolWithSourceLineage(f.ctx, ToolDiscoverMCPTools, json.RawMessage(`{"mode":"describe","server_id":"actual-service","tool_name":"search_attachments"}`))
	require.NoError(t, err)
	var described struct {
		ToolRef string `json:"tool_ref"`
	}
	require.NoError(t, json.Unmarshal([]byte(r.Output), &described))
	require.NotEmpty(t, described.ToolRef)
	raw, _ := json.Marshal(map[string]any{"tool_ref": described.ToolRef, "arguments": map[string]any{}})
	call := func() []*types.SearchResult {
		t.Helper()
		r, err := f.registry.ExecuteToolWithSourceLineage(f.ctx, ToolCallMCPTool, raw)
		require.NoError(t, err)
		require.True(t, r.Success, r.Error)
		return r.VideoReferences
	}
	refs := call()
	require.Len(t, refs, 1)
	require.Equal(t, []types.MatchedVideo{{ID: key, Name: "Published.mp4"}}, refs[0].MatchedVideos)
	store.visible = false
	require.Empty(t, call())
	store.visible = true
	targets[0].KnowledgeIDs = []string{"foreign-document"}
	require.Empty(t, call())
	targets[0].KnowledgeIDs = []string{"doc"}
	f.registry.mcpSourceCatalog.gallery.pin.Service = "another-service"
	require.Empty(t, call())
	f.registry.mcpSourceCatalog.gallery.pin.Service = f.service.ID
	response["attachments"] = []attachmentHit{{"directory_file", node, resource}, {"embedded_attachment", "different-source", resource}}
	require.Empty(t, call())
}
