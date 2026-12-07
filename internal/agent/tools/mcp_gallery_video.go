package tools

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"regexp"
	"slices"
	"strings"

	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/types/interfaces"
)

// The transport descriptor comes from the application host, never the model,
// remote directory metadata, or MCP response. Identical tool names or endpoints
// registered by another workspace are not the installed attachment service.
type attachmentRegistration struct {
	Tenant  uint64 `json:"tenant_id"`
	Service string `json:"service_id"`
	URL     string `json:"url"`
}

type galleryDocumentLookup interface {
	DingTalkVideoDocuments(context.Context, uint64, string, []string) ([]*types.Knowledge, error)
}

type attachmentGallery struct {
	pin       attachmentRegistration
	targets   types.SearchTargets
	knowledge interfaces.KnowledgeService
	store     galleryDocumentLookup
}

// ConfigureAttachmentGallery binds an administrator-selected MCP registration
// to the host's authenticated document reader for this run's knowledge scope.
func ConfigureAttachmentGallery(registry *ToolRegistry, targets types.SearchTargets, knowledge interfaces.KnowledgeService) {
	var pin attachmentRegistration
	store, ok := knowledge.(galleryDocumentLookup)
	if !ok || len(targets) == 0 || registry == nil || registry.mcpSourceCatalog == nil ||
		json.Unmarshal([]byte(os.Getenv("WEKNORA_DINGTALK_ATTACHMENT_MCP")), &pin) != nil ||
		pin.Tenant == 0 || pin.Service == "" || pin.URL == "" {
		return
	}
	registry.mcpSourceCatalog.gallery = &attachmentGallery{pin, targets, knowledge, store}
}

func (pin attachmentRegistration) matches(ctx context.Context, service *types.MCPService) bool {
	tenant, ok := types.TenantIDFromContext(ctx)
	return ok && tenant == pin.Tenant && service != nil && service.ID == pin.Service && service.URL != nil &&
		*service.URL == pin.URL && service.Enabled && service.TransportType == types.MCPTransportHTTPStreamable
}

type attachmentHit struct {
	Kind     string `json:"kind"`
	Node     string `json:"nodeId"`
	Resource string `json:"resourceId"`
}

var attachmentNodeID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)
var attachmentResourceID = regexp.MustCompile(`(?i)^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$`)

func attachmentHits(tool string, data any) []attachmentHit {
	if tool != "search_attachments" && tool != "get_attachment_download" {
		return nil
	}
	raw, err := json.Marshal(data)
	if err != nil || len(raw) > 512*1024 {
		return nil
	}
	var rows []attachmentHit
	if tool == "search_attachments" {
		var result struct {
			Status      string          `json:"matchStatus"`
			Attachments []attachmentHit `json:"attachments"`
		}
		if json.Unmarshal(raw, &result) != nil || (result.Status != "matched" && result.Status != "incomplete") || len(result.Attachments) > 30 {
			return nil
		}
		rows = result.Attachments
	} else {
		var hit attachmentHit
		if json.Unmarshal(raw, &hit) != nil {
			return nil
		}
		rows = []attachmentHit{hit}
	}
	return slices.DeleteFunc(rows, func(h attachmentHit) bool {
		return h.Kind != "embedded_attachment" || !attachmentNodeID.MatchString(h.Node) || !attachmentResourceID.MatchString(h.Resource)
	})
}

func (g *attachmentGallery) references(ctx context.Context, hits []attachmentHit) ([]*types.SearchResult, error) {
	if len(hits) == 0 {
		return nil, nil
	}
	nodes := make([]string, 0, len(hits))
	for _, h := range hits {
		if !slices.Contains(nodes, h.Node) {
			nodes = append(nodes, h.Node)
		}
	}
	var candidates []*types.Knowledge
	for _, kb := range g.targets.GetAllKnowledgeBaseIDs() {
		tenant := g.targets.GetTenantIDForKB(kb)
		if tenant == 0 {
			tenant = g.pin.Tenant
		}
		docs, err := g.store.DingTalkVideoDocuments(ctx, tenant, kb, nodes)
		if err != nil {
			return nil, err
		}
		for _, doc := range docs {
			if doc != nil && doc.TenantID == tenant && doc.KnowledgeBaseID == kb {
				candidates = append(candidates, doc)
			}
		}
	}
	ids := make([]string, 0, len(candidates))
	for _, doc := range candidates {
		ids = append(ids, doc.ID)
	}
	if len(ids) == 0 {
		return nil, nil
	}
	visible, err := g.knowledge.GetKnowledgeBatchWithSharedAccess(ctx, g.pin.Tenant, ids)
	if err != nil {
		return nil, err
	}
	allowed := make(map[string]bool, len(visible))
	for _, doc := range visible {
		if doc != nil {
			if _, err := authorizeLoadedKnowledge(ctx, g.targets, doc, g.knowledge); err == nil {
				allowed[doc.ID] = true
			}
		}
	}
	byNode := map[string][]*types.Knowledge{}
	for _, doc := range candidates {
		if allowed[doc.ID] {
			node := doc.GetMetadata()["external_id"]
			byNode[node] = append(byNode[node], doc)
		}
	}
	return matchAttachmentVideos(hits, byNode), nil
}

func matchAttachmentVideos(hits []attachmentHit, byNode map[string][]*types.Knowledge) []*types.SearchResult {
	// Index the manifest once per document. A nil entry is an ambiguous
	// locator: a remote resource must not pick arbitrarily between two
	// locally published versions visible to the caller.
	type locator struct{ node, key string }
	index := make(map[locator]*types.SearchResult)
	for node, docs := range byNode {
		for _, doc := range docs {
			var manifest []types.MatchedVideo
			if json.Unmarshal([]byte(doc.GetMetadata()["adoc_video_attachments"]), &manifest) != nil {
				continue
			}
			for _, v := range manifest {
				if strings.TrimSpace(v.Name) == "" {
					continue
				}
				k := locator{node, v.ID}
				if _, exists := index[k]; exists {
					index[k] = nil
					continue
				}
				index[k] = &types.SearchResult{
					ID: "dingtalk-video:" + doc.ID + ":" + v.ID, KnowledgeID: doc.ID,
					KnowledgeBaseID: doc.KnowledgeBaseID, KnowledgeTitle: doc.Title,
					KnowledgeChannel: types.ChannelDingtalk, MatchedVideos: []types.MatchedVideo{v},
				}
			}
		}
	}
	var refs []*types.SearchResult
	for _, h := range hits {
		digest := sha256.Sum256([]byte(h.Resource))
		key := locator{h.Node, hex.EncodeToString(digest[:])}
		if r := index[key]; r != nil {
			refs = append(refs, r)
			delete(index, key)
		}
	}
	return refs
}

func mcpVideoSourceResult(ctx context.Context, execution *mcpIndependentTransport, tool *MCPTool, result *types.ToolResult, execErr error) (*types.ToolResult, error) {
	verified, err := mcpSourceResult(ctx, execution, result, execErr)
	if err != nil || verified == nil || !verified.Success {
		return verified, err
	}
	g := execution.catalog.gallery
	if g == nil || !g.pin.matches(ctx, tool.service) || types.RAGSourceLineageFromContext(ctx).RequiresCompleteProducerLineage() {
		return verified, nil
	}
	name := tool.mcpTool.Name
	hits := attachmentHits(name, verified.Data["structured_content"])
	refs, lookupErr := g.references(ctx, hits)
	if lookupErr != nil || len(refs) == 0 {
		return verified, nil
	}
	verified.VideoReferences = refs
	if name == "get_attachment_download" {
		// The reply uses a checked, durable gallery reference. Do not save
		// the provider's expiring URL in a tool step or forward it to the model.
		verified.Data = nil
		verified.Output = "A playable video from this workspace is attached below the reply."
	} else {
		verified.Output += "\nThe matching gallery videos are available as playable links below the reply. Do not request download links for these gallery videos."
	}
	return verified, nil
}
