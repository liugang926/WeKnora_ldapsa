package service

import (
	"context"
	"testing"

	"github.com/Tencent/WeKnora/internal/types"
)

type embedGalleryKnowledge struct {
	*stubKnowledgeForEmbed
	onResolve func()
}

func (k *embedGalleryKnowledge) DingTalkVideoForKnowledge(context.Context, *types.Knowledge, string) (string, error) {
	k.onResolve()
	return "https://example.test/video", nil
}

func TestEmbedReplyVideoCurrentPolicy(t *testing.T) {
	for _, scenario := range []string{"allowed", "tenant changed", "KB deselected", "agent rebound", "KB group denied", "channel disabled during resolution", "token rotated during resolution", "scope missing"} {
		t.Run(scenario, func(t *testing.T) {
			ch := &types.EmbedChannel{ID: "channel", Enabled: true, TenantID: 42, AgentID: "agent", PublishToken: "original"}
			stored := *ch
			doc := &types.Knowledge{ID: "doc", TenantID: 42, KnowledgeBaseID: "kb", Channel: types.ChannelDingtalk}
			knowledge := &embedGalleryKnowledge{stubKnowledgeForEmbed: &stubKnowledgeForEmbed{docs: map[string]*types.Knowledge{"doc": doc}}, onResolve: func() {}}
			agent := &types.CustomAgent{ID: "agent", TenantID: 42, Config: types.CustomAgentConfig{KBSelectionMode: "selected", KnowledgeBases: []string{"kb"}}}
			groups := &suggestionGroupAccess{allowed: map[string]bool{"kb": true, "agent": true}}
			s := &embedChannelService{repo: &stubEmbedChannelRepo{ch: &stored}, agentService: &stubAgentForEmbed{agent: agent}, knowledgeService: knowledge, groupAccess: groups}
			ctx := context.WithValue(context.Background(), types.EmbedSessionScopeContextKey, types.EmbedSessionScope{ChannelID: "channel", SessionID: "session", TenantID: 42, AgentID: "agent"})
			switch scenario {
			case "tenant changed":
				doc.TenantID++
			case "KB deselected":
				agent.Config.KnowledgeBases = nil
			case "agent rebound":
				stored.AgentID = "other"
			case "KB group denied":
				groups.allowed["kb"] = false
			case "channel disabled during resolution":
				knowledge.onResolve = func() { stored.Enabled = false }
			case "token rotated during resolution":
				knowledge.onResolve = func() { stored.PublishToken = "rotated" }
			case "scope missing":
				ctx = context.Background()
			}
			address, err := s.ResolveReplyVideo(ctx, ch, doc.ID, "video")
			if (err == nil) != (scenario == "allowed") || (address != "") != (scenario == "allowed") {
				t.Fatalf("got address=%v err=%v", address != "", err)
			}
		})
	}
}
