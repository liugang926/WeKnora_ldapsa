package service

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/Tencent/WeKnora/internal/types"
)

var errEmbedVideoUnavailable = errors.New("embedded video unavailable")

// ResolveReplyVideo resolves a gallery key admitted by the reply handler. Repeat
// the mutable grants after the outbound DingTalk request before disclosing its URL.
func (s *embedChannelService) ResolveReplyVideo(ctx context.Context, ch *types.EmbedChannel, knowledgeID, videoID string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	doc, err := s.currentEmbedVideoDocument(ctx, ch, knowledgeID)
	if err != nil {
		return "", err
	}
	resolver, ok := s.knowledgeService.(interface {
		DingTalkVideoForKnowledge(context.Context, *types.Knowledge, string) (string, error)
	})
	if !ok {
		return "", errEmbedVideoUnavailable
	}
	link, err := resolver.DingTalkVideoForKnowledge(ctx, doc, videoID)
	if err != nil {
		return "", errEmbedVideoUnavailable
	}
	current, err := s.currentEmbedVideoDocument(ctx, ch, knowledgeID)
	if err != nil || current.KnowledgeBaseID != doc.KnowledgeBaseID {
		return "", errEmbedVideoUnavailable
	}
	return link, nil
}

func (s *embedChannelService) currentEmbedVideoDocument(ctx context.Context, ch *types.EmbedChannel, knowledgeID string) (*types.Knowledge, error) {
	scope, ok := ctx.Value(types.EmbedSessionScopeContextKey).(types.EmbedSessionScope)
	if !ok || ch == nil || scope.SessionID == "" || scope.ChannelID != ch.ID || scope.TenantID != ch.TenantID || scope.AgentID != ch.AgentID {
		return nil, errEmbedVideoUnavailable
	}
	current, err := s.LookupEnabledChannel(ctx, ch.ID)
	if err != nil || current.TenantID != ch.TenantID || current.AgentID != ch.AgentID || current.PublishToken != ch.PublishToken {
		return nil, errEmbedVideoUnavailable
	}
	doc, err := s.knowledgeService.GetKnowledgeByIDOnly(ctx, knowledgeID)
	if err != nil || doc == nil || doc.ID != knowledgeID || doc.TenantID != ch.TenantID || doc.KnowledgeBaseID == "" || doc.Channel != types.ChannelDingtalk {
		return nil, errEmbedVideoUnavailable
	}
	agent, err := s.ensureAgentOwned(ctx, ch.TenantID, ch.AgentID)
	if err != nil {
		return nil, errEmbedVideoUnavailable
	}
	switch agent.Config.KBSelectionMode {
	case "", "all":
	case "selected":
		if !slices.Contains(agent.Config.KnowledgeBases, doc.KnowledgeBaseID) {
			return nil, errEmbedVideoUnavailable
		}
	default:
		return nil, errEmbedVideoUnavailable
	}
	if s.groupAccess == nil {
		return nil, errEmbedVideoUnavailable
	}
	now := time.Now().UTC()
	use, err := s.groupAccess.EffectivePermission(ctx, ch.TenantID, types.GroupResourceTypeAgent, ch.AgentID, types.ResourceActionUse, now)
	if err != nil || !use.Allowed {
		return nil, errEmbedVideoUnavailable
	}
	read, err := s.groupAccess.EffectivePermission(ctx, ch.TenantID, types.GroupResourceTypeKnowledgeBase, doc.KnowledgeBaseID, types.ResourceActionRead, now)
	if err != nil || !read.Allowed {
		return nil, errEmbedVideoUnavailable
	}
	if err := s.publicationGuard.CheckAnonymousPublication(ctx, doc); err != nil {
		return nil, errEmbedVideoUnavailable
	}
	return doc, nil
}
