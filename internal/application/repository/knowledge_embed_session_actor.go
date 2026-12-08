package repository

import (
	"context"
	"time"

	"github.com/Tencent/WeKnora/internal/types"
)

// A stored actor selector cannot authorize a visitor. The signed session route
// supplies the live scope on both interactive requests and their detached turns.
func verifiedEmbedSessionScope(ctx context.Context, actor knowledgeBuildActorSelector) (types.EmbedSessionScope, error) {
	scope, ok := ctx.Value(types.EmbedSessionScopeContextKey).(types.EmbedSessionScope)
	expected := types.EmbedSessionPrincipal(scope.TenantID, scope.ChannelID, scope.SessionID)
	principal, verified := types.PrincipalFromContext(ctx)
	caller := types.CallerFromContext(ctx)
	_, machine := types.TenantAPIKeyScopeFromContext(ctx)
	if !ok || scope.TenantID == 0 || scope.ChannelID == "" || scope.SessionID == "" || scope.AgentID == "" ||
		!verified || principal != expected || actor.PrincipalType != expected.Type || actor.PrincipalID != expected.ID ||
		types.PrincipalAuthSourceFromContext(ctx) != types.AuthSourceEmbed || machine || actor.APIKeyID != nil ||
		caller.TenantID != scope.TenantID || actor.CallerTenantID != scope.TenantID || caller.Role != types.TenantRoleViewer ||
		actor.UserID != caller.UserID || caller.UserID != "embed-"+scope.ChannelID {
		return types.EmbedSessionScope{}, ErrKnowledgeInputChanged
	}
	return scope, nil
}

func (s *KnowledgeInputProvenanceStore) refreshEmbedSessionActor(ctx context.Context, actor knowledgeBuildActorSelector, tenantID uint64) (context.Context, error) {
	scope, err := verifiedEmbedSessionScope(ctx, actor)
	if err != nil || tenantID != scope.TenantID || s.actorGroups == nil {
		return ctx, ErrKnowledgeInputChanged
	}
	var count int64
	err = s.db.WithContext(ctx).Model(&types.EmbedChannel{}).
		Joins("JOIN sessions es ON es.tenant_id = embed_channels.tenant_id AND es.id = ? AND es.deleted_at IS NULL", scope.SessionID).
		Where("embed_channels.id = ? AND embed_channels.tenant_id = ? AND embed_channels.agent_id = ? AND embed_channels.enabled = ?", scope.ChannelID, tenantID, scope.AgentID, true).
		Where("es.user_id = ? AND es.owner_auth_source = ? AND es.description = ?", types.EmbedSessionPrincipal(tenantID, scope.ChannelID, scope.SessionID).StorageID(), types.AuthSourceEmbed, types.EmbedSessionMarkerPrefix+scope.ChannelID).
		Count(&count).Error
	if err != nil {
		return ctx, err
	}
	if count != 1 {
		return ctx, ErrKnowledgeInputChanged
	}
	ctx = context.WithValue(ctx, types.UserContextKey, nil)
	ctx = context.WithValue(ctx, types.SystemAdminContextKey, false)
	ctx = context.WithValue(ctx, types.KBGrantsContextKey, nil)
	ctx = context.WithValue(ctx, types.TenantRoleContextKey, types.TenantRoleViewer)
	ctx = types.WithExecutionTenant(ctx, tenantID)
	permission, err := s.actorGroups.EffectivePermission(ctx, tenantID, types.GroupResourceTypeAgent, scope.AgentID, types.ResourceActionUse, time.Now().UTC())
	if err != nil {
		return ctx, err
	}
	if !permission.Allowed {
		return ctx, ErrKnowledgeInputChanged
	}
	return ctx, nil
}
