package service

import (
	"context"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestEmbedMessageProvenanceRealPersistence(t *testing.T) {
	messages, _, store, db, ctx, session := messageMaterialActualFixture(t)
	require.NoError(t, db.AutoMigrate(&types.EmbedChannel{}))
	ch := &types.EmbedChannel{ID: "channel", AgentID: "agent", Enabled: true, TenantID: 7}
	require.NoError(t, db.Create(ch).Error)
	p := types.EmbedSessionPrincipal(7, ch.ID, session.ID)
	require.NoError(t, db.Model(session).Updates(map[string]any{"user_id": p.StorageID(), "owner_auth_source": types.AuthSourceEmbed, "description": types.EmbedSessionMarkerPrefix + ch.ID}).Error)
	ctx = types.WithCaller(ctx, types.Caller{TenantID: 7, Role: types.TenantRoleViewer, UserID: "embed-" + ch.ID})
	ctx = context.WithValue(ctx, types.UserIDContextKey, "embed-"+ch.ID)
	ctx = types.WithPrincipalAuthSource(types.WithPrincipal(ctx, p), types.AuthSourceEmbed)
	ctx = context.WithValue(ctx, types.EmbedSessionScopeContextKey, types.EmbedSessionScope{TenantID: 7, ChannelID: ch.ID, AgentID: ch.AgentID, SessionID: session.ID})
	user, err := messages.CreateMessage(ctx, &types.Message{SessionID: session.ID, Role: "user", RequestID: "embed-request", Content: "test question", IsCompleted: true})
	require.NoError(t, err)
	answer, err := messages.CreateMessage(ctx, &types.Message{SessionID: session.ID, Role: "assistant", RequestID: "embed-request"})
	require.NoError(t, err)
	answer.Content = "test answer"
	answer.IsCompleted = true
	answer.SourceLineage, _ = types.NewCompleteSourceLineage()
	require.NoError(t, messages.UpdateMessage(ctx, answer))
	_, err = store.PeekMessageMaterialReadPlan(ctx, types.MessageMaterialReadRequest{TenantID: 7, SessionID: session.ID, MessageIDs: []string{user.ID, answer.ID}, IncludeOriginalUserFields: true})
	require.NoError(t, err)
}
