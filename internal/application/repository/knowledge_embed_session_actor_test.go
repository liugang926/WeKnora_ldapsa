package repository

import (
	"context"
	"testing"
	"time"

	"github.com/Tencent/WeKnora/internal/logger"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/types/interfaces"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

type embedActorGroupTest struct{ interfaces.GroupAccessService }

func (embedActorGroupTest) EffectivePermission(context.Context, uint64, types.ResourceType, string, types.ResourceAction, time.Time) (types.EffectiveResourcePermission, error) {
	return types.EffectiveResourcePermission{Allowed: true}, nil
}

func TestLiveEmbedSessionActor(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.AutoMigrate(&types.EmbedChannel{}, &types.Session{}))
	ch := &types.EmbedChannel{TenantID: 7, ID: "channel", AgentID: "agent", Enabled: true}
	require.NoError(t, db.Create(ch).Error)
	session := &types.Session{TenantID: 7, OwnerAuthSource: types.AuthSourceEmbed, Description: types.EmbedSessionMarkerPrefix + ch.ID}
	require.NoError(t, db.Create(session).Error)
	p := types.EmbedSessionPrincipal(7, ch.ID, session.ID)
	require.NoError(t, db.Model(session).Update("user_id", p.StorageID()).Error)
	ctx := types.WithExecutionTenant(context.Background(), 7)
	ctx = types.WithCaller(ctx, types.Caller{TenantID: 7, Role: types.TenantRoleViewer, UserID: "embed-channel"})
	ctx = types.WithPrincipalAuthSource(types.WithPrincipal(ctx, p), types.AuthSourceEmbed)
	_, err = captureKnowledgeActorSelector(ctx, "")
	require.Error(t, err)
	scope := types.EmbedSessionScope{TenantID: 7, AgentID: ch.AgentID, SessionID: session.ID, ChannelID: ch.ID}
	ctx = logger.CloneContext(context.WithValue(ctx, types.EmbedSessionScopeContextKey, scope))
	actor, err := captureKnowledgeActorSelector(ctx, "")
	require.NoError(t, err)
	store := &KnowledgeInputProvenanceStore{db: db, actorGroups: embedActorGroupTest{}}
	_, err = store.RefreshCurrentReadActor(ctx)
	require.NoError(t, err)
	_, err = store.restoreCurrentKnowledgeActor(ctx, actor, 8)
	require.Error(t, err)
	scope.SessionID = "other"
	_, err = store.restoreCurrentKnowledgeActor(context.WithValue(ctx, types.EmbedSessionScopeContextKey, scope), actor, 7)
	require.Error(t, err)
	require.NoError(t, db.Model(ch).Update("enabled", false).Error)
	_, err = store.RefreshCurrentReadActor(ctx)
	require.Error(t, err)
}
