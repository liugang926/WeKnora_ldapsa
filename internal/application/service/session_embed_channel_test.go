package service

import (
	"context"
	"testing"

	"github.com/Tencent/WeKnora/internal/types"
	"github.com/stretchr/testify/require"
)

func TestCreateEmbedChannelSession(t *testing.T) {
	ch := &types.EmbedChannel{ID: "channel", TenantID: 42, Enabled: true}
	ctx := context.WithValue(context.Background(), types.TenantIDContextKey, ch.TenantID)
	ctx = context.WithValue(ctx, types.UserIDContextKey, "embed-channel")
	ctx = types.WithPrincipalAuthSource(ctx, types.AuthSourceEmbed)
	ctx = types.WithPrincipal(ctx, types.Principal{Type: types.PrincipalEmbedChannel, ID: "42:channel"})
	ctx = context.WithValue(ctx, types.EmbedChannelContextKey, ch)

	repo := &imSessionRepo{}
	svc := &sessionService{groupAccess: &groupAccessService{}, sessionRepo: repo}
	create := func(ctx context.Context, tenantID uint64, channelID string) error {
		_, err := svc.CreateSession(ctx, &types.Session{
			TenantID: tenantID, Description: EmbedSessionDescription(channelID),
		})
		return err
	}

	require.NoError(t, create(ctx, 42, "channel"))
	require.ErrorIs(t, create(ctx, 43, "channel"), ErrResourceAccessDenied)
	require.ErrorIs(t, create(ctx, 42, "other"), ErrResourceAccessDenied)
	require.ErrorIs(t, create(types.WithPrincipalAuthSource(ctx, types.AuthSourceWeb), 42, "channel"), ErrResourceAccessDenied)
	other := types.WithPrincipal(ctx, types.Principal{Type: types.PrincipalEmbedChannel, ID: "42:other"})
	require.ErrorIs(t, create(other, 42, "channel"), ErrResourceAccessDenied)
	ch.Enabled = false
	require.ErrorIs(t, create(ctx, 42, "channel"), ErrResourceAccessDenied)
	require.Equal(t, 1, repo.created)
}
