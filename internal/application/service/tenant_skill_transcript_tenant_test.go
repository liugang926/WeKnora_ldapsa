package service

import (
	"context"
	"testing"

	"github.com/Tencent/WeKnora/internal/event"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/stretchr/testify/require"
)

// tenantRequiringTranscriptMessages mirrors messageService.CreateMessage and
// UpdateMessage: both read the producer tenant with MustTenantIDFromContext,
// which panics when the run context has none. The transcript must never call a
// write in that state.
type tenantRequiringTranscriptMessages struct {
	created int
	updated int
}

func (m *tenantRequiringTranscriptMessages) CreateMessage(
	ctx context.Context, msg *types.Message,
) (*types.Message, error) {
	types.MustTenantIDFromContext(ctx)
	m.created++
	return msg, nil
}

func (m *tenantRequiringTranscriptMessages) UpdateMessage(
	ctx context.Context, msg *types.Message,
) error {
	types.MustTenantIDFromContext(ctx)
	m.updated++
	return nil
}

func TestInstallTranscriptMissingTenantSkipsWritesWithoutPanicking(t *testing.T) {
	messages := &tenantRequiringTranscriptMessages{}
	streams := &transcriptStreams{}
	tr := newInstallTranscript(
		context.Background(), event.NewEventBus(), streams, messages, "sess-1", "msg-1", nil,
	)
	tr.Subscribe()
	ctx := context.Background()

	_, _, tenantID, err := tr.producerIdentity(ctx)
	require.ErrorIs(t, err, errInstallTranscriptNoTenant)
	require.Zero(t, tenantID, "a missing tenant is an error, never a silent zero producer")

	require.NotPanics(t, func() { _ = tr.Create(ctx, "install pdf-tools") })
	require.Zero(t, messages.created, "both rows are skipped without a producer tenant")
	require.Equal(t, []types.ResponseType{types.ResponseTypeInstallPrompt}, streams.types(),
		"the prompt still reaches the event log so the console can follow the run")

	require.NotPanics(t, func() { tr.Finish(ctx, nil) })
	require.Zero(t, messages.updated, "the final write is skipped without a producer tenant")
}
