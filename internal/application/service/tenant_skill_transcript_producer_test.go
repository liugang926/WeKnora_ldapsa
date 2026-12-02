package service

import (
	"context"
	"testing"
	"time"

	"github.com/Tencent/WeKnora/internal/application/repository"
	"github.com/Tencent/WeKnora/internal/event"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// installTranscriptMaintenanceSession creates the server-owned session row the
// transcript writes into: it carries the same marker the install paths write,
// so the listing test below can prove those rows stay hidden while the
// transcript messages are still readable.
func installTranscriptMaintenanceSession(
	t *testing.T, db *gorm.DB, owner string,
) *types.Session {
	t.Helper()
	titleLineage, err := types.NewCompleteSourceLineage()
	require.NoError(t, err)
	descriptionLineage, err := types.NewCompleteSourceLineage()
	require.NoError(t, err)
	session := &types.Session{
		ID:                       "install-transcript-session",
		TenantID:                 7,
		UserID:                   owner,
		Title:                    "Skill install",
		TitleSourceLineage:       titleLineage,
		Description:              types.SkillMaintenanceSessionMarker + "install",
		DescriptionSourceLineage: descriptionLineage,
	}
	require.NoError(t, db.Create(session).Error)
	return session
}

// The repository requires the exact producer boundary, and the transcript used
// to call it directly. This is the pre-fix shape: a well-formed message is
// still refused because no producer minted the boundary under its arguments.
func TestInstallTranscriptRepositoryWriteWithoutProducerBoundaryFails(t *testing.T) {
	_, _, store, db, ctx, _ := messageMaterialActualFixture(t)
	session := installTranscriptMaintenanceSession(t, db, types.SessionOwnerIDFromContext(ctx))

	repo := repository.NewMessageRepository(db)
	repository.ConfigureMessageMaterialWriters(repo, store)
	now := time.Now()
	_, err := repo.CreateMessage(ctx, &types.Message{
		ID:          "unbound-prompt",
		SessionID:   session.ID,
		RequestID:   "install-request",
		Role:        "user",
		Content:     "install pdf-tools",
		IsCompleted: true,
		CreatedAt:   now,
		UpdatedAt:   now,
	})
	require.ErrorContains(t, err, "exact message producer arguments changed")
}

// Through the message service the transcript mints the producer boundary for
// both rows, seals an admission for each, and its later update is admitted
// under the same request identity. The real repository reads the answer back.
func TestInstallTranscriptWritesThroughTheMessageProducerBoundary(t *testing.T) {
	messages, _, _, db, ctx, _ := messageMaterialActualFixture(t)
	require.NoError(t, db.AutoMigrate(&installTranscriptIMChannelSession{}))
	// Maintenance transcripts require the admin console read; the installer's
	// operator is an admin, and this lets the test read through the service
	// rather than around it.
	ctx = context.WithValue(ctx, types.TenantRoleContextKey, types.TenantRoleAdmin)
	session := installTranscriptMaintenanceSession(t, db, types.SessionOwnerIDFromContext(ctx))

	bus := event.NewEventBus()
	transcript := newInstallTranscript(ctx, bus, nil, messages, session.ID, "install-answer", nil)
	transcript.Subscribe()
	require.NoError(t, transcript.Create(ctx, "install pdf-tools"))

	rows, err := messages.GetMessagesBySession(ctx, session.ID, 1, 10)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	var prompt, answer *types.Message
	for _, row := range rows {
		switch row.Role {
		case "user":
			prompt = row
		case "assistant":
			answer = row
		}
	}
	require.NotNil(t, prompt)
	require.NotNil(t, answer)
	require.Equal(t, "install pdf-tools", prompt.Content)
	require.True(t, prompt.IsCompleted)
	require.NotEmpty(t, prompt.RequestID)
	require.Equal(t, prompt.RequestID, answer.RequestID,
		"both rows are one producer invocation and the update is admitted under this same id")
	require.Equal(t, types.BuiltinSkillInstallerID, answer.AgentID)
	require.EqualValues(t, 7, answer.AgentTenantID)
	require.False(t, answer.IsCompleted, "the answer starts as the placeholder the engine streams into")
	require.Empty(t, answer.Content)

	// The history read projects raw user content without its envelope, so the
	// stored prompt is read directly. It must carry the complete lineage the
	// service minted for a raw server-authored prompt.
	var storedPrompt types.Message
	require.NoError(t, db.Where("session_id = ? AND role = ?", session.ID, "user").
		Take(&storedPrompt).Error)
	require.NoError(t, storedPrompt.SourceLineage.RequireComplete())
	require.Empty(t, storedPrompt.SourceLineage.Sources)

	// Both creates went through the material writer, not around it.
	var origins int64
	require.NoError(t, db.Table("message_generation_origins").
		Where("session_id = ?", session.ID).Count(&origins).Error)
	require.EqualValues(t, 2, origins)
	var receipts int64
	require.NoError(t, db.Table("message_material_receipts r").
		Joins("JOIN messages m ON m.id = r.message_id").
		Where("m.session_id = ?", session.ID).Count(&receipts).Error)
	require.EqualValues(t, 2, receipts)

	require.NoError(t, bus.Emit(ctx, event.Event{
		ID:   "answer-1",
		Type: event.EventAgentFinalAnswer,
		Data: event.AgentFinalAnswerData{Content: "installed pdf-tools", Done: true},
	}))
	transcript.Finish(ctx, nil)

	persisted, err := repository.NewMessageRepository(db).GetMessage(ctx, session.ID, "install-answer")
	require.NoError(t, err)
	require.True(t, persisted.IsCompleted)
	require.Equal(t, "installed pdf-tools", persisted.Content)
	require.NoError(t, persisted.SourceLineage.RequireComplete())
	require.Empty(t, persisted.SourceLineage.Sources,
		"the installer's own output is server-generated, not derived from a Nextcloud source")
}

// installTranscriptIMChannelSession is the join side of QueryPaged. The listing
// only needs its columns to exist; the transcript never writes IM rows.
type installTranscriptIMChannelSession struct {
	ID          string `gorm:"primaryKey"`
	SessionID   string
	Platform    string
	ChatID      string
	ThreadID    string
	UserID      string
	AgentID     string
	IMChannelID string `gorm:"column:im_channel_id"`
	TenantID    uint64
	DeletedAt   gorm.DeletedAt
}

func (installTranscriptIMChannelSession) TableName() string { return "im_channel_sessions" }

// Writing the transcript must not make the hidden maintenance session appear in
// the console list. The marker lives on the session, and this exercises the
// real list SQL rather than the in-memory row.
func TestInstallTranscriptSessionsStayOutOfTheSessionList(t *testing.T) {
	_, _, _, db, ctx, ordinary := messageMaterialActualFixture(t)
	require.NoError(t, db.AutoMigrate(&installTranscriptIMChannelSession{}))
	installation := installTranscriptMaintenanceSession(t, db, types.SessionOwnerIDFromContext(ctx))

	rows, total, err := repository.NewSessionRepository(db).QueryPaged(
		context.Background(),
		&types.SessionListQuery{
			TenantID: 7,
			UserID:   types.SessionOwnerIDFromContext(ctx),
			Page:     1,
			PageSize: 50,
		},
	)
	require.NoError(t, err)
	require.GreaterOrEqual(t, total, int64(1))

	listed := make(map[string]bool, len(rows))
	for _, row := range rows {
		listed[row.ID] = true
	}
	require.True(t, listed[ordinary.ID], "an ordinary chat session stays visible")
	require.False(t, listed[installation.ID],
		"the install transcript session is filtered by the maintenance marker")
}
