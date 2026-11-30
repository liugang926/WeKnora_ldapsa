package service

import (
	"context"
	"errors"
	"testing"

	"github.com/Tencent/WeKnora/internal/types"
	"github.com/stretchr/testify/require"
)

// newInstallerLineageRun builds the production installer run and returns the
// verifier it bound to the engine, so each test can invoke the exact check the
// engine would run at a publish boundary.
func newInstallerLineageRun(
	t *testing.T, owner string,
) (*installFixture, *types.Session, func(context.Context) error) {
	t.Helper()
	fx := newInstallFixture(t)
	ctx := context.WithValue(ctxWithTenant(7), types.UserIDContextKey, owner)
	sess, _, err := fx.svc.startMaintenanceSession(ctx, 7, "cfg-1", "install")
	require.NoError(t, err)

	run, err := fx.svc.openInstallerRun(
		ctxWithTenant(7), 7, "cfg-1", sess, installSkillDir,
		&installTranscript{assistantMessageID: "msg-1"},
	)
	require.NoError(t, err)
	engine, ok := run.engine.(*installAgentEngine)
	require.True(t, ok)
	require.NotNil(t, engine.aclVerifier)
	return fx, sess, engine.aclVerifier
}

func TestInstallerSourceLineageAcceptsTheServerInstallSession(t *testing.T) {
	_, sess, verify := newInstallerLineageRun(t, "owner-a")

	require.Equal(t, types.SkillMaintenanceSessionMarker+"install", sess.Description)
	require.Equal(t, "owner-a", sess.UserID)
	require.NoError(t, verify(ctxWithTenant(7)))

	ownerCtx := context.WithValue(ctxWithTenant(7), types.UserIDContextKey, "owner-a")
	require.NoError(t, verify(ownerCtx))
}

func TestInstallerSourceLineageRejectsAnotherTenant(t *testing.T) {
	_, _, verify := newInstallerLineageRun(t, "owner-a")

	otherTenant := context.WithValue(context.Background(), types.TenantIDContextKey, uint64(8))
	err := verify(otherTenant)
	require.True(t, errors.Is(err, errInstallerSourceLineageDenied), err)
}

func TestInstallerSourceLineageRejectsAnotherSandboxConfig(t *testing.T) {
	fx, _, verify := newInstallerLineageRun(t, "owner-a")

	fx.sessionSvc.created.SandboxConfigID = "cfg-2"
	err := verify(ctxWithTenant(7))
	require.True(t, errors.Is(err, errInstallerSourceLineageDenied), err)
}

func TestInstallerSourceLineageRejectsANonInstallSession(t *testing.T) {
	for _, description := range []string{
		types.SkillMaintenanceSessionMarker + "remove",
		"Skill install",
		"",
	} {
		t.Run(description, func(t *testing.T) {
			fx, _, verify := newInstallerLineageRun(t, "owner-a")
			fx.sessionSvc.created.Description = description

			err := verify(ctxWithTenant(7))
			require.True(t, errors.Is(err, errInstallerSourceLineageDenied), err)
		})
	}
}

func TestInstallerSourceLineageRejectsAnotherOwner(t *testing.T) {
	fx, _, verify := newInstallerLineageRun(t, "owner-a")

	fx.sessionSvc.created.UserID = "owner-b"
	err := verify(context.WithValue(ctxWithTenant(7), types.UserIDContextKey, "owner-a"))
	require.True(t, errors.Is(err, errInstallerSourceLineageDenied), err)
}

func TestInstallerSourceLineageRejectsAMissingSession(t *testing.T) {
	fx, _, verify := newInstallerLineageRun(t, "owner-a")

	fx.sessionSvc.created = nil
	err := verify(ctxWithTenant(7))
	require.True(t, errors.Is(err, errInstallerSourceLineageDenied), err)
}

func TestInstallerSourceLineageReturnsContextCancellation(t *testing.T) {
	_, _, verify := newInstallerLineageRun(t, "owner-a")

	ctx, cancel := context.WithCancel(ctxWithTenant(7))
	cancel()
	err := verify(ctx)
	require.True(t, errors.Is(err, context.Canceled), err)
}

func TestInstallerRunConfigMustStayInstallScoped(t *testing.T) {
	defaults := &types.CustomAgent{ID: types.BuiltinSkillInstallerID}
	build := func() *types.AgentConfig {
		return installerAgentConfig(defaults, "cfg-1", installSkillDir)
	}

	require.NoError(t, validateInstallerRunConfig(build(), "cfg-1", installSkillDir))

	cases := map[string]func(*types.AgentConfig){
		"web search":   func(c *types.AgentConfig) { c.WebSearchEnabled = true },
		"web results":  func(c *types.AgentConfig) { c.WebSearchMaxResults = 5 },
		"mcp mode":     func(c *types.AgentConfig) { c.MCPSelectionMode = "all" },
		"mcp services": func(c *types.AgentConfig) { c.MCPServices = []string{"mcp-1"} },
		"knowledge":    func(c *types.AgentConfig) { c.KnowledgeBases = []string{"kb-1"} },
		"documents":    func(c *types.AgentConfig) { c.KnowledgeIDs = []string{"doc-1"} },
		"sandbox":      func(c *types.AgentConfig) { c.SandboxConfigID = "cfg-2" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := build()
			mutate(cfg)
			require.Error(t, validateInstallerRunConfig(cfg, "cfg-1", installSkillDir))
		})
	}

	require.Error(t, validateInstallerRunConfig(nil, "cfg-1", installSkillDir))
	require.Error(t, validateInstallerRunConfig(build(), "cfg-2", installSkillDir),
		"a run for another config must not reuse this session's config")
	require.Error(t, validateInstallerRunConfig(build(), "cfg-1", installSkillDir+"/other"))
}

func TestStartMaintenanceSessionWritesCompleteEmptyLineage(t *testing.T) {
	_, sess, _ := newInstallerLineageRun(t, "owner-a")

	require.NoError(t, sess.TitleSourceLineage.RequireComplete())
	require.NoError(t, sess.DescriptionSourceLineage.RequireComplete())
	require.Empty(t, sess.TitleSourceLineage.Sources)
	require.Empty(t, sess.DescriptionSourceLineage.Sources)

	// The console read path accepts a complete empty set as server-owned text;
	// this is what keeps the hidden maintenance marker visible to the listing
	// filters while never treating a missing receipt as complete.
	visible, err := (&sessionService{}).authorizeSessionText(context.Background(), sess)
	require.NoError(t, err)
	require.Equal(t, "Skill install", visible.Title)
	require.Equal(t, types.SkillMaintenanceSessionMarker+"install", visible.Description)
	require.True(t, visible.TitleAuthorized)
	require.True(t, visible.DescriptionAuthorized)
}
