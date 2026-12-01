package service

import (
	"context"
	"errors"
	"testing"

	"github.com/Tencent/WeKnora/internal/agent/tools"
	"github.com/Tencent/WeKnora/internal/mcp"
	"github.com/Tencent/WeKnora/internal/sandbox"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/types/interfaces"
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

// newHostInstallerLineageRun builds the Lite host install run: the session
// carries no sandbox pin and the agent config still targets sandbox.HostSkillTargetID.
func newHostInstallerLineageRun(
	t *testing.T, owner string,
) (*installFixture, *types.Session, func(context.Context) error) {
	t.Helper()
	fx := newInstallFixture(t)
	ctx := context.WithValue(ctxWithTenant(7), types.UserIDContextKey, owner)
	sess, err := fx.svc.startHostMaintenanceSession(ctx, 7, "install")
	require.NoError(t, err)

	run, err := fx.svc.openInstallerRun(
		ctx, 7, sandbox.HostSkillTargetID, sess, installSkillDir,
		&installTranscript{assistantMessageID: "msg-1"},
	)
	require.NoError(t, err)
	engine, ok := run.engine.(*installAgentEngine)
	require.True(t, ok)
	require.NotNil(t, engine.aclVerifier)
	return fx, sess, engine.aclVerifier
}

func TestInstallerSourceLineageAcceptsTheHostInstallSession(t *testing.T) {
	_, sess, verify := newHostInstallerLineageRun(t, "owner-a")

	require.Empty(t, sess.SandboxConfigID,
		"the host maintenance session must not carry a sandbox pin")
	require.Equal(t, types.SkillMaintenanceSessionMarker+"install", sess.Description)
	require.NoError(t, verify(ctxWithTenant(7)))

	ownerCtx := context.WithValue(ctxWithTenant(7), types.UserIDContextKey, "owner-a")
	require.NoError(t, verify(ownerCtx))
}

func TestInstallerSourceLineageRejectsAHostSessionCarryingAPin(t *testing.T) {
	fx, _, verify := newHostInstallerLineageRun(t, "owner-a")

	// A host row that gained a pin is not the row startHostMaintenanceSession
	// wrote, so the local install must fail closed.
	fx.sessionSvc.created.SandboxConfigID = sandbox.HostSkillTargetID
	err := verify(ctxWithTenant(7))
	require.True(t, errors.Is(err, errInstallerSourceLineageDenied), err)
}

// A host row written without the lineage receipt is the pre-fix producer
// shape: the real read path blanks the marker and the verifier must deny it.
func TestInstallerSourceLineageRejectsAHostSessionWithoutLineage(t *testing.T) {
	fx, _, verify := newHostInstallerLineageRun(t, "owner-a")

	fx.sessionSvc.created.TitleSourceLineage = nil
	fx.sessionSvc.created.DescriptionSourceLineage = nil

	err := verify(ctxWithTenant(7))
	require.True(t, errors.Is(err, errInstallerSourceLineageDenied), err)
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

func TestInstallerSourceLineageRejectsAMissingTenant(t *testing.T) {
	_, _, verify := newInstallerLineageRun(t, "owner-a")

	// runInstall stamps the tenant before either install path runs; a context
	// without one cannot prove the session belongs to the tenant it is checked
	// against, so it is denied rather than skipped.
	err := verify(context.Background())
	require.True(t, errors.Is(err, errInstallerSourceLineageDenied), err)
}

func TestInstallerSourceLineageRejectsAContextOwnerMismatch(t *testing.T) {
	_, _, verify := newInstallerLineageRun(t, "owner-a")

	ctx := context.WithValue(ctxWithTenant(7), types.UserIDContextKey, "owner-b")
	err := verify(ctx)
	require.True(t, errors.Is(err, errInstallerSourceLineageDenied), err)
}

func TestInstallerSourceLineageRejectsAForkedSession(t *testing.T) {
	fx, _, verify := newInstallerLineageRun(t, "owner-a")

	// A fork copies its parent's title and description; it must never inherit
	// the installer's publish authorization.
	fx.sessionSvc.created.ParentSessionID = "parent-1"
	err := verify(ctxWithTenant(7))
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

// installerEngineWithoutACL models an engine that cannot accept the lineage
// verifier. openInstallerRun must refuse it rather than run without the check.
type installerEngineWithoutACL struct{ interfaces.AgentEngine }

func TestInstallerOpenRunRejectsAnEngineWithoutACLVerifier(t *testing.T) {
	fx := newInstallFixture(t)
	ctx := ctxWithTenant(7)
	sess, _, err := fx.svc.startMaintenanceSession(ctx, 7, "cfg-1", "install")
	require.NoError(t, err)
	fx.agentSvc.engineOverride = &installerEngineWithoutACL{}

	_, err = fx.svc.openInstallerRun(ctx, 7, "cfg-1", sess, installSkillDir,
		&installTranscript{assistantMessageID: "msg-1"})
	require.ErrorContains(t, err, "does not support WeKnora ACL authorization")
}

// TestInstallerRunConfigSnapshotSurvivesEngineMCPRewrite is the regression for
// the engine rewriting live config after the install scope was authorized.
// CreateAgentEngine calls registerMCPTools, which folds MCPSelectionMode from
// "none" to "selected" whenever MCP wiring exists; the verifier must read the
// frozen snapshot, not the rewritten live config.
func TestInstallerRunConfigSnapshotSurvivesEngineMCPRewrite(t *testing.T) {
	fx := newInstallFixture(t)
	ctx := ctxWithTenant(7)
	sess, _, err := fx.svc.startMaintenanceSession(ctx, 7, "cfg-1", "install")
	require.NoError(t, err)

	// Use the real production rewrite, not a hand-written imitation.
	fx.agentSvc.onCreate = func(ctx context.Context, cfg *types.AgentConfig) {
		svc := &agentService{
			mcpServiceService: &recordingMCPService{},
			mcpManager:        &mcp.MCPManager{},
		}
		svc.registerMCPTools(ctx, tools.NewToolRegistry(), cfg)
	}

	run, err := fx.svc.openInstallerRun(ctx, 7, "cfg-1", sess, installSkillDir,
		&installTranscript{assistantMessageID: "msg-1"})
	require.NoError(t, err)

	require.Equal(t, "selected", fx.engineConfig.MCPSelectionMode,
		"registerMCPTools must have rewritten the live config for this test to mean anything")
	require.Empty(t, fx.engineConfig.MCPServices)

	engine, ok := run.engine.(*installAgentEngine)
	require.True(t, ok)
	require.NoError(t, engine.aclVerifier(ctx),
		"the verifier must validate the frozen snapshot, not the engine-mutated live config")

	// A snapshot that genuinely carries MCP reach is still rejected, so the
	// freeze cannot be used to launder an enabled selection.
	enabled := installerAgentConfig(
		&types.CustomAgent{ID: types.BuiltinSkillInstallerID}, "cfg-1", installSkillDir)
	enabled.MCPSelectionMode = "selected"
	enabled.MCPServices = []string{"mcp-1"}
	require.Error(t, validateInstallerRunConfig(
		freezeInstallerRunConfig(enabled), "cfg-1", installSkillDir))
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

func TestStartHostMaintenanceSessionWritesCompleteEmptyLineage(t *testing.T) {
	fx := newInstallFixture(t)
	ctx := context.WithValue(ctxWithTenant(7), types.UserIDContextKey, "owner-a")
	sess, err := fx.svc.startHostMaintenanceSession(ctx, 7, "install")
	require.NoError(t, err)

	require.NoError(t, sess.TitleSourceLineage.RequireComplete())
	require.NoError(t, sess.DescriptionSourceLineage.RequireComplete())
	require.Empty(t, sess.TitleSourceLineage.Sources)
	require.Empty(t, sess.DescriptionSourceLineage.Sources)
	require.Empty(t, sess.SandboxConfigID, "the host session must not carry a sandbox pin")

	// Same console read rule as the remote maintenance session: a complete
	// empty set keeps the server-owned literal visible.
	visible, err := (&sessionService{}).authorizeSessionText(context.Background(), sess)
	require.NoError(t, err)
	require.Equal(t, "Skill install", visible.Title)
	require.Equal(t, types.SkillMaintenanceSessionMarker+"install", visible.Description)
	require.True(t, visible.TitleAuthorized)
	require.True(t, visible.DescriptionAuthorized)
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

// freezeInstallerRunConfig must snapshot every field the install-scope check
// reads. A later write on the live config (by the engine or anyone else) may
// not widen or narrow the scope that was authorized.
func TestFreezeInstallerRunConfigCoversEveryValidatedField(t *testing.T) {
	const dir = "/opt/weknora/tenant/skills/demo"
	live := installerAgentConfig(
		&types.CustomAgent{ID: types.BuiltinSkillInstallerID}, "cfg-1", dir)
	frozen := freezeInstallerRunConfig(live)
	require.NotNil(t, frozen)
	require.NoError(t, validateInstallerRunConfig(frozen, "cfg-1", dir))

	live.SandboxConfigID = "cfg-2"
	live.WebSearchEnabled = true
	live.WebSearchMaxResults = 9
	live.MCPSelectionMode = "selected"
	live.MCPServices = []string{"mcp-1"}
	live.KnowledgeBases = []string{"kb-1"}
	live.KnowledgeIDs = []string{"doc-1"}
	live.EnableSkillInstallMode(types.BuiltinSkillInstallerID, dir+"/other")

	require.NoError(t, validateInstallerRunConfig(frozen, "cfg-1", dir),
		"the snapshot must keep the granted scope for every validated field")
	require.Error(t, validateInstallerRunConfig(live, "cfg-1", dir),
		"the live config really widened; otherwise this test proves nothing")
}

// validateInstallerEngineReach is the post-construction depth check: the engine
// may fold MCPSelectionMode, but it may not hand the run actual reach or take
// away the install-mode grant.
func TestInstallerEngineReachStaysWithinTheGrant(t *testing.T) {
	build := func() *types.AgentConfig {
		return installerAgentConfig(
			&types.CustomAgent{ID: types.BuiltinSkillInstallerID}, "cfg-1", installSkillDir)
	}
	require.NoError(t, validateInstallerEngineReach(build()))

	// registerMCPTools rewrites exactly this much: mode folds to "selected" and
	// the service list stays empty. That is legitimate.
	folded := build()
	folded.MCPSelectionMode = "selected"
	folded.MCPServices = nil
	require.NoError(t, validateInstallerEngineReach(folded))

	cases := map[string]func(*types.AgentConfig){
		"web search":      func(c *types.AgentConfig) { c.WebSearchEnabled = true },
		"mcp services":    func(c *types.AgentConfig) { c.MCPServices = []string{"mcp-1"} },
		"knowledge bases": func(c *types.AgentConfig) { c.KnowledgeBases = []string{"kb-1"} },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := build()
			mutate(cfg)
			require.Error(t, validateInstallerEngineReach(cfg))
		})
	}

	require.Error(t, validateInstallerEngineReach(nil))
	require.Error(t, validateInstallerEngineReach(
		installerAgentConfig(&types.CustomAgent{ID: "another-agent"}, "cfg-1", installSkillDir)),
		"a config without the install-mode grant is not an installer")
}

// openInstallerRun must fail when engine construction adds reach to the live
// config, even though the pre-construction snapshot was clean.
func TestInstallerOpenRunRejectsAnEngineThatAddsReach(t *testing.T) {
	fx := newInstallFixture(t)
	ctx := ctxWithTenant(7)
	sess, _, err := fx.svc.startMaintenanceSession(ctx, 7, "cfg-1", "install")
	require.NoError(t, err)
	fx.agentSvc.onCreate = func(_ context.Context, cfg *types.AgentConfig) {
		cfg.MCPServices = append(cfg.MCPServices, "mcp-smuggled")
	}

	_, err = fx.svc.openInstallerRun(ctx, 7, "cfg-1", sess, installSkillDir,
		&installTranscript{assistantMessageID: "msg-1"})
	require.ErrorContains(t, err, "gained reach")
}
