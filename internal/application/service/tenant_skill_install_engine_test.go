package service

import (
	"context"
	"sync"
	"testing"

	"github.com/Tencent/WeKnora/internal/agent"
	"github.com/Tencent/WeKnora/internal/event"
	"github.com/Tencent/WeKnora/internal/models/chat"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/types/interfaces"
	"github.com/stretchr/testify/require"
)

// installerEngineChat is a real chat.Chat implementation for the installer
// engine integration test. It counts model calls so the test can distinguish
// "the turn never reached the model" from "the turn ran".
type installerEngineChat struct {
	mu     sync.Mutex
	calls  int
	answer string
}

func (c *installerEngineChat) Chat(
	context.Context, []chat.Message, *chat.ChatOptions,
) (*types.ChatResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	return &types.ChatResponse{Content: c.answer, FinishReason: "stop"}, nil
}

func (c *installerEngineChat) ChatStream(
	context.Context, []chat.Message, *chat.ChatOptions,
) (<-chan types.StreamResponse, error) {
	c.mu.Lock()
	c.calls++
	c.mu.Unlock()
	ch := make(chan types.StreamResponse, 1)
	ch <- types.StreamResponse{
		ResponseType: types.ResponseTypeAnswer,
		Content:      c.answer,
		FinishReason: "stop",
		Done:         true,
	}
	close(ch)
	return ch, nil
}

func (c *installerEngineChat) GetModelName() string { return "installer-engine-test" }
func (c *installerEngineChat) GetModelID() string   { return "installer-engine-test" }

func (c *installerEngineChat) callCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

func newRealInstallerTestEngine(t *testing.T, model chat.Chat) *agent.AgentEngine {
	t.Helper()
	engine := agent.NewAgentEngine(
		&types.AgentConfig{MaxIterations: 3},
		model,
		nil,
		event.NewEventBus(),
		nil,
		nil,
		"installer-engine-test",
		"",
	)
	require.NotNil(t, engine, "NewAgentEngine returned nil")
	return engine
}

// The pre-fix shape: openInstallerRun bound installSteerSink unconditionally.
// The real engine folds that sink into its lineage verifier and rejects it at
// the first check, so the installer dies before the model is ever called.
func TestInstallerRealEngineRejectsANonOriginalSteerSink(t *testing.T) {
	fx := newInstallFixture(t)
	model := &installerEngineChat{answer: "done"}
	engine := newRealInstallerTestEngine(t, model)

	verifierCalls := 0
	engine.SetWeKnoraACLSourceLineageVerifier(func(context.Context) error {
		verifierCalls++
		return nil
	})
	engine.SetSteerSink(&installSteerSink{
		service:    fx.svc,
		transcript: &installTranscript{sessionID: "sess-1", assistantMessageID: "msg-1"},
	})

	_, err := engine.Execute(ctxWithTenant(7), "sess-1", "msg-1", "install pdf-tools", nil)
	require.ErrorIs(t, err, agent.ErrAgentSourceLineageDenied,
		"a sink without original-material capability poisons the first lineage check")
	require.Equal(t, 1, verifierCalls, "the first lineage check runs and is refused")
	require.Zero(t, model.callCount(), "the refusal happens before any model call")
}

// The post-fix shape: openInstallerRun leaves the non-original sink unbound, so
// the real engine reaches the model. The installer turn is runnable; only
// steering is unavailable until installSteerSink implements OriginalSteerSink.
func TestInstallerRealEngineRunsWhenSteeringIsUnavailable(t *testing.T) {
	fx := newInstallFixture(t)
	ctx := context.WithValue(ctxWithTenant(7), types.UserIDContextKey, "installer-owner")
	sess, _, err := fx.svc.startMaintenanceSession(ctx, 7, "cfg-1", "install")
	require.NoError(t, err)

	model := &installerEngineChat{answer: "pdf-tools installed"}
	fx.agentSvc.engineOverride = newRealInstallerTestEngine(t, model)

	run, err := fx.svc.openInstallerRun(
		ctx, 7, "cfg-1", sess, installSkillDir,
		&installTranscript{ctx: ctx, sessionID: sess.ID, assistantMessageID: "msg-1"},
	)
	require.NoError(t, err)
	require.Nil(t, run.steer, "a sink without original-material capability stays unbound")

	verifierCallsBefore := fx.sessionSvc.getByIDCalls
	state, err := run.engine.Execute(ctx, sess.ID, "msg-1", "install pdf-tools", nil)
	require.NoError(t, err, "the first lineage check must pass")
	require.NotNil(t, state)
	require.True(t, state.IsComplete)
	require.GreaterOrEqual(t, model.callCount(), 1, "the turn reached the model")
	require.GreaterOrEqual(t, fx.sessionSvc.getByIDCalls-verifierCallsBefore, 1,
		"the bound ACL verifier ran during Execute")
}

// originalInstallSteerSinkStub is a test double of the contract the production
// sink still has to implement. It proves the binding guard is a capability
// check, not a blanket removal of steering.
type originalInstallSteerSinkStub struct {
	installSteerSink
}

func (s *originalInstallSteerSinkStub) PersistSteerMaterial(
	context.Context, string, string, string, string, types.MentionedItems, string,
) (string, *types.SourceLineage, func() error, func(), error) {
	lineage, _ := types.NewCompleteSourceLineage()
	return "user-message", lineage, func() error { return nil }, func() {}, nil
}

var _ types.OriginalSteerSink = (*originalInstallSteerSinkStub)(nil)

type recordingSteerEngine struct {
	interfaces.AgentEngine
	sink types.SteerSink
}

func (e *recordingSteerEngine) SetSteerSink(sink types.SteerSink) { e.sink = sink }

func TestInstallerSteerSinkBindsWhenItCarriesOriginalMaterial(t *testing.T) {
	engine := &recordingSteerEngine{}
	sink := &originalInstallSteerSinkStub{}

	require.True(t, bindInstallerSteerSink(context.Background(), engine, "sess-1", sink))
	require.NotNil(t, engine.sink)
	require.Equal(t, sink, engine.sink)

	unbound := &recordingSteerEngine{}
	require.False(t, bindInstallerSteerSink(
		context.Background(), unbound, "sess-1", &installSteerSink{},
	))
	require.Nil(t, unbound.sink, "a sink without original material must not be bound")
}
