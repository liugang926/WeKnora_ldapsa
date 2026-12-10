package agent

import (
	"context"
	"encoding/json"
	"github.com/Tencent/WeKnora/internal/event"
	"github.com/Tencent/WeKnora/internal/models/chat"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/stretchr/testify/require"
	"strings"
	"testing"
)

func TestVideoReferencesRequireSuccessfulToolAndRoundTrip(t *testing.T) {
	ctx := context.Background()
	engine := newTestEngine(t, &mockChat{})
	engine.SetSourceLineageVerifier(func(_ context.Context, l *types.SourceLineage) error { return l.RequireComplete() })
	var events int
	engine.eventBus.On(event.EventAgentReferences, func(_ context.Context, evt event.Event) error {
		require.Len(t, evt.Data.(event.AgentReferencesData).References, 1)
		events++
		return nil
	})
	v := types.MatchedVideo{ID: "video", Name: "clip.mp4"}
	source := &types.SearchResult{KnowledgeID: "doc", MatchedVideos: []types.MatchedVideo{v}}
	state := &types.AgentState{}
	result := &types.ToolResult{VideoReferences: []*types.SearchResult{source}, SourceLineage: independentAgentInput()}
	step := &types.AgentStep{ToolCalls: []types.ToolCall{{ID: "call", Result: result}}}
	engine.publishVideoReferences(ctx, state, step, "session")
	require.Zero(t, events)
	result.Success = true
	engine.publishVideoReferences(ctx, state, step, "session")
	engine.publishVideoReferences(ctx, state, step, "session")
	require.Equal(t, 1, events)
	require.Equal(t, []*types.SearchResult{source}, state.KnowledgeRefs)
	stored, err := json.Marshal(types.References(state.KnowledgeRefs))
	require.NoError(t, err)
	var back types.References
	require.NoError(t, json.Unmarshal(stored, &back))
	require.Equal(t, source, back[0])
}

func TestGalleryPlaybackGuidanceUsesPublishedReferences(t *testing.T) {
	messages := []chat.Message{{Role: "system", Content: "policy"}, {Role: "user", Content: "question"}}
	addGalleryPlaybackGuidance(messages, []*types.SearchResult{{KnowledgeID: "document"}})
	require.Equal(t, "policy", messages[0].Content)
	refs := []*types.SearchResult{{KnowledgeID: "document", MatchedVideos: []types.MatchedVideo{{ID: "id", Name: "untrusted title"}}}}
	addGalleryPlaybackGuidance(messages, refs)
	addGalleryPlaybackGuidance(messages, refs)
	require.Equal(t, 1, strings.Count(messages[0].Content, galleryPlaybackGuidance))
	require.NotContains(t, messages[0].Content, "untrusted title")
	require.Equal(t, "question", messages[1].Content)
}
