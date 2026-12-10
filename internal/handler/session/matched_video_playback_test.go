package session

import (
	"context"
	"github.com/Tencent/WeKnora/internal/event"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMatchedVideoCompletionWording(t *testing.T) {
	refs := types.References{&types.SearchResult{KnowledgeID: "k", MatchedVideos: []types.MatchedVideo{{ID: "v", Name: "安装.mp4"}}}}
	for _, tc := range []struct{ input, keep, drop string }{
		{"如图所示。安装.mp4。未检索到可公开下载的匹配文件。需要我帮您获取下载链接吗？", "如图所示", "下载"},
		{"配套 PDF 附件暂不提供。关于视频，未检索到可公开下载的匹配文件。", "配套 PDF 附件暂不提供", "未检索"},
		{"安装.mp4。配套资料.pptx：未检索到可公开下载的匹配文件。", "配套资料.pptx：未检索到可公开下载的匹配文件", ""},
		{"安装.mp4。配套文档：产品.pptx。未检索到可公开下载的匹配文件。", "未检索到可公开下载的匹配文件", ""},
		{"安装.mp4，未检索到可公开下载的匹配文件。", "安装.mp4。", "未检索"},
		{"安装.mp4。未检索到可公开下载的匹配文件，但安装前必须先切断电源。", "但安装前必须先切断电源。", "未检索"},
		{"安装.mp4。未检索到可公开下载的匹配文件，安装前必须先切断电源。另见资料.pptx。", "安装前必须先切断电源。另见资料.pptx。", "未检索"},
		{"安装.mp4。检测项：未检索到可公开下载的匹配文件时应记录结果。", "检测项：未检索到可公开下载的匹配文件时应记录结果。", ""},
		{"安装.mp4。下载地址见 https://example.com/item 。", "https://example.com/item", ""},
	} {
		msg := &types.Message{ID: "m", Content: tc.input, KnowledgeReferences: refs}
		stream := &completionEventRecorder{}
		h := NewAgentStreamHandler(context.Background(), "s", "m", "req", 1, time.Now(), msg, stream, nil, nil, nil, nil)
		h.embedVideoPlaybackGuidance = true
		require.NoError(t, h.handleComplete(context.Background(), event.Event{Data: event.AgentCompleteData{MessageID: "m"}}))
		require.NoError(t, h.publishCompletion(context.Background()))
		require.Equal(t, msg.Content, stream.events[len(stream.events)-1].Data["final_content"])
		require.Contains(t, msg.Content, tc.keep)
		if tc.drop != "" {
			require.NotContains(t, msg.Content, tc.drop)
		}
		require.Contains(t, msg.Content, "请在对应文件名下播放。")
		require.Equal(t, msg.Content, clarifyMatchedVideoPlayback(msg.Content, refs))
		require.Equal(t, tc.input, clarifyMatchedVideoPlayback(tc.input, nil))
	}
}

func TestEmbedVideoGuidanceScope(t *testing.T) {
	a := &types.CustomAgent{ID: "assistant", TenantID: 1}
	ch := &types.EmbedChannel{AgentID: a.ID, TenantID: 1, Enabled: true}
	ctx := context.WithValue(context.Background(), types.EmbedChannelContextKey, ch)
	require.False(t, embedVideoGuidanceEnabled(ctx, a))
	a.Config.EmbedVideoPlaybackGuidance = true
	require.True(t, embedVideoGuidanceEnabled(ctx, a))
	require.False(t, embedVideoGuidanceEnabled(context.Background(), a))
	require.False(t, embedVideoGuidanceEnabled(ctx, nil))
	ch.AgentID = "other"
	require.False(t, embedVideoGuidanceEnabled(ctx, a))
	ch.AgentID = a.ID
	ch.TenantID = 2
	require.False(t, embedVideoGuidanceEnabled(ctx, a))
	ch.TenantID = 1
	ch.Enabled = false
	require.False(t, embedVideoGuidanceEnabled(ctx, a))
}

func TestParsedEmbedVideoGuidanceSurvivesRequestClone(t *testing.T) {
	agent := &types.CustomAgent{ID: "assistant", TenantID: 1}
	agent.Config.EmbedVideoPlaybackGuidance = true
	h := &Handler{
		sessionService:     modeSessionService{owned: map[string]bool{"s": true}},
		customAgentService: &resolveOwnAgentStub{agent: agent},
	}
	for _, trusted := range []bool{false, true} {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Params = gin.Params{{Key: "session_id", Value: "s"}}
		c.Request = httptest.NewRequest("POST", "/agent-chat/s", strings.NewReader(`{"query":"安装","agent_id":"assistant","channel":"embed"}`))
		c.Request.Header.Set("Content-Type", "application/json")
		if trusted {
			channel := &types.EmbedChannel{AgentID: agent.ID, TenantID: agent.TenantID, Enabled: true}
			c.Request = c.Request.WithContext(context.WithValue(c.Request.Context(), types.EmbedChannelContextKey, channel))
		}
		parsed, _, err := h.parseQARequest(c, "AgentQA")
		require.NoError(t, err)
		require.Nil(t, parsed.ctx.Value(types.EmbedChannelContextKey))
		require.Equal(t, trusted, parsed.embedVideoPlaybackGuidance)
	}
}
