package handler

import (
	"context"
	"net/http"
	"testing"

	"github.com/Tencent/WeKnora/internal/application/service"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/types/interfaces"
	"github.com/gin-gonic/gin"
)

type replyVideoMessages struct {
	interfaces.MessageService
	message *types.Message
}

func (s *replyVideoMessages) GetMessage(context.Context, string, string) (*types.Message, error) {
	return s.message, nil
}

type replyVideoChannel struct {
	interfaces.EmbedChannelService
	calls int
}

func (s *replyVideoChannel) ResolveReplyVideo(context.Context, *types.EmbedChannel, string, string) (string, error) {
	s.calls++
	return "https://example.test/video", nil
}

func TestEmbedReplyVideoMembership(t *testing.T) {
	t.Setenv("SYSTEM_SIGNING_KEY", "")
	t.Setenv("SYSTEM_AES_KEY", "test-embed-signing-key-32-bytes!!!")
	channel := testEmbedChannel()
	channel.AgentID = "agent"
	for _, tc := range []struct {
		name             string
		change           func(*types.Message)
		invalidSignature bool
		want             int
	}{
		{"cited", func(*types.Message) {}, false, 200},
		{"other session", func(m *types.Message) { m.SessionID = "another" }, false, 404},
		{"other reply", func(m *types.Message) { m.ID = "another" }, false, 404},
		{"still generating", func(m *types.Message) { m.IsCompleted = false }, false, 404},
		{"visitors own text", func(m *types.Message) { m.Role = "user" }, false, 404},
		{"other agent", func(m *types.Message) { m.AgentID = "other" }, false, 404},
		{"other tenant", func(m *types.Message) { m.AgentTenantID++ }, false, 404},
		{"other document", func(m *types.Message) { m.KnowledgeReferences[0].KnowledgeID = "other" }, false, 404},
		{"other video", func(m *types.Message) { m.KnowledgeReferences[0].MatchedVideos[0].ID = "other" }, false, 404},
		{"another visitor", func(*types.Message) {}, true, 403},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msg := &types.Message{ID: "answer", SessionID: testEmbedSessionID, Role: "assistant", IsCompleted: true,
				AgentID: channel.AgentID, AgentTenantID: channel.TenantID, KnowledgeReferences: types.References{
					{KnowledgeID: "doc", MatchedVideos: []types.MatchedVideo{{ID: "video"}}},
				}}
			tc.change(msg)
			sig := service.SignEmbedSessionHandle(channel, testEmbedSessionID)
			if tc.invalidSignature {
				sig = service.SignEmbedSessionHandle(channel, "other-session")
			}
			c, w := newEnsureEmbedSessionCtx(channel, testEmbedSessionID, sig)
			c.Params = append(c.Params, gin.Param{Key: "message_id", Value: "answer"}, gin.Param{Key: "id", Value: "doc"}, gin.Param{Key: "videoID", Value: "video"})
			resolver := &replyVideoChannel{}
			h := &EmbedChannelHandler{sessionService: &stubSessionServiceForEmbed{sessions: map[string]*types.Session{testEmbedSessionID: validEmbedSession(channel)}}, messageHandler: &MessageHandler{MessageService: &replyVideoMessages{message: msg}}, embedSvc: resolver}
			h.EmbedReplyVideo(c)
			if w.Code != tc.want || (resolver.calls == 1) != (tc.want == http.StatusOK) {
				t.Errorf("status=%d signer calls=%d", w.Code, resolver.calls)
			}
		})
	}
}
