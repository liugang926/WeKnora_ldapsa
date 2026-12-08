package handler

import (
	"net/http"

	"github.com/Tencent/WeKnora/internal/middleware"
	"github.com/gin-gonic/gin"
)

func (h *EmbedChannelHandler) EmbedReplyVideo(c *gin.Context) {
	c.Header("Cache-Control", "private, no-store")
	c.Header("Referrer-Policy", "no-referrer")
	if err := h.ensureEmbedSession(c); err != nil {
		return
	}
	ch, _ := middleware.EmbedChannelFromContext(c.Request.Context())
	sessionID, messageID := c.Param("session_id"), c.Param("message_id")
	knowledgeID, videoID := c.Param("id"), c.Param("videoID")
	// The client can name a key but only the persisted, authorized message
	// can establish membership. Recheck in case the answer is removed during I/O.
	admitted := func() bool {
		msg, err := h.messageHandler.MessageService.GetMessage(c.Request.Context(), sessionID, messageID)
		if err != nil || msg == nil || msg.ID != messageID || msg.SessionID != sessionID ||
			msg.Role != "assistant" || !msg.IsCompleted || msg.AgentID != ch.AgentID || msg.AgentTenantID != ch.TenantID {
			return false
		}
		for _, ref := range msg.KnowledgeReferences {
			if ref == nil || ref.KnowledgeID != knowledgeID {
				continue
			}
			for _, video := range ref.MatchedVideos {
				if video.ID == videoID {
					return true
				}
			}
		}
		return false
	}
	if !admitted() {
		c.JSON(http.StatusNotFound, gin.H{"error": "video unavailable"})
		return
	}
	link, err := h.embedSvc.ResolveReplyVideo(c.Request.Context(), ch, knowledgeID, videoID)
	if err != nil || !admitted() {
		c.JSON(http.StatusNotFound, gin.H{"error": "video unavailable"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"success": true, "data": gin.H{"url": link}})
}
