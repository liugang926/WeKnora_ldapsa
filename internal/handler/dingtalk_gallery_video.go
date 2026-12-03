package handler

import (
	"context"
	"net/http"
	"time"

	"github.com/Tencent/WeKnora/internal/errors"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/gin-gonic/gin"
)

// DingTalkGalleryVideo returns a transient URL after normal document authorization.
func (h *KnowledgeHandler) DingTalkGalleryVideo(c *gin.Context) {
	c.Header("Cache-Control", "private, no-store")
	c.Header("Referrer-Policy", "no-referrer")
	doc, ctx, err := h.resolveKnowledgeAndValidateKBAccess(c, c.Param("id"), types.OrgRoleViewer)
	if err != nil {
		_ = c.Error(err)
		return
	}
	if err = h.checkPublication(ctx, doc); err != nil {
		_ = c.Error(err)
		return
	}
	resolver, ok := h.kgService.(interface {
		DingTalkVideoForKnowledge(context.Context, *types.Knowledge, string) (string, error)
	})
	if !ok {
		_ = c.Error(errors.NewServiceUnavailableError("Video resolver unavailable"))
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	link, err := resolver.DingTalkVideoForKnowledge(ctx, doc, c.Param("videoID"))
	if err != nil {
		_ = c.Error(errors.NewNotFoundError("DingTalk video unavailable"))
		return
	}
	if _, _, err = h.resolveKnowledgeAndValidateKBAccess(c, doc.ID, types.OrgRoleViewer); err != nil {
		_ = c.Error(err)
		return
	}
	if err = h.checkPublication(ctx, doc); err != nil {
		_ = c.Error(err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"success": true, "data": gin.H{"url": link}})
}
