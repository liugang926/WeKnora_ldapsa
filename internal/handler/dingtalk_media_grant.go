package handler

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"

	"github.com/Tencent/WeKnora/internal/types"
	"github.com/gin-gonic/gin"
)

type mediaGrantService interface {
	DingTalkMediaStatus(context.Context, *types.DataSource) (string, error)
	StartDingTalkMediaConsent(context.Context, *types.DataSource, string, string) (string, string, error)
	CompleteDingTalkMediaConsent(context.Context, *types.DataSource, string, string, string) error
}

// MediaAuthorization is accessible only to a logged-in administrator who can
// edit the actual source KB. Both halves of the OAuth exchange recheck access.
func (h *DataSourceHandler) MediaAuthorization(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	ctx := c.Request.Context()
	p, ok := types.PrincipalFromContext(ctx)
	if !ok || p.Type != types.PrincipalWebUser || p.ActingVia != "" {
		c.JSON(http.StatusForbidden, gin.H{"error": "请使用管理员账号登录"})
		return
	}
	tenant := h.getTenantID(c)
	ds, status, msg := h.getOwnedDataSource(ctx, tenant, c.Param("id"), types.ResourceActionEdit)
	if status != http.StatusOK {
		c.JSON(status, gin.H{"error": msg})
		return
	}
	if tenant == 0 || ds.TenantID != tenant || ds.Type != types.ConnectorTypeDingTalk {
		c.JSON(http.StatusNotFound, gin.H{"error": "钉钉数据源不存在"})
		return
	}
	svc, ok := h.service.(mediaGrantService)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "媒体授权服务不可用"})
		return
	}
	var data gin.H
	var err error
	switch {
	case c.Request.Method == http.MethodGet:
		var v string
		v, err = svc.DingTalkMediaStatus(ctx, ds)
		data = gin.H{"status": v}
	case strings.HasSuffix(c.FullPath(), "/start"):
		var req struct {
			Redirect string `json:"redirect_uri"`
		}
		if c.ShouldBindJSON(&req) != nil || !validMediaRedirect(req.Redirect, c.Request.Host) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "无效的钉钉授权回调地址"})
			return
		}
		var link, state string
		link, state, err = svc.StartDingTalkMediaConsent(ctx, ds, p.ID, req.Redirect)
		data = gin.H{"authorization_url": link, "state": state}
	default:
		var req struct{ State, Code string }
		if c.ShouldBindJSON(&req) != nil || len(req.State) != 36 || req.Code == "" || len(req.Code) > 2048 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "无效的钉钉授权响应"})
			return
		}
		err = svc.CompleteDingTalkMediaConsent(ctx, ds, p.ID, req.State, req.Code)
		data = gin.H{"status": "authorized"}
	}
	if err != nil {
		var public interface{ PublicMediaConsentError() string }
		if errors.As(err, &public) {
			c.JSON(http.StatusBadRequest, gin.H{"error": public.PublicMediaConsentError()})
			return
		}
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "钉钉媒体授权服务不可用，请检查服务器配置后重试"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"success": true, "data": data})
}

func validMediaRedirect(raw, host string) bool {
	u, err := url.Parse(raw)
	return err == nil && u.Scheme == "https" && strings.EqualFold(u.Host, host) && u.User == nil &&
		u.EscapedPath() == "/dingtalk/media-callback" && u.RawQuery == "" && u.Fragment == ""
}
