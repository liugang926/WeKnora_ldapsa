package service

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/Tencent/WeKnora/internal/application/repository"
	"github.com/Tencent/WeKnora/internal/datasource/connector/dingtalk"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/google/uuid"
)

type mediaConsentError string

func (e mediaConsentError) Error() string                   { return string(e) }
func (e mediaConsentError) PublicMediaConsentError() string { return string(e) }

const errMediaReauthorize = mediaConsentError("请在钉钉数据源设置中重新授权读取文档图片")

var errMediaUnavailable = errors.New("钉钉媒体授权服务暂不可用")

const errMediaConsent = mediaConsentError("本次钉钉媒体授权已失效，请重新发起")

func mediaStatus(g *repository.DingTalkMediaGrant) string {
	switch {
	case g.Reauthorize:
		return "reauthorize"
	case g.Refresh != "":
		return "authorized"
	default:
		return "unconfigured"
	}
}

// DingTalkMediaStatus reports the renewable grant status without exposing credentials.
func (s *DataSourceService) DingTalkMediaStatus(ctx context.Context, ds *types.DataSource) (string, error) {
	var status string
	err := s.sourceInputs.WithDingTalkMediaGrant(ctx, ds, func(
		g *repository.DingTalkMediaGrant, _ string,
	) (bool, error) {
		status = mediaStatus(g)
		return false, nil
	})
	return status, err
}

func mediaDigest(s string) string {
	digest := sha256.Sum256([]byte(s))
	return hex.EncodeToString(digest[:])
}

// StartDingTalkMediaConsent issues a time-limited consent bound to an administrator and source.
func (s *DataSourceService) StartDingTalkMediaConsent(
	ctx context.Context, ds *types.DataSource, actor, redirect string,
) (string, string, error) {
	state := uuid.NewString()
	var link string
	err := s.sourceInputs.WithDingTalkMediaGrant(ctx, ds, func(
		g *repository.DingTalkMediaGrant, _ string,
	) (bool, error) {
		g.PendingDigest = mediaDigest(state)
		g.PendingActor = actor
		g.PendingUntil = time.Now().Add(10 * time.Minute)
		link = (&dingTalkHTTPClient{appKey: g.ClientID}).BuildAuthorizeURL(redirect, state)
		return true, nil
	})
	return link, state, err
}

type mediaTokenResponse struct {
	AccessToken  string `json:"accessToken"`
	RefreshToken string `json:"refreshToken"`
	ExpireIn     int64  `json:"expireIn"`
	ExpiresIn    int64  `json:"expiresIn"`
	Code         string `json:"code"`
}

func mediaHTTPClient() *http.Client {
	return &http.Client{
		Timeout:       dingTalkRequestTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// A rotating refresh token must never be blindly retried; a transport failure
// can mean the provider accepted it but its response was lost.
func exchangeMediaToken(
	ctx context.Context, client *http.Client, app, secret, code, refresh string,
) (mediaTokenResponse, error) {
	var result mediaTokenResponse
	fields := map[string]string{"clientId": app, "clientSecret": secret}
	if refresh != "" {
		fields["grantType"] = "refresh_token"
		fields["refreshToken"] = refresh
	} else {
		fields["grantType"] = "authorization_code"
		fields["code"] = code
	}
	body, err := json.Marshal(fields)
	if err != nil {
		return result, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, dingTalkUserTokenEndpoint, bytes.NewReader(body))
	if err != nil {
		return result, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return result, errMediaUnavailable
	}
	defer func() { _ = resp.Body.Close() }()
	if err = json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&result); err != nil {
		return result, errMediaUnavailable
	}
	if resp.StatusCode != http.StatusOK {
		code := strings.ToLower(strings.NewReplacer("_", "", "-", "", ".", "").Replace(result.Code))
		if code == "invalidgrant" || code == "invalidcode" || code == "invalidauthcode" ||
			(strings.Contains(code, "refreshtoken") &&
				(strings.Contains(code, "invalid") || strings.Contains(code, "expired") ||
					strings.Contains(code, "notfound") || strings.Contains(code, "revoked"))) {
			return result, errMediaReauthorize
		}
		return result, errMediaUnavailable
	}
	if result.ExpireIn != 0 {
		result.ExpiresIn = result.ExpireIn
	}
	if result.AccessToken == "" || result.RefreshToken == "" ||
		result.ExpiresIn <= 0 || result.ExpiresIn > 365*24*3600 {
		return result, errMediaUnavailable
	}
	return result, nil
}

func applyMediaToken(g *repository.DingTalkMediaGrant, t mediaTokenResponse) {
	g.Access = t.AccessToken
	g.Refresh = t.RefreshToken
	g.Expires = time.Now().Add(time.Duration(t.ExpiresIn) * time.Second)
	g.Reauthorize = false
}

// CompleteDingTalkMediaConsent finishes the one-time exchange and verifies the source operator.
func (s *DataSourceService) CompleteDingTalkMediaConsent(
	ctx context.Context, ds *types.DataSource, actor, state, code string,
) error {
	var outcome error
	err := s.sourceInputs.WithDingTalkMediaGrant(ctx, ds, func(
		g *repository.DingTalkMediaGrant, secret string,
	) (bool, error) {
		if g.PendingActor != actor || !time.Now().Before(g.PendingUntil) ||
			subtle.ConstantTimeCompare([]byte(g.PendingDigest), []byte(mediaDigest(state))) != 1 {
			return false, errMediaConsent
		}
		// Consume the attempt before returning any exchange or identity error;
		// keep a previous working grant intact on an unsuccessful replacement.
		g.PendingActor = ""
		g.PendingDigest = ""
		g.PendingUntil = time.Time{}
		httpClient := mediaHTTPClient()
		token, err := exchangeMediaToken(ctx, httpClient, g.ClientID, secret, code, "")
		if err != nil {
			outcome = err
			return true, nil
		}
		client := &dingTalkHTTPClient{httpClient: httpClient}
		union, _, _, err := client.GetUserContactMe(ctx, token.AccessToken)
		if err != nil {
			outcome = mediaConsentError("无法核对钉钉授权账号，请检查应用读取当前用户身份的权限")
			return true, nil
		}
		if union != g.Operator {
			outcome = mediaConsentError("请使用此数据源配置的钉钉操作人账号授权")
			return true, nil
		}
		applyMediaToken(g, token)
		return true, nil
	})
	if err != nil {
		return err
	}
	return outcome
}

// Cache within one fetch only. Separate workers serialize the actual rotation
// in the database; long-running batches can renew a second time if needed.
func (s *DataSourceService) mediaTokenForFetch(ds *types.DataSource) func(context.Context) (string, error) {
	var mu sync.Mutex
	var token string
	var expires time.Time
	return func(ctx context.Context) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		now := time.Now()
		if now.Before(expires) {
			return token, nil
		}
		var outcome error
		var nextToken string
		var nextExpiry time.Time
		err := s.sourceInputs.WithDingTalkMediaGrant(ctx, ds, func(
			g *repository.DingTalkMediaGrant, secret string,
		) (bool, error) {
			if g.Reauthorize {
				return false, errMediaReauthorize
			}
			if g.Refresh == "" {
				nextExpiry = now.Add(time.Minute)
				return false, nil
			}
			changed := false
			if !now.Add(time.Minute).Before(g.Expires) {
				fresh, err := exchangeMediaToken(ctx, mediaHTTPClient(), g.ClientID, secret, "", g.Refresh)
				if errors.Is(err, errMediaReauthorize) {
					g.Access = ""
					g.Refresh = ""
					g.Reauthorize = true
					outcome = err
					return true, nil
				}
				if err != nil {
					return false, err
				}
				applyMediaToken(g, fresh)
				changed = true
			}
			nextToken = g.Access
			nextExpiry = g.Expires.Add(-time.Minute)
			return changed, nil
		})
		if errors.Is(err, errMediaReauthorize) || errors.Is(outcome, errMediaReauthorize) {
			return "", dingtalk.ErrNativeMediaAuthorization
		}
		if err != nil {
			return "", err
		}
		if outcome != nil {
			return "", outcome
		}
		token = nextToken
		expires = nextExpiry
		return token, nil
	}
}
