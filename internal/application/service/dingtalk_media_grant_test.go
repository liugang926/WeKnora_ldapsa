package service

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Tencent/WeKnora/internal/application/repository"
	"github.com/Tencent/WeKnora/internal/datasource/connector/dingtalk"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

type grantTestTransport func(*http.Request) (*http.Response, error)

func (fn grantTestTransport) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }

func TestDingTalkMediaConsentAndRotatingRefresh(t *testing.T) {
	t.Setenv("SYSTEM_AES_KEY", "0123456789abcdef0123456789abcdef")
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "media.db")+"?_busy_timeout=5000"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.AutoMigrate(&types.DataSource{}))
	require.NoError(t, db.Exec(
		"CREATE TABLE dingtalk_media_grants (source_id TEXT PRIMARY KEY, sealed TEXT NOT NULL)").Error)
	cfg := &types.DataSourceConfig{Credentials: map[string]any{
		"client_id":     "app",
		"client_secret": "secret", "operator_id": "owner",
	}}
	raw, err := cfg.ToJSON()
	require.NoError(t, err)
	ds := &types.DataSource{
		ID: "source", TenantID: 1, KnowledgeBaseID: "kb",
		Type: types.ConnectorTypeDingTalk, Config: raw,
	}
	require.NoError(t, db.Create(ds).Error)
	svc := &DataSourceService{sourceInputs: repository.NewKnowledgeInputProvenanceStore(db)}
	var refreshes atomic.Int32
	var reject atomic.Bool
	original := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = original })
	http.DefaultTransport = grantTestTransport(func(r *http.Request) (*http.Response, error) {
		status := 200
		var body string
		switch r.URL.String() {
		case dingTalkContactMeEndpoint:
			body = `{"unionId":"owner"}`
		case dingTalkUserTokenEndpoint:
			var args map[string]string
			if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
				return nil, err
			}
			switch args["grantType"] {
			case "authorization_code":
				body = `{"accessToken":"first-access","refreshToken":"first-renew","expiresIn":1}`
			case "refresh_token":
				refreshes.Add(1)
				if reject.Load() {
					status = 400
					body = `{"code":"invalidParameter.refreshToken.notFound"}`
				} else if args["refreshToken"] == "first-renew" {
					body = `{"accessToken":"next-access","refreshToken":"next-renew","expiresIn":7200}`
				}
			}
		default:
			t.Errorf("unexpected upstream path %s", r.URL.Path)
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	ctx := context.Background()
	link, state, err := svc.StartDingTalkMediaConsent(ctx, ds, "admin", "https://site/dingtalk/media-callback")
	require.NoError(t, err)
	parsed, err := url.Parse(link)
	require.NoError(t, err)
	require.Equal(t, state, parsed.Query().Get("state"))
	require.ErrorIs(t, svc.CompleteDingTalkMediaConsent(ctx, ds, "other", state, "code"), errMediaConsent)
	require.NoError(t, svc.CompleteDingTalkMediaConsent(ctx, ds, "admin", state, "code"))
	require.ErrorIs(t, svc.CompleteDingTalkMediaConsent(ctx, ds, "admin", state, "code"), errMediaConsent)
	var cipher string
	require.NoError(t, db.Table("dingtalk_media_grants").Select("sealed").Scan(&cipher).Error)
	require.NotContains(t, cipher, "first-renew")
	require.True(t, strings.HasPrefix(cipher, "enc:v1:"))
	type result struct {
		token string
		err   error
	}
	reads := make(chan result, 2)
	for range 2 {
		go func() { token, err := svc.mediaTokenForFetch(ds)(ctx); reads <- result{token, err} }()
	}
	for range 2 {
		got := <-reads
		require.NoError(t, got.err)
		require.Equal(t, "next-access", got.token)
	}
	require.EqualValues(t, 1, refreshes.Load())
	// The next worker gets only the rotated secret. A revoked grant stops
	// background retries, and changing the source operator isolates the grant.
	require.NoError(t, svc.sourceInputs.WithDingTalkMediaGrant(ctx, ds, func(
		g *repository.DingTalkMediaGrant, _ string,
	) (bool, error) {
		require.Equal(t, "next-renew", g.Refresh)
		g.Expires = time.Now()
		return true, nil
	}))
	reject.Store(true)
	_, err = svc.mediaTokenForFetch(ds)(ctx)
	require.ErrorIs(t, err, dingtalk.ErrNativeMediaAuthorization)
	status, err := svc.DingTalkMediaStatus(ctx, ds)
	require.NoError(t, err)
	require.Equal(t, "reauthorize", status)
	cfg.Credentials["operator_id"] = "different"
	raw, err = cfg.ToJSON()
	require.NoError(t, err)
	require.NoError(t, db.Model(ds).Update("config", raw).Error)
	status, err = svc.DingTalkMediaStatus(ctx, ds)
	require.NoError(t, err)
	require.Equal(t, "unconfigured", status)
}
