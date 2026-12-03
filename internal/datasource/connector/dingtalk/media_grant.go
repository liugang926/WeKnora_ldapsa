package dingtalk

import "context"

type mediaTokenProviderKey struct{}

// WithMediaTokenProvider attaches only to an authorized source fetch. An empty
// result preserves the existing static credential for legacy sources.
func WithMediaTokenProvider(ctx context.Context, provider func(context.Context) (string, error)) context.Context {
	return context.WithValue(ctx, mediaTokenProviderKey{}, provider)
}
