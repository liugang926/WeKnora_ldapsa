package dingtalk

import (
	"encoding/json"
	"testing"

	"github.com/Tencent/WeKnora/internal/types"
	"github.com/stretchr/testify/require"
)

func TestMatchedGalleryVideosUsesPublishedDocumentAndExactAttachment(t *testing.T) {
	video := types.MatchedVideo{ID: artifactHash([]byte("resource/1")), Name: "install_[v1].mp4"}
	ambiguous := types.MatchedVideo{ID: artifactHash([]byte("other1")), Name: "repeated.mp4"}
	sameName := types.MatchedVideo{ID: artifactHash([]byte("other2")), Name: ambiguous.Name}
	entries, err := json.Marshal([]types.MatchedVideo{video, ambiguous, sameName})
	require.NoError(t, err)
	meta := map[string]string{videoManifestKey: string(entries)}
	const suffix = " · [打开钉钉原文查看附件](https://alidocs.dingtalk.com/i/nodes/123)"
	body := "Attachment: " + escapeText(video.Name) + " (1.0 MB)" + suffix + "\nAttachment: repeated.mp4" + suffix
	require.Equal(t, []types.MatchedVideo{video}, MatchedGalleryVideos(types.ChannelDingtalk, meta, body+"\n"+body))
	require.Empty(t, MatchedGalleryVideos("web", meta, body))
	require.Empty(t, MatchedGalleryVideos(types.ChannelDingtalk, nil, body))
	require.Empty(t, MatchedGalleryVideos(types.ChannelDingtalk, meta, "The video is "+video.Name))
	require.Empty(t, MatchedGalleryVideos(types.ChannelDingtalk, meta, "Attachment: "+escapeText(video.Name)+".zip"+suffix))
	require.Empty(t, MatchedGalleryVideos(types.ChannelDingtalk, meta, "Attachment: repeated.mp4"+suffix))
}
