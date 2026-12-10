package tools

import (
	"context"
	"encoding/json"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/stretchr/testify/require"
	"strings"
	"testing"
)

type requestedGalleryFixture struct {
	*readDocKnowledgeService
	visible   bool
	published []*types.Knowledge
}

func (f *requestedGalleryFixture) GetKnowledgeBatchWithSharedAccess(_ context.Context, _ uint64, ids []string) ([]*types.Knowledge, error) {
	if f.visible {
		return []*types.Knowledge{f.docs[ids[0]]}, nil
	}
	return nil, nil
}
func (f *requestedGalleryFixture) DingTalkVideoDocuments(context.Context, uint64, string, []string) ([]*types.Knowledge, error) {
	return f.published, nil
}
func TestExplicitGalleryPlayRequest(t *testing.T) {
	const name = "双臂安装视频教程(新款支架)-CH.mp4"
	const query = "请从 Customer Knowledge Base 检索并在对话里播放《" + name + "》，给我这段视频的播放链接。"
	require.Equal(t, name, requestedGalleryVideoName(query))
	for _, q := range []string{"请解释《" + name + "》的内容", "不要播放《" + name + "》", "为什么无法播放《" + name + "》", "请播放《a.mp4》和《b.mp4》"} {
		require.Empty(t, requestedGalleryVideoName(q))
	}
	key := strings.Repeat("a", 64)
	manifest, _ := json.Marshal([]types.MatchedVideo{{ID: key, Name: name}})
	meta, _ := json.Marshal(map[string]string{"adoc_video_attachments": string(manifest), "external_id": "published_node"})
	doc := &types.Knowledge{ID: "real", Title: "安装.adoc.md", Channel: types.ChannelDingtalk, ParseStatus: types.ParseStatusCompleted, TenantID: 7, KnowledgeBaseID: "kb", Metadata: meta}
	other := &types.Knowledge{ID: "similar", Title: "安装.docx", TenantID: 7, KnowledgeBaseID: "kb"}
	f := &requestedGalleryFixture{readDocKnowledgeService: &readDocKnowledgeService{docs: map[string]*types.Knowledge{"real": doc, "similar": other}, pages: map[string]*types.PageResult{"kb": {Data: []*types.Knowledge{other, doc}}}}, visible: true, published: []*types.Knowledge{doc}}
	r := NewToolRegistry()
	r.RegisterTool(NewListDocumentsTool(f, types.SearchTargets{{Type: types.SearchTargetTypeKnowledgeBase, KnowledgeBaseID: "kb", TenantID: 7}}))
	ctx := types.WithRAGSourceLineage(context.WithValue(context.Background(), types.TenantIDContextKey, uint64(7)), types.NewWeKnoraACLSourceLineage(func(context.Context, *types.SourceLineage) error { return nil }))
	got := r.RequestedGalleryVideo(ctx, query)
	require.NotNil(t, got)
	require.Equal(t, doc.ID, got.KnowledgeID)
	require.Equal(t, key, got.MatchedVideos[0].ID)
	f.visible = false
	require.Nil(t, r.RequestedGalleryVideo(ctx, query))
	f.visible = true
	f.published = nil
	require.Nil(t, r.RequestedGalleryVideo(ctx, query))
	another := *doc
	another.ID = "second"
	f.docs["second"] = &another
	f.pages["kb"].Data = []*types.Knowledge{doc, &another}
	f.published = []*types.Knowledge{doc, &another}
	require.Nil(t, r.RequestedGalleryVideo(ctx, query))
}

func TestPlaybackOnlyRequestKeepsMixedQuestionsInAgent(t *testing.T) {
	name := "双臂安装视频教程(新款支架)-CH.mp4"
	require.True(t, PlaybackOnlyRequest("请从 Customer Knowledge Base 检索并在对话里播放《"+name+"》，给我这段视频的播放链接。", name))
	require.True(t, PlaybackOnlyRequest("请播放《"+name+"》。", name))
	require.False(t, PlaybackOnlyRequest("请播放《"+name+"》，并介绍安装工具。", name))
}

func TestLeadingVideoPlayRequest(t *testing.T) {
	name := "双臂安装视频教程(新款支架)-CH.mp4"
	query := name + "》，给我这段视频的播放链接以及播放这个视频"
	require.Equal(t, name, requestedGalleryVideoName(query))
	require.True(t, PlaybackOnlyRequest(query, name))
	mixed := "《" + name + "》，给我播放链接，并说明安装步骤。"
	require.Equal(t, name, requestedGalleryVideoName(mixed))
	require.False(t, PlaybackOnlyRequest(mixed, name))
	require.Empty(t, requestedGalleryVideoName(name+"，不要播放这个视频"))
}
