package tools

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"regexp"
	"strings"

	"github.com/Tencent/WeKnora/internal/types"
)

// Delimited names can contain spaces, punctuation and CJK characters. Do
// not interpret arbitrary prose about a video as a request to play it.
var quotedVideoName = regexp.MustCompile("(?i)[《「“\x22]([^《》「」“”\x22\\r\\n]{1,255}\\.(?:mp4|webm|mov|m4v|ogg|ogv|mkv))[》」”\x22]")
var plainVideoRequest = regexp.MustCompile("(?i)^(?:请)?(?:播放|play)\\s*([^《》「」“”\x22\\r\\n]{1,255}\\.(?:mp4|webm|mov|m4v|ogg|ogv|mkv))[。.!！ ]*$")

var explicitPlayCommand = regexp.MustCompile(`(?i)(?:^|请|请帮我|帮我|并|并在对话里|在对话窗口内|在对话里|please +)\s*(?:播放|play)\s*$`)

// A pasted title often precedes the instruction and may retain only one
// quotation mark. It still must equal a published attachment name exactly.
var leadingVideoTitle = regexp.MustCompile(`(?i)^[《「“"]?([^《》「」“”，,。！？!?；;\r\n"]{1,255}\.(?:mp4|webm|mov|m4v|ogg|ogv|mkv))[》」”"]?[，,：:。\s]+(.+)$`)
var playClause = regexp.MustCompile(`^(?:请|麻烦)?(?:给我|提供|发我|给出|发一下|发送)?(?:这(?:段|个|条))?(?:视频|附件)?(?:的)?(?:播放链接|在线播放链接|播放地址|观看链接)$|^(?:请|麻烦)?(?:直接|帮我)?(?:在(?:这个)?对话(?:窗口)?(?:中|里|内))?(?:播放|在线播放)(?:这(?:个|段|条)(?:视频|附件))?$`)
var playClauses = regexp.MustCompile(`(?:[，,。！？!?；;]+|以及|然后|并且|并|和)`)

func leadingVideoRequest(query string) (name string, playbackOnly bool) {
	parts := leadingVideoTitle.FindStringSubmatch(strings.TrimSpace(query))
	if len(parts) != 3 {
		return "", false
	}
	found, other := false, false
	for _, clause := range playClauses.Split(parts[2], -1) {
		clause = strings.TrimSpace(clause)
		if clause == "" {
			continue
		}
		if playClause.MatchString(clause) {
			found = true
		} else {
			other = true
		}
	}
	if !found {
		return "", false
	}
	return strings.TrimSpace(parts[1]), !other
}

func requestedGalleryVideoName(query string) string {
	q := strings.TrimSpace(query)
	if len(q) > 4096 {
		return ""
	}
	if name, _ := leadingVideoRequest(q); name != "" {
		return name
	}
	if !(strings.Contains(q, "播放") || strings.Contains(strings.ToLower(q), "play")) {
		return ""
	}
	matches := quotedVideoName.FindAllStringSubmatch(q, 2)
	if len(matches) == 1 && explicitPlayCommand.MatchString(q[:strings.Index(q, matches[0][0])]) {
		return matches[0][1]
	}
	if len(matches) == 0 {
		if match := plainVideoRequest.FindStringSubmatch(q); match != nil {
			return strings.TrimSpace(match[1])
		}
	}
	return ""
}

var playbackOnlyPrefix = regexp.MustCompile(`(?i)^(?:请从\s*[\p{L}\d _-]{1,128}\s*检索并在对话里播放|(?:请)?播放|(?:please\s+)?play\s+)\s*`)

// PlaybackOnlyRequest recognizes commands fully answered by the verified
// player. Any extra instructions keep the normal model and tool path.
func PlaybackOnlyRequest(query, name string) bool {
	q := strings.TrimRight(strings.TrimSpace(query), "。.!！ ")
	if candidate, only := leadingVideoRequest(q); candidate == name && only {
		return true
	}
	prefix := playbackOnlyPrefix.FindStringIndex(q)
	if prefix == nil {
		return false
	}
	argument := strings.TrimSpace(strings.TrimSuffix(q[prefix[1]:], "，给我这段视频的播放链接"))
	return argument == name || argument == "《"+name+"》" || argument == "“"+name+"”" || argument == "\""+name+"\""
}

func exactGalleryVideo(doc *types.Knowledge, name string) []types.MatchedVideo {
	if doc == nil || doc.Channel != types.ChannelDingtalk || doc.ParseStatus != types.ParseStatusCompleted {
		return nil
	}
	var entries []types.MatchedVideo
	if json.Unmarshal([]byte(doc.GetMetadata()["adoc_video_attachments"]), &entries) != nil {
		return nil
	}
	var matches []types.MatchedVideo
	for _, entry := range entries {
		raw, err := hex.DecodeString(entry.ID)
		if err == nil && len(raw) == 32 && entry.Name == name {
			matches = append(matches, entry)
		}
	}
	return matches
}

// RequestedGalleryVideo uses only a reader already enabled on this turn. A
// truncated scope cannot establish uniqueness. Re-authorize the winner and
// check its current publication receipt before sending its stable reference.
func (r *ToolRegistry) RequestedGalleryVideo(ctx context.Context, query string) *types.SearchResult {
	name := requestedGalleryVideoName(query)
	if name == "" || types.RAGSourceLineageFromContext(ctx).RequiresCompleteProducerLineage() {
		return nil
	}
	tool, err := r.GetTool(ToolListDocuments)
	reader, ok := tool.(*ListDocumentsTool)
	if err != nil || !ok || reader.knowledgeService == nil {
		return nil
	}
	store, ok := reader.knowledgeService.(galleryDocumentLookup)
	caller, authorized := types.TenantIDFromContext(ctx)
	if !ok || !authorized || caller == 0 {
		return nil
	}
	var winner *types.SearchResult
	for _, kb := range reader.searchTargets.GetAllKnowledgeBaseIDs() {
		rows, total, err := reader.listScoped(ctx, kb, "", 1, listDocumentsScopeCap)
		if err != nil || int64(len(rows)) != total || total > listDocumentsScopeCap {
			return nil
		}
		for _, doc := range rows {
			if len(exactGalleryVideo(doc, name)) == 0 {
				continue
			}
			allowed, err := reader.knowledgeService.GetKnowledgeBatchWithSharedAccess(ctx, caller, []string{doc.ID})
			if err != nil {
				return nil
			}
			if len(allowed) != 1 || allowed[0] == nil || allowed[0].ID != doc.ID || allowed[0].KnowledgeBaseID != kb {
				continue
			}
			doc, err = authorizeLoadedKnowledge(ctx, reader.searchTargets, allowed[0], reader.knowledgeService)
			if err != nil {
				continue
			}
			node := doc.GetMetadata()["external_id"]
			if node == "" {
				continue
			}
			published, err := store.DingTalkVideoDocuments(ctx, doc.TenantID, kb, []string{node})
			if err != nil {
				return nil
			}
			for _, current := range published {
				if current == nil || current.ID != doc.ID || current.KnowledgeBaseID != kb || current.TenantID != doc.TenantID {
					continue
				}
				for _, v := range exactGalleryVideo(current, name) {
					if winner != nil {
						return nil
					}
					winner = &types.SearchResult{ID: "dingtalk-video:" + current.ID + ":" + v.ID, KnowledgeID: current.ID, KnowledgeBaseID: kb, KnowledgeTitle: current.Title, KnowledgeChannel: types.ChannelDingtalk, MatchedVideos: []types.MatchedVideo{v}}
				}
			}
		}
	}
	return winner
}
