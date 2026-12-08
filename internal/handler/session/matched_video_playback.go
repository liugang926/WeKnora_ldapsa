package session

import (
	"context"
	"github.com/Tencent/WeKnora/internal/types"
	"regexp"
	"strings"
)

func embedVideoGuidanceEnabled(ctx context.Context, agent *types.CustomAgent) bool {
	channel, _ := ctx.Value(types.EmbedChannelContextKey).(*types.EmbedChannel)
	return agent != nil && agent.Config.EmbedVideoPlaybackGuidance && channel != nil &&
		channel.Enabled && channel.AgentID == agent.ID && channel.TenantID == agent.TenantID
}

// clarifyMatchedVideoPlayback adds playback guidance only for videos bound to the final reply.
func clarifyMatchedVideoPlayback(content string, refs types.References) string {
	if strings.TrimSpace(content) == "" {
		return content
	}
	names := make([]string, 0)
	seen := make(map[string]bool)
	for _, ref := range refs {
		if ref == nil || ref.KnowledgeID == "" {
			continue
		}
		for _, video := range ref.MatchedVideos {
			name := strings.TrimSpace(video.Name)
			if video.ID != "" && name != "" && !seen[name] {
				names = append(names, name)
				seen[name] = true
			}
		}
	}
	if len(names) == 0 {
		return content
	}
	content = removeVideoDownloadBoilerplate(content)
	var missing []string
	for _, name := range names {
		if !strings.Contains(content, name) {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		content += "\n\n" + strings.Join(missing, "\n\n")
	}
	if !strings.Contains(content, "在对应文件名下播放") {
		content = strings.TrimSpace(content) + "\n\n请在对应文件名下播放。"
	}
	return content
}

// Scope a generic download disclaimer to its nearest asset description, rather
// than an unrelated drawing, image or document elsewhere in the answer.
var nonVideoAsset = regexp.MustCompile(`(?i)图纸|图文|附件文档|说明书|配套文档|文档附件|手册|幻灯片|压缩包|\b(pdf|pptx?|docx?|xlsx?|zip|step|dwg)\b`)
var videoAsset = regexp.MustCompile(`(?i)视频|录像|录屏|\.mp4\b`)

// Only remove a complete, recognized clause. Text on either side may contain
// instructions, attachment details, or safety warnings.
var videoDownloadTemplates = map[string]bool{
	"未检索到可公开下载的匹配文件":      true,
	"需要我帮您获取下载链接吗":        true,
	"需要我帮您获取视频下载链接吗":      true,
	"需要我帮您获取某个具体文件的下载链接吗": true,
}

func removeVideoDownloadBoilerplate(content string) string {
	var out strings.Builder
	videoContext := true
	pending := ""
	start := 0
	emit := func(clause, delimiter string) {
		trimmed := strings.TrimSpace(clause)
		if nonVideoAsset.MatchString(trimmed) {
			videoContext = false
		} else if videoAsset.MatchString(trimmed) {
			videoContext = true
		}
		if videoContext && videoDownloadTemplates[trimmed] {
			if pending == "，" || pending == "," {
				pending = delimiter
			}
			return
		}
		out.WriteString(pending)
		out.WriteString(clause)
		pending = delimiter
	}
	for i, r := range content {
		if strings.ContainsRune("，,。！？；!?;\n", r) {
			emit(content[start:i], string(r))
			start = i + len(string(r))
		}
	}
	emit(content[start:], "")
	return strings.TrimSpace(out.String())
}
