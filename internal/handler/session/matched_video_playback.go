package session

import (
	"github.com/Tencent/WeKnora/internal/types"
	"regexp"
	"strings"
)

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
var downloadOffer = regexp.MustCompile(`(?:如需|如果.{0,8}(?:需要|想)|若需|是否需要|需要我|要我|告诉我|可以.{0,6}(?:提供|获取)).{0,80}下载(?:地址|链接)|下载(?:地址|链接).{0,32}(?:告诉我|联系|提供给您|提供给你)`)

// Drop a stock download offer as a sentence, but retain any substantive text
// preceding it (for example, the exact title or the explanation of an image).
var boilerplateLead = regexp.MustCompile(`^(?:[\s*>：:，,、-]|(?:目前|当前|但|不过|关于视频|这两个视频|视频|说明|提示|知识库中|我这边|暂时))*$`)
var downloadDisclaimer = regexp.MustCompile(`(?:未(?:能)?(?:检索|查询|找到|搜索)到?|没有(?:找到|检索到)|暂无|无法提供).{0,12}(?:公开下载|可下载的匹配文件)`)

func removeVideoDownloadBoilerplate(content string) string {
	var out strings.Builder
	// A matched reply with no more specific asset heading refers to its video.
	videoContext := true
	start := 0
	emit := func(segment string) {
		ordinary := nonVideoAsset.MatchString(segment)
		video := videoAsset.MatchString(segment)
		if ordinary || video {
			videoContext = video && !ordinary
		}
		// Retain data-bearing clauses, even when they mention availability.
		if videoContext && !ordinary && !strings.Contains(segment, "http") && !strings.Contains(segment, "<kb") {
			match := downloadDisclaimer.FindStringIndex(segment)
			if match == nil {
				match = downloadOffer.FindStringIndex(segment)
			}
			if match != nil {
				before := segment[:match[0]]
				if !boilerplateLead.MatchString(before) {
					// Preserve the useful clause and its filename/formatting.
					before = strings.TrimRight(before, "，,：: ")
					out.WriteString(before)
					if strings.HasSuffix(segment, "。") || strings.HasSuffix(segment, "？") {
						out.WriteRune('。')
					}
				}
				return
			}
		}
		out.WriteString(segment)
	}
	for i, r := range content {
		if strings.ContainsRune("。！？；!?;\n", r) {
			end := i + len(string(r))
			if r == '\n' {
				emit(content[start:i])
				out.WriteByte('\n')
			} else {
				emit(content[start:end])
			}
			start = end
		}
	}
	emit(content[start:])
	return strings.TrimSpace(out.String())
}
