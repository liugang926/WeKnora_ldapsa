package dingtalk

import (
	"net/url"
	"path"
	"regexp"
	"strings"
)

// DingTalk's exported attachment references use a node URL with a nested
// iframeQuery=anchorId=... parameter. A resourceId identifies a file, and
// cannot stand in for a document anchor.
var videoLinkID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,256}$`)

func videoAttachmentReference(nodeID string, attachment attachmentBlock) string {
	if !videoLinkID.MatchString(nodeID) || !isVideoAttachment(attachment) {
		return ""
	}
	nodePath := "/i/nodes/" + nodeID
	nodeURL := "https://alidocs.dingtalk.com" + nodePath
	for _, candidate := range []string{attachment.URL, attachment.Src, attachment.ResourceURL} {
		if target := videoNodeAnchor(candidate, nodePath); target != "" {
			return " · [在钉钉查看视频附件](" + target + ")"
		}
	}
	return " · [打开钉钉原文查看附件](" + nodeURL + ")"
}

func isVideoAttachment(attachment attachmentBlock) bool {
	if strings.HasPrefix(strings.ToLower(attachment.Type), "video/") {
		return true
	}
	switch strings.ToLower(path.Ext(strings.TrimSpace(attachment.Name))) {
	case ".mp4", ".m4v", ".mov", ".mkv", ".avi", ".webm", ".wmv", ".mpeg", ".mpg", ".flv", ".3gp":
		return true
	}
	return false
}

func videoNodeAnchor(candidate, nodePath string) string {
	u, err := url.Parse(candidate)
	if err != nil || u.Scheme != "https" || !strings.EqualFold(u.Host, "alidocs.dingtalk.com") ||
		u.User != nil || u.EscapedPath() != nodePath || u.Fragment != "" {
		return ""
	}
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil || len(q) != 1 || len(q["iframeQuery"]) != 1 {
		return ""
	}
	inner, err := url.ParseQuery(q.Get("iframeQuery"))
	if err != nil || len(inner) != 1 || len(inner["anchorId"]) != 1 || !videoLinkID.MatchString(inner.Get("anchorId")) {
		return ""
	}
	return "https://alidocs.dingtalk.com" + nodePath + "?" + q.Encode()
}
