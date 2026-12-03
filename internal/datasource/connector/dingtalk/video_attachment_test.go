package dingtalk

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestVideoAttachmentLinksRetainSourceAnchor(t *testing.T) {
	const node = "node-1"
	const base = "https://alidocs.dingtalk.com/i/nodes/node-1"
	blocks := []json.RawMessage{
		rawJSON(`{
  "blockType": "attachment",
  "attachment": {
    "name": "videoA.mp4",
    "src": "https://alidocs.dingtalk.com/i/nodes/node-1?iframeQuery=anchorId%3Da-1"
  }
}`),
		rawJSON(`{
  "blockType": "attachment",
  "attachment": {
    "name": "videoB.mov",
    "resourceUrl": "https://alidocs.dingtalk.com/i/nodes/node-1?iframeQuery=anchorId%3Da-2"
  }
}`),
		rawJSON(`{"blockType":"attachment","attachment":{"name":"videoC.MP4","resourceId":"credential-not-anchor"}}`),
		rawJSON(`{"blockType":"attachment","attachment":{"name":"slides.pptx","size":123}}`),
	}
	got := renderDocumentWithImages("", blocks, nil, node).Markdown
	for _, want := range []string{
		"Attachment: videoA.mp4 · [在钉钉查看视频附件](" + base + "?iframeQuery=anchorId%3Da-1)",
		"Attachment: videoB.mov · [在钉钉查看视频附件](" + base + "?iframeQuery=anchorId%3Da-2)",
		"Attachment: videoC.MP4 · [打开钉钉原文查看附件](" + base + ")",
		"Attachment: slides.pptx (123.0 B)",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in %q", want, got)
		}
	}
	if strings.Contains(got, "credential-not-anchor") {
		t.Fatal("resource ID leaked")
	}
}

func TestVideoAttachmentRejectsUntrustedOrTemporaryLink(t *testing.T) {
	const path = "/i/nodes/node-1"
	const base = "https://alidocs.dingtalk.com" + path
	for _, candidate := range []string{
		base + "?iframeQuery=anchorId%3Da&token=secret",
		base + "?iframeQuery=anchorId%3Da%26credential%3Dsecret",
		base + "?iframeQuery=anchorId%3Da&iframeQuery=anchorId%3Db",
		base + "?iframeQuery=anchorId%3Da%2529", base + "?iframeQuery=anchorId%3Da#fragment",
		"https://alidocs.dingtalk.com/i/nodes/other?iframeQuery=anchorId%3Da",
		"https://evil.example" + path + "?iframeQuery=anchorId%3Da",
		"https://user@alidocs.dingtalk.com" + path + "?iframeQuery=anchorId%3Da",
	} {
		if got := videoNodeAnchor(candidate, path); got != "" {
			t.Errorf("unexpected retained link %q", got)
		}
	}
}
