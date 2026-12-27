package rpc

import (
	"testing"

	"github.com/gotd/td/tg"
)

func TestAutoMessageEntities(t *testing.T) {
	text := "你好 😀 @alice https://example.com"
	got := autoMessageEntities(text)
	if len(got) != 2 {
		t.Fatalf("entities count = %d, want 2", len(got))
	}
	mention, ok := got[0].(*tg.MessageEntityMention)
	if !ok || mention.Offset != 6 || mention.Length != 6 {
		t.Fatalf("mention = %#v", got[0])
	}
	url, ok := got[1].(*tg.MessageEntityURL)
	if !ok || url.Offset != 13 || url.Length != len("https://example.com") {
		t.Fatalf("url = %#v", got[1])
	}
}
