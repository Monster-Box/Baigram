package rpc

import (
	"context"
	"testing"
	"time"

	"github.com/Monster-Box/Baigram/database"
	"github.com/gotd/td/tg"
)

func TestWebPreviewPresentationStates(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "PresA")
	time.Sleep(time.Millisecond)
	bob := newTestUser(t, st, "PresB")
	ctx := context.Background()

	rawURL := "https://example.com/presentation?x=1"
	normalized, _ := normalizePreviewURL(rawURL)
	hash := previewDBHash(normalized)
	img := testPreviewJPEG(t, 8, 6)
	rec := database.WebPreview{
		URL: normalized, Title: "Presentation Title", SiteName: "example.com",
		DisplayURL: "example.com", Type: "article", State: webPreviewStateDone,
		ContentHash: 777, Image: img, ImageWidth: 8, ImageHeight: 6,
		RefreshedAt: time.Now().Unix(), ExpiresAt: time.Now().Add(time.Hour).Unix(),
	}
	if err := st.PutWebPreview(ctx, hash, rec); err != nil {
		t.Fatalf("seed preview: %v", err)
	}
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM web_preview_cache WHERE url_hash=?`, hash)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=? OR to_id=?`, alice.ID, alice.ID)
	})

	// Without client flags the server emits neither force flag; has_large_media
	// still advertises that a large preview photo is available.
	sent, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: inputPeerOf(bob), RandomID: 661001, Message: "看看 " + rawURL,
	})
	if err != nil {
		t.Fatalf("sendMessage: %v", err)
	}
	msgs := updatesMessages(t, sent)
	if len(msgs) != 1 {
		t.Fatalf("send echo = %#v", sent)
	}
	msg := msgs[0]
	if msg.InvertMedia {
		t.Fatal("server must not invent invert_media without client input")
	}
	wp, ok := msg.Media.(*tg.MessageMediaWebPage)
	if !ok || wp.ForceLargeMedia || wp.ForceSmallMedia {
		t.Fatalf("default preview media = %#v", msg.Media)
	}
	page, _ := wp.Webpage.(*tg.WebPage)
	if page == nil || !page.HasLargeMedia || page.Photo == nil {
		t.Fatalf("default preview page = %#v", wp.Webpage)
	}

	edit := func(caller int64, req *tg.MessagesEditMessageRequest) *tg.Message {
		t.Helper()
		out, err := callRPCAsErr(t, d, testSession(caller), req)
		if err != nil {
			t.Fatalf("editMessage: %v", err)
		}
		updates, ok := out.(*tg.Updates)
		if !ok {
			t.Fatalf("edit returned %T", out)
		}
		for _, u := range updates.Updates {
			if v, ok := u.(*tg.UpdateEditMessage); ok {
				if m, ok := v.Message.(*tg.Message); ok {
					return m
				}
			}
		}
		t.Fatalf("no updateEditMessage in %#v", updates.Updates)
		return nil
	}

	// Move Down + Shrink Photo.
	edited := edit(alice.ID, &tg.MessagesEditMessageRequest{
		Peer: inputPeerOf(bob), ID: msg.ID,
		Media: &tg.InputMediaWebPage{URL: rawURL, ForceSmallMedia: true},
	})
	if edited.InvertMedia {
		t.Fatal("Move Down must clear invert_media")
	}
	wp, ok = edited.Media.(*tg.MessageMediaWebPage)
	if !ok || !wp.ForceSmallMedia || wp.ForceLargeMedia {
		t.Fatalf("Shrink Photo media = %#v", edited.Media)
	}

	// Enlarge Photo + Move Up.
	edited = edit(alice.ID, &tg.MessagesEditMessageRequest{
		Peer: inputPeerOf(bob), ID: msg.ID, InvertMedia: true,
		Media: &tg.InputMediaWebPage{URL: rawURL, ForceLargeMedia: true},
	})
	if !edited.InvertMedia {
		t.Fatal("Move Up must set invert_media")
	}
	wp, ok = edited.Media.(*tg.MessageMediaWebPage)
	if !ok || !wp.ForceLargeMedia || wp.ForceSmallMedia {
		t.Fatalf("Enlarge Photo media = %#v", edited.Media)
	}

	// A plain text edit must not reset the presentation state.
	edited = edit(alice.ID, &tg.MessagesEditMessageRequest{
		Peer: inputPeerOf(bob), ID: msg.ID, Message: "看看 " + rawURL + " edited",
	})
	if !edited.InvertMedia {
		t.Fatal("plain text edit cleared invert_media")
	}
	wp, ok = edited.Media.(*tg.MessageMediaWebPage)
	if !ok || !wp.ForceLargeMedia || wp.ForceSmallMedia {
		t.Fatalf("plain text edit reset preview size: %#v", edited.Media)
	}

	// Recipient sees the same persisted presentation state in history.
	hist, err := callRPCAsErr(t, d, testSession(bob.ID), &tg.MessagesGetHistoryRequest{
		Peer: inputPeerOf(alice), Limit: 10,
	})
	if err != nil {
		t.Fatalf("getHistory: %v", err)
	}
	history := searchMessages(t, hist)
	if len(history) != 1 {
		t.Fatalf("history = %#v", hist)
	}
	received := history[0].(*tg.Message)
	if !received.InvertMedia {
		t.Fatal("recipient lost invert_media")
	}
	wp, ok = received.Media.(*tg.MessageMediaWebPage)
	if !ok || !wp.ForceLargeMedia || wp.ForceSmallMedia {
		t.Fatalf("recipient preview media = %#v", received.Media)
	}

	// Cross-user authorization: user B cannot change user A's presentation.
	if _, err := callRPCAsErr(t, d, testSession(bob.ID), &tg.MessagesEditMessageRequest{
		Peer: inputPeerOf(alice), ID: msg.ID,
		Media: &tg.InputMediaWebPage{URL: rawURL, ForceSmallMedia: true},
	}); err == nil {
		t.Fatal("non-author must not change presentation")
	} else {
		requireRPCError(t, err, "MESSAGE_AUTHOR_REQUIRED")
	}
}

func TestSendMediaWebPagePreviewPresentationAndEntities(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "SendMediaA")
	time.Sleep(time.Millisecond)
	bob := newTestUser(t, st, "SendMediaB")
	ctx := context.Background()

	rawURL := "https://web.dev/?hl=zh-cn"
	normalized, _ := normalizePreviewURL(rawURL)
	hash := previewDBHash(normalized)
	img := testPreviewJPEG(t, 8, 6)
	rec := database.WebPreview{
		URL: normalized, Title: "Web Dev", SiteName: "web.dev",
		DisplayURL: "web.dev", Type: "article", State: webPreviewStateDone,
		ContentHash: 888, Image: img, ImageWidth: 8, ImageHeight: 6,
		RefreshedAt: time.Now().Unix(), ExpiresAt: time.Now().Add(time.Hour).Unix(),
	}
	if err := st.PutWebPreview(ctx, hash, rec); err != nil {
		t.Fatalf("seed preview: %v", err)
	}
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM web_preview_cache WHERE url_hash=?`, hash)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=? OR to_id=?`, alice.ID, alice.ID)
	})

	send := func(randomID int64, invert, forceLarge, forceSmall bool) *tg.Message {
		t.Helper()
		req := &tg.MessagesSendMediaRequest{
			Peer: inputPeerOf(bob), RandomID: randomID, Message: rawURL,
			Media: &tg.InputMediaWebPage{URL: rawURL, ForceLargeMedia: forceLarge, ForceSmallMedia: forceSmall},
		}
		if invert {
			req.SetInvertMedia(true)
		}
		out, err := callRPCAsErr(t, d, testSession(alice.ID), req)
		if err != nil {
			t.Fatalf("sendMedia: %v", err)
		}
		msgs := updatesMessages(t, out)
		if len(msgs) != 1 {
			t.Fatalf("send echo = %#v", out)
		}
		return msgs[0]
	}

	msg := send(771001, true, true, false)
	if len(msg.Entities) != 1 {
		t.Fatalf("sent link must be a blue URL entity, got %#v", msg.Entities)
	}
	urlEntity, ok := msg.Entities[0].(*tg.MessageEntityURL)
	if !ok || urlEntity.Offset != 0 || urlEntity.Length != len(rawURL) {
		t.Fatalf("url entity = %#v", msg.Entities[0])
	}
	if !msg.InvertMedia {
		t.Fatal("client invert_media=true was not persisted")
	}
	wp, ok := msg.Media.(*tg.MessageMediaWebPage)
	if !ok || !wp.ForceLargeMedia || wp.ForceSmallMedia {
		t.Fatalf("Enlarge Photo media = %#v", msg.Media)
	}
	page, _ := wp.Webpage.(*tg.WebPage)
	if page == nil || !page.HasLargeMedia || page.Photo == nil {
		t.Fatalf("Enlarge Photo page = %#v", wp.Webpage)
	}

	small := send(771002, false, false, true)
	if small.InvertMedia || len(small.Entities) != 1 {
		t.Fatalf("shrink send = %#v", small)
	}
	wp, ok = small.Media.(*tg.MessageMediaWebPage)
	if !ok || !wp.ForceSmallMedia || wp.ForceLargeMedia {
		t.Fatalf("Shrink Photo media = %#v", small.Media)
	}

	// Recipient history must carry the same entities and presentation flags.
	hist, err := callRPCAsErr(t, d, testSession(bob.ID), &tg.MessagesGetHistoryRequest{
		Peer: inputPeerOf(alice), Limit: 10,
	})
	if err != nil {
		t.Fatalf("getHistory: %v", err)
	}
	history := searchMessages(t, hist)
	if len(history) != 2 {
		t.Fatalf("history = %#v", hist)
	}
	received := history[0].(*tg.Message)
	if received.InvertMedia || len(received.Entities) != 1 {
		t.Fatalf("recipient message = %#v", received)
	}
	wp, ok = received.Media.(*tg.MessageMediaWebPage)
	if !ok || !wp.ForceSmallMedia || wp.ForceLargeMedia {
		t.Fatalf("recipient media = %#v", received.Media)
	}
}

func TestWebPageEditFlagsOnPendingPlaceholder(t *testing.T) {
	req := &tg.MessagesEditMessageRequest{
		Media: &tg.InputMediaWebPage{ForceSmallMedia: true},
	}
	flags := webPageEditFlags(req, false)
	if flags.Clear&database.MediaFlagInvert == 0 || flags.Set&database.MediaFlagInvert != 0 ||
		flags.Clear&(database.MediaFlagForceLarge|database.MediaFlagForceSmall) != (database.MediaFlagForceLarge|database.MediaFlagForceSmall) ||
		flags.Set != database.MediaFlagForceSmall {
		t.Fatalf("shrink flags = %+v", flags)
	}
	media := pendingWebPreview("https://example.com").(*tg.MessageMediaWebPage)
	applyWebPagePresentation(media, flags.Set)
	if !media.ForceSmallMedia || media.ForceLargeMedia {
		t.Fatalf("pending presentation = %#v", media)
	}
}
