package rpc

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

var replyTestRandom atomic.Int64

func replyRPC(t *testing.T, d *Dispatcher, sess *mtp.Session, req bin.Object) layerx.Out {
	t.Helper()
	out, err := replyRPCErr(t, d, sess, req)
	if err != nil {
		t.Fatalf("rpc: %v", err)
	}
	return out
}

func replyRPCErr(t *testing.T, d *Dispatcher, sess *mtp.Session, req bin.Object) (layerx.Out, error) {
	t.Helper()
	var b bin.Buffer
	if err := req.Encode(&b); err != nil {
		t.Fatalf("encode request: %v", err)
	}
	taken, err := d.table.TakeOpt(layerx.L232, &b, layerx.Opts{})
	if err != nil {
		t.Fatalf("take request: %v", err)
	}
	return d.table.Serve(withRPCSession(context.Background(), sess), taken)
}

func nextReplyRandom() int64 {
	return time.Now().UnixNano() + replyTestRandom.Add(1)
}

func newReplyDispatcher(t *testing.T, st *database.Store) *Dispatcher {
	t.Helper()
	d := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.SetStore(st)
	return d
}

func peerOf(u *database.User) *tg.InputPeerUser {
	return &tg.InputPeerUser{UserID: u.ID, AccessHash: u.AccessHash}
}

func sendText(t *testing.T, d *Dispatcher, from *database.User, peer *database.User, text string, reply tg.InputReplyToClass) *tg.Message {
	t.Helper()
	req := &tg.MessagesSendMessageRequest{
		Peer:     peerOf(peer),
		Message:  text,
		RandomID: nextReplyRandom(),
	}
	if reply != nil {
		req.SetReplyTo(reply)
	}
	return sentMessageFromUpdates(t, replyRPC(t, d, testSession(from.ID), req))
}

func sentMessageFromUpdates(t *testing.T, out layerx.Out) *tg.Message {
	t.Helper()
	updates, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("response is %T, want *tg.Updates", out)
	}
	for _, update := range updates.Updates {
		nm, ok := update.(*tg.UpdateNewMessage)
		if !ok {
			continue
		}
		if msg, ok := nm.Message.(*tg.Message); ok {
			return msg
		}
	}
	t.Fatalf("no UpdateNewMessage in %T", out)
	return nil
}

func historyMessage(t *testing.T, d *Dispatcher, viewer *database.User, peer *database.User, id int) *tg.Message {
	t.Helper()
	out := replyRPC(t, d, testSession(viewer.ID), &tg.MessagesGetHistoryRequest{
		Peer:  peerOf(peer),
		Limit: 100,
	})
	var messages []tg.MessageClass
	switch value := out.(type) {
	case *tg.MessagesMessages:
		messages = value.Messages
	case *tg.MessagesMessagesSlice:
		messages = value.Messages
	default:
		t.Fatalf("getHistory returned %T", out)
	}
	for _, class := range messages {
		msg, ok := class.(*tg.Message)
		if ok && msg.ID == id {
			return msg
		}
	}
	t.Fatalf("message %d missing from history", id)
	return nil
}

func replyHeader(t *testing.T, msg *tg.Message) *tg.MessageReplyHeader {
	t.Helper()
	header, ok := msg.ReplyTo.(*tg.MessageReplyHeader)
	if !ok {
		t.Fatalf("reply header is %T, want *tg.MessageReplyHeader", msg.ReplyTo)
	}
	return header
}

func TestReplyQuoteSameDialog(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	source, err := st.SendMessage(ctx, alice.ID, bob.ID, "hello world", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("send source: %v", err)
	}

	reply := &tg.InputReplyToMessage{ReplyToMsgID: int(source.ID)}
	reply.SetQuoteText("world")
	reply.SetQuoteOffset(6)
	sent := sendText(t, d, alice, bob, "quoted", reply)

	header := replyHeader(t, sent)
	if header.ReplyToMsgID != int(source.ID) {
		t.Fatalf("reply_to_msg_id=%d, want %d", header.ReplyToMsgID, source.ID)
	}
	if !header.Quote || header.QuoteText != "world" || header.QuoteOffset != 6 {
		t.Fatalf("quote=%v text=%q offset=%d", header.Quote, header.QuoteText, header.QuoteOffset)
	}

	fromBob := replyHeader(t, historyMessage(t, d, bob, alice, sent.ID))
	if fromBob.ReplyToMsgID != int(source.ID) || fromBob.QuoteText != "world" {
		t.Fatalf("bob header = %+v", fromBob)
	}

	stored, err := st.GetMessageInConv(ctx, alice.ID, bob.ID, int64(sent.ID))
	if err != nil {
		t.Fatalf("load stored: %v", err)
	}
	if stored.Reply.MsgID != source.ID || stored.Reply.QuoteText != "world" || stored.Reply.QuoteOffset != 6 {
		t.Fatalf("stored reply = %+v", stored.Reply)
	}
}

func TestReplyQuoteValidation(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")
	source, err := st.SendMessage(ctx, carol.ID, alice.ID, "hello world", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("send source: %v", err)
	}

	cases := []struct {
		name string
		text string
		off  int
		ents []tg.MessageEntityClass
	}{
		{"mismatch", "nope", 0, nil},
		{"offset out of bounds", "world", 1000, nil},
		{"negative offset", "world", -1, nil},
		{"entities without quote", "", 0, []tg.MessageEntityClass{&tg.MessageEntityBold{Offset: 0, Length: 1}}},
	}
	for _, tc := range cases {
		reply := &tg.InputReplyToMessage{ReplyToMsgID: int(source.ID), ReplyToPeerID: peerOf(carol)}
		if tc.text != "" {
			reply.SetQuoteText(tc.text)
			reply.SetQuoteOffset(tc.off)
		}
		if len(tc.ents) > 0 {
			reply.SetQuoteEntities(tc.ents)
		}
		_, err := replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
			Peer: peerOf(bob), Message: "x", RandomID: nextReplyRandom(), ReplyTo: reply,
		})
		requireRPCError(t, err, "QUOTE_TEXT_INVALID")
	}

	badEntity := &tg.InputReplyToMessage{ReplyToMsgID: int(source.ID), ReplyToPeerID: peerOf(carol)}
	badEntity.SetQuoteText("world")
	badEntity.SetQuoteOffset(6)
	badEntity.SetQuoteEntities([]tg.MessageEntityClass{&tg.MessageEntityBold{Offset: 0, Length: 99}})
	_, err = replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: peerOf(bob), Message: "x", RandomID: nextReplyRandom(), ReplyTo: badEntity,
	})
	requireRPCError(t, err, "QUOTE_TEXT_INVALID")

	tooLong := &tg.InputReplyToMessage{ReplyToMsgID: int(source.ID), ReplyToPeerID: peerOf(carol)}
	tooLong.SetQuoteText(string(make([]byte, maxQuoteBytes+1)))
	_, err = replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: peerOf(bob), Message: "x", RandomID: nextReplyRandom(), ReplyTo: tooLong,
	})
	requireRPCError(t, err, "QUOTE_TEXT_INVALID")

	// Same-dialog quotes are not matched against the source text: the source may
	// have been edited after the client rendered the quote.
	localSource, err := st.SendMessage(ctx, alice.ID, bob.ID, "hello world", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("send local source: %v", err)
	}
	local := &tg.InputReplyToMessage{ReplyToMsgID: int(localSource.ID)}
	local.SetQuoteText("stale quote")
	local.SetQuoteOffset(6)
	if sent := sendText(t, d, alice, bob, "local", local); replyHeader(t, sent).QuoteText != "stale quote" {
		t.Fatal("same-dialog quote not preserved")
	}
}

func TestReplyCrossDialogSnapshot(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")
	source, err := st.SendMessage(ctx, carol.ID, alice.ID, "secret source", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("send source: %v", err)
	}

	reply := &tg.InputReplyToMessage{ReplyToMsgID: int(source.ID), ReplyToPeerID: peerOf(carol)}
	sent := sendText(t, d, alice, bob, "answer", reply)

	header := replyHeader(t, sent)
	if header.ReplyToMsgID != int(source.ID) {
		t.Fatalf("sender reply_to_msg_id=%d, want %d", header.ReplyToMsgID, source.ID)
	}
	if peer, ok := header.GetReplyToPeerID(); !ok {
		t.Fatal("sender header missing reply_to_peer_id")
	} else if p, ok := peer.(*tg.PeerUser); !ok || p.UserID != carol.ID {
		t.Fatalf("sender reply_to_peer_id=%+v", peer)
	}
	if header.ReplyFrom.FromID == nil || header.ReplyFrom.FromID.(*tg.PeerUser).UserID != carol.ID {
		t.Fatalf("sender reply_from=%+v", header.ReplyFrom)
	}
	if header.QuoteText != "secret source" {
		t.Fatalf("sender quote text=%q", header.QuoteText)
	}

	fromBob := historyMessage(t, d, bob, alice, sent.ID)
	bobHeader := replyHeader(t, fromBob)
	if bobHeader.ReplyToMsgID != 0 {
		t.Fatalf("recipient leaked reply_to_msg_id=%d", bobHeader.ReplyToMsgID)
	}
	if peer, ok := bobHeader.GetReplyToPeerID(); !ok {
		t.Fatal("recipient header missing reply_to_peer_id")
	} else if p, ok := peer.(*tg.PeerUser); !ok || p.UserID != carol.ID {
		t.Fatalf("recipient reply_to_peer_id=%+v", peer)
	}
	if bobHeader.QuoteText != "secret source" {
		t.Fatalf("recipient quote text=%q", bobHeader.QuoteText)
	}

	out := replyRPC(t, d, testSession(bob.ID), &tg.MessagesGetHistoryRequest{Peer: peerOf(alice), Limit: 100})
	slice, ok := out.(*tg.MessagesMessagesSlice)
	if !ok {
		t.Fatalf("getHistory returned %T", out)
	}
	foundCarol := false
	for _, user := range slice.Users {
		if u, ok := user.(*tg.User); ok && u.ID == carol.ID {
			foundCarol = true
		}
	}
	if !foundCarol {
		t.Fatal("reply peer user missing from recipient users vector")
	}
}

func TestReplyCrossDialogAuthorization(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")
	dave := newTestUser(t, st, "D")

	foreign, err := st.SendMessage(ctx, carol.ID, dave.ID, "not alice's", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("send foreign: %v", err)
	}
	_, err = replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: peerOf(bob), Message: "leak", RandomID: nextReplyRandom(),
		ReplyTo: &tg.InputReplyToMessage{ReplyToMsgID: int(foreign.ID), ReplyToPeerID: peerOf(dave)},
	})
	requireRPCError(t, err, "REPLY_MESSAGE_ID_INVALID")

	aliceBob, err := st.SendMessage(ctx, alice.ID, bob.ID, "private", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("send alice-bob: %v", err)
	}
	_, err = replyRPCErr(t, d, testSession(carol.ID), &tg.MessagesSendMessageRequest{
		Peer: peerOf(dave), Message: "snoop", RandomID: nextReplyRandom(),
		ReplyTo: &tg.InputReplyToMessage{ReplyToMsgID: int(aliceBob.ID), ReplyToPeerID: peerOf(bob)},
	})
	requireRPCError(t, err, "REPLY_MESSAGE_ID_INVALID")

	_, err = replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: peerOf(bob), Message: "bad hash", RandomID: nextReplyRandom(),
		ReplyTo: &tg.InputReplyToMessage{ReplyToMsgID: int(foreign.ID), ReplyToPeerID: &tg.InputPeerUser{UserID: dave.ID, AccessHash: dave.AccessHash + 1}},
	})
	requireRPCError(t, err, "REPLY_MESSAGE_ID_INVALID")
}

func TestReplyCrossDialogNoForwards(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")

	protected, _, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: carol.ID, ToID: alice.ID, Text: "protected", Date: int(time.Now().Unix()),
		MediaFlags: database.MediaFlagNoForwards,
	})
	if err != nil {
		t.Fatalf("send protected: %v", err)
	}
	_, err = replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: peerOf(bob), Message: "copy", RandomID: nextReplyRandom(),
		ReplyTo: &tg.InputReplyToMessage{ReplyToMsgID: int(protected.ID), ReplyToPeerID: peerOf(carol)},
	})
	requireRPCError(t, err, "CHAT_FORWARDS_RESTRICTED")

	sent := sendText(t, d, alice, carol, "local reply", &tg.InputReplyToMessage{ReplyToMsgID: int(protected.ID)})
	if header := replyHeader(t, sent); header.ReplyToMsgID != int(protected.ID) {
		t.Fatalf("same-dialog reply to protected message failed: %+v", header)
	}
}

func TestReplyStory(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")

	sent := sendText(t, d, alice, bob, "story comment", &tg.InputReplyToStory{Peer: peerOf(bob), StoryID: 7})
	header, ok := sent.ReplyTo.(*tg.MessageReplyStoryHeader)
	if !ok {
		t.Fatalf("reply header is %T, want *tg.MessageReplyStoryHeader", sent.ReplyTo)
	}
	if p, ok := header.Peer.(*tg.PeerUser); !ok || p.UserID != bob.ID || header.StoryID != 7 {
		t.Fatalf("story header = %+v", header)
	}

	for _, story := range []*tg.InputReplyToStory{
		{Peer: peerOf(carol), StoryID: 7},
		{Peer: peerOf(bob), StoryID: 0},
		{Peer: peerOf(bob), StoryID: maxStoryID + 1},
	} {
		_, err := replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
			Peer: peerOf(bob), Message: "x", RandomID: nextReplyRandom(), ReplyTo: story,
		})
		requireRPCError(t, err, "STORY_ID_INVALID")
	}
}

func TestReplySnapshotImmutable(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")
	source, err := st.SendMessage(ctx, carol.ID, alice.ID, "original", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("send source: %v", err)
	}
	sent := sendText(t, d, alice, bob, "answer", &tg.InputReplyToMessage{ReplyToMsgID: int(source.ID), ReplyToPeerID: peerOf(carol)})

	if _, _, _, err := st.EditMessage(ctx, source.ID, carol.ID, "edited", true, nil, int(time.Now().Unix()), database.MessageEditFlags{}); err != nil {
		t.Fatalf("edit source: %v", err)
	}
	header := replyHeader(t, historyMessage(t, d, bob, alice, sent.ID))
	if header.QuoteText != "original" {
		t.Fatalf("snapshot changed after edit: %q", header.QuoteText)
	}
}

func TestReplyScheduledRoundTrip(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	source, err := st.SendMessage(ctx, alice.ID, bob.ID, "schedule source", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("send source: %v", err)
	}
	reply := &tg.InputReplyToMessage{ReplyToMsgID: int(source.ID)}
	reply.SetQuoteText("schedule")
	reply.SetQuoteOffset(0)
	req := &tg.MessagesSendMessageRequest{
		Peer: peerOf(bob), Message: "later", RandomID: nextReplyRandom(),
		ScheduleDate: int(time.Now().Unix()) + 3600, ReplyTo: reply,
	}
	out := replyRPC(t, d, testSession(alice.ID), req)
	updates, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("schedule returned %T", out)
	}
	var scheduled *tg.Message
	for _, update := range updates.Updates {
		if nm, ok := update.(*tg.UpdateNewScheduledMessage); ok {
			if msg, ok := nm.Message.(*tg.Message); ok {
				scheduled = msg
			}
		}
	}
	if scheduled == nil {
		t.Fatalf("no scheduled message in %T", out)
	}
	header := replyHeader(t, scheduled)
	if header.ReplyToMsgID != int(source.ID) || header.QuoteText != "schedule" {
		t.Fatalf("scheduled header = %+v", header)
	}

	out = replyRPC(t, d, testSession(alice.ID), &tg.MessagesSendScheduledMessagesRequest{
		Peer: peerOf(bob), ID: []int{scheduled.ID},
	})
	updates, ok = out.(*tg.Updates)
	if !ok {
		t.Fatalf("sendScheduled returned %T", out)
	}
	var delivered *tg.Message
	for _, update := range updates.Updates {
		if nm, ok := update.(*tg.UpdateNewMessage); ok {
			if msg, ok := nm.Message.(*tg.Message); ok {
				delivered = msg
			}
		}
	}
	if delivered == nil {
		t.Fatalf("scheduled message not delivered: %T", out)
	}
	deliveredHeader := replyHeader(t, delivered)
	if deliveredHeader.ReplyToMsgID != int(source.ID) || deliveredHeader.QuoteText != "schedule" {
		t.Fatalf("delivered header = %+v", deliveredHeader)
	}
}

func TestReplyConcurrentSends(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	source, err := st.SendMessage(ctx, alice.ID, bob.ID, "concurrent source", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("send source: %v", err)
	}

	const workers = 8
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, _, err := st.SendMessageEx(ctx, database.SendMessageRequest{
				FromID: alice.ID, ToID: bob.ID, Date: int(time.Now().Unix()),
				Text: fmt.Sprintf("concurrent %d", i), RandomID: nextReplyRandom(),
				Reply: database.ReplyInfo{MsgID: source.ID, QuoteText: "concurrent"},
			})
			errs <- err
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent send: %v", err)
		}
	}

	msgs, err := st.GetHistoryPage(ctx, bob.ID, alice.ID, 0, 0, 0, 100)
	if err != nil {
		t.Fatalf("history: %v", err)
	}
	if len(msgs) != workers+1 {
		t.Fatalf("history has %d messages, want %d", len(msgs), workers+1)
	}
	replies := 0
	for _, msg := range msgs {
		if msg.ID == source.ID {
			continue
		}
		if msg.Reply.MsgID != source.ID || msg.Reply.QuoteText != "concurrent" {
			t.Fatalf("message %d reply = %+v", msg.ID, msg.Reply)
		}
		replies++
	}
	if replies != workers {
		t.Fatalf("stored %d replies, want %d", replies, workers)
	}
}

func TestReplyExternalSelfChatSource(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	note, err := st.SendMessage(ctx, alice.ID, alice.ID, "self note", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("send self note: %v", err)
	}

	sent := sendText(t, d, alice, bob, "answer", &tg.InputReplyToMessage{
		ReplyToMsgID:  int(note.ID),
		ReplyToPeerID: &tg.InputPeerSelf{},
	})
	header := replyHeader(t, sent)
	if header.ReplyToMsgID != int(note.ID) {
		t.Fatalf("sender reply_to_msg_id=%d, want %d", header.ReplyToMsgID, note.ID)
	}
	if peer, ok := header.GetReplyToPeerID(); !ok {
		t.Fatal("sender missing reply_to_peer_id")
	} else if p, ok := peer.(*tg.PeerUser); !ok || p.UserID != alice.ID {
		t.Fatalf("sender reply_to_peer_id=%+v", peer)
	}

	bobHeader := replyHeader(t, historyMessage(t, d, bob, alice, sent.ID))
	if bobHeader.ReplyToMsgID != 0 {
		t.Fatalf("recipient leaked unreachable reply_to_msg_id=%d", bobHeader.ReplyToMsgID)
	}
	if _, ok := bobHeader.GetReplyToPeerID(); ok {
		t.Fatalf("recipient got redundant reply_to_peer_id: %+v", bobHeader)
	}
	if bobHeader.QuoteText != "self note" {
		t.Fatalf("recipient snapshot text=%q", bobHeader.QuoteText)
	}
}

func TestReplyExternalMediaAuthorization(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")
	dave := newTestUser(t, st, "D")

	docID := time.Now().UnixNano()
	if err := st.CreateDocument(ctx, &database.Document{
		ID: docID, OwnerID: carol.ID, AccessHash: 7, FileReference: []byte{1, 2, 3},
		Date: int(time.Now().Unix()), DCID: 2, MimeType: "image/jpeg", Size: 16,
	}); err != nil {
		t.Fatalf("create document: %v", err)
	}
	t.Cleanup(func() { _, _ = st.DB.ExecContext(context.Background(), `DELETE FROM documents WHERE id=?`, docID) })

	source, _, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: carol.ID, ToID: alice.ID, Date: int(time.Now().Unix()),
		MediaKind: database.MediaKindDocument, MediaID: docID,
	})
	if err != nil {
		t.Fatalf("send media source: %v", err)
	}
	sent := sendText(t, d, alice, bob, "look", &tg.InputReplyToMessage{
		ReplyToMsgID: int(source.ID), ReplyToPeerID: peerOf(carol),
	})

	stored, err := st.GetMessageInConv(ctx, alice.ID, bob.ID, int64(sent.ID))
	if err != nil {
		t.Fatalf("load reply: %v", err)
	}
	if stored.Reply.MediaKind != database.MediaKindDocument || stored.Reply.MediaID != docID {
		t.Fatalf("stored reply media = %q/%d", stored.Reply.MediaKind, stored.Reply.MediaID)
	}

	for _, uid := range []int64{alice.ID, bob.ID} {
		ok, err := st.MessageReferencesMedia(ctx, uid, database.MediaKindDocument, docID)
		if err != nil || !ok {
			t.Fatalf("participant %d cannot reference reply media: ok=%v err=%v", uid, ok, err)
		}
	}
	if ok, err := st.MessageReferencesMedia(ctx, dave.ID, database.MediaKindDocument, docID); err != nil || ok {
		t.Fatalf("outsider can reference reply media: ok=%v err=%v", ok, err)
	}
	if ok, err := st.MediaUsedInAnyMessage(ctx, database.MediaKindDocument, docID); err != nil || !ok {
		t.Fatalf("reply media not protected from orphan cleanup: ok=%v err=%v", ok, err)
	}

	header := replyHeader(t, historyMessage(t, d, bob, alice, sent.ID))
	if _, ok := header.GetReplyMedia(); !ok {
		t.Fatal("recipient header missing reply_media")
	}
}

func TestReplyScheduledEditKeepsUsers(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")
	source, err := st.SendMessage(ctx, carol.ID, alice.ID, "source", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("send source: %v", err)
	}
	scheduleDate := int(time.Now().Unix()) + 3600
	out := replyRPC(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: peerOf(bob), Message: "later", RandomID: nextReplyRandom(), ScheduleDate: scheduleDate,
		ReplyTo: &tg.InputReplyToMessage{ReplyToMsgID: int(source.ID), ReplyToPeerID: peerOf(carol)},
	})
	updates, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("schedule returned %T", out)
	}
	var scheduledID int
	for _, update := range updates.Updates {
		if nm, ok := update.(*tg.UpdateNewScheduledMessage); ok {
			if msg, ok := nm.Message.(*tg.Message); ok {
				scheduledID = msg.ID
			}
		}
	}
	if scheduledID == 0 {
		t.Fatalf("no scheduled message in %T", out)
	}

	edit := &tg.MessagesEditMessageRequest{Peer: peerOf(bob), ID: scheduledID}
	edit.SetMessage("edited")
	edit.SetScheduleDate(scheduleDate)
	edited := replyRPC(t, d, testSession(alice.ID), edit)
	editedUpdates, ok := edited.(*tg.Updates)
	if !ok {
		t.Fatalf("edit returned %T", edited)
	}
	foundCarol := false
	for _, user := range editedUpdates.Users {
		if u, ok := user.(*tg.User); ok && u.ID == carol.ID {
			foundCarol = true
		}
	}
	if !foundCarol {
		t.Fatal("scheduled edit users missing reply peer")
	}
}

func TestMediaReuseBlockedForNoForwardsSource(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")

	docID := time.Now().UnixNano()
	if err := st.CreateDocument(ctx, &database.Document{
		ID: docID, OwnerID: carol.ID, AccessHash: 7, FileReference: []byte{1, 2, 3},
		Date: int(time.Now().Unix()), DCID: 2, MimeType: "image/jpeg", Size: 16,
	}); err != nil {
		t.Fatalf("create document: %v", err)
	}
	t.Cleanup(func() { _, _ = st.DB.ExecContext(context.Background(), `DELETE FROM documents WHERE id=?`, docID) })

	if _, _, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: carol.ID, ToID: alice.ID, Date: int(time.Now().Unix()),
		MediaKind: database.MediaKindDocument, MediaID: docID, MediaFlags: database.MediaFlagNoForwards,
	}); err != nil {
		t.Fatalf("send protected media: %v", err)
	}
	if ok, err := st.MediaReusableByUser(ctx, alice.ID, database.MediaKindDocument, docID); err != nil || ok {
		t.Fatalf("protected media reusable by recipient: ok=%v err=%v", ok, err)
	}

	media := &tg.InputMediaDocument{ID: &tg.InputDocument{ID: docID, AccessHash: 7, FileReference: []byte{1, 2, 3}}}
	_, err := replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer: peerOf(bob), RandomID: nextReplyRandom(), Media: media,
	})
	requireRPCError(t, err, "MEDIA_INVALID")

	if _, err := replyRPCErr(t, d, testSession(carol.ID), &tg.MessagesSendMediaRequest{
		Peer: peerOf(bob), RandomID: nextReplyRandom(), Media: media,
	}); err != nil {
		t.Fatalf("owner cannot resend own media: %v", err)
	}
}

func TestReplyCrossDialogHonorsForwardsPrivacy(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")

	source, err := st.SendMessage(ctx, bob.ID, alice.ID, "private note", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("send source: %v", err)
	}
	if err := st.SetPrivacyRules(ctx, bob.ID, database.PrivacyKeyForwards, []database.PrivacyRule{
		{Kind: database.PrivacyDisallowAll},
	}); err != nil {
		t.Fatalf("set forwards privacy: %v", err)
	}

	_, err = replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: peerOf(carol), Message: "quote", RandomID: nextReplyRandom(),
		ReplyTo: &tg.InputReplyToMessage{ReplyToMsgID: int(source.ID), ReplyToPeerID: peerOf(bob)},
	})
	requireRPCError(t, err, "CHAT_FORWARDS_RESTRICTED")

	sent := sendText(t, d, alice, bob, "local", &tg.InputReplyToMessage{ReplyToMsgID: int(source.ID)})
	if header := replyHeader(t, sent); header.ReplyToMsgID != int(source.ID) {
		t.Fatalf("same-dialog reply blocked by privacy: %+v", header)
	}
}
