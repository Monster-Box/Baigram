package rpc

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

type basicGroupFixture struct {
	st      *database.Store
	d       *Dispatcher
	alice   *database.User
	bob     *database.User
	carol   *database.User
	chatID  int64
	groupID int64
}

func newBasicGroupFixture(t *testing.T) *basicGroupFixture {
	t.Helper()
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "GMA")
	bob := newTestUser(t, st, "GMB")
	carol := newTestUser(t, st, "GMC")
	created := replyRPC(t, d, testSession(alice.ID), &tg.MessagesCreateChatRequest{
		Title: "group ops", Users: []tg.InputUserClass{&tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash}},
	})
	updates := created.(*tg.MessagesInvitedUsers).Updates.(*tg.Updates)
	var chatID int64
	for _, c := range updates.Chats {
		if c, ok := c.(*tg.Chat); ok {
			chatID = c.ID
			break
		}
	}
	if chatID == 0 {
		t.Fatal("createChat returned no chat")
	}
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM message_pins WHERE peer_id=?`, -chatID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM basic_group_invites WHERE chat_id=?`, -chatID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM basic_group_photo_previews WHERE chat_id=?`, -chatID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM basic_group_read_events WHERE group_id=?`, -chatID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM basic_group_members WHERE chat_id=?`, -chatID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE to_id=?`, -chatID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM basic_groups WHERE id=?`, -chatID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM documents WHERE owner_id IN (?,?,?)`, alice.ID, bob.ID, carol.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id IN (?,?,?)`, alice.ID, bob.ID, carol.ID)
	})
	return &basicGroupFixture{st: st, d: d, alice: alice, bob: bob, carol: carol, chatID: chatID, groupID: -chatID}
}

func (f *basicGroupFixture) peer() *tg.InputPeerChat {
	return &tg.InputPeerChat{ChatID: f.chatID}
}

func (f *basicGroupFixture) sendText(t *testing.T, from *database.User, text string) *tg.Message {
	t.Helper()
	out, err := replyRPCErr(t, f.d, testSession(from.ID), &tg.MessagesSendMessageRequest{
		Peer: f.peer(), Message: text, RandomID: nextReplyRandom(),
	})
	if err != nil {
		t.Fatalf("sendMessage: %v", err)
	}
	msgs := updatesMessages(t, out)
	if len(msgs) != 1 {
		t.Fatalf("sendMessage returned %d messages", len(msgs))
	}
	return msgs[0]
}

func (f *basicGroupFixture) uploadedDoc(t *testing.T, from *database.User, name string) *tg.InputMediaUploadedDocument {
	t.Helper()
	ms, err := f.d.mediaStore()
	if err != nil {
		t.Fatalf("media store: %v", err)
	}
	fileID := time.Now().UnixNano() & 0x3fffffffffffffff
	parts := seedUploadParts(t, ms, from.ID, fileID, []byte("group-file-"+name), 1<<20)
	return &tg.InputMediaUploadedDocument{
		File:     &tg.InputFile{ID: fileID, Parts: parts},
		MimeType: "application/octet-stream",
		Attributes: []tg.DocumentAttributeClass{
			&tg.DocumentAttributeFilename{FileName: name},
		},
	}
}

func hasChat(out layerx.Out, chatID int64) bool {
	var chats []tg.ChatClass
	switch v := out.(type) {
	case *tg.Updates:
		chats = v.Chats
	case *tg.MessagesMessages:
		chats = v.Chats
	case *tg.MessagesMessagesSlice:
		chats = v.Chats
	default:
		return false
	}
	for _, c := range chats {
		if c, ok := c.(*tg.Chat); ok && c.ID == chatID {
			return true
		}
	}
	return false
}

func TestBasicGroupSendFileAndAlbum(t *testing.T) {
	f := newBasicGroupFixture(t)

	out, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSendMediaRequest{
		Peer: f.peer(), Media: f.uploadedDoc(t, f.alice, "a.bin"), Message: "attached file",
		RandomID: nextReplyRandom(),
	})
	if err != nil {
		t.Fatalf("sendMedia document: %v", err)
	}
	msgs := updatesMessages(t, out)
	if len(msgs) != 1 {
		t.Fatalf("sendMedia returned %d messages", len(msgs))
	}
	if !hasChat(out, f.chatID) {
		t.Fatal("sendMedia response missing group chat")
	}
	if _, ok := msgs[0].Media.(*tg.MessageMediaDocument); !ok {
		t.Fatalf("sendMedia media = %T, want document", msgs[0].Media)
	}
	var toID int64
	var mediaKind string
	if err := f.st.DB.QueryRow(`SELECT to_id,media_kind FROM messages WHERE id=?`, msgs[0].ID).Scan(&toID, &mediaKind); err != nil {
		t.Fatalf("read stored message: %v", err)
	}
	if toID != f.groupID || mediaKind != "document" {
		t.Fatalf("stored message to_id=%d media_kind=%q", toID, mediaKind)
	}
	if !f.bobCanSee(t, msgs[0].ID) {
		t.Fatal("group member cannot see sent document")
	}

	albumItems := []tg.InputSingleMedia{
		{RandomID: nextReplyRandom(), Media: f.uploadedDoc(t, f.bob, "p1.bin"), Message: "1"},
		{RandomID: nextReplyRandom(), Media: f.uploadedDoc(t, f.bob, "p2.bin"), Message: "2"},
	}
	albumOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesSendMultiMediaRequest{
		Peer: f.peer(), MultiMedia: albumItems,
	})
	if err != nil {
		t.Fatalf("sendMultiMedia: %v", err)
	}
	albumMsgs := updatesMessages(t, albumOut)
	if len(albumMsgs) != 2 || albumMsgs[0].GroupedID == 0 || albumMsgs[0].GroupedID != albumMsgs[1].GroupedID {
		t.Fatalf("album messages = %+v", albumMsgs)
	}

	_, err = replyRPCErr(t, f.d, testSession(f.carol.ID), &tg.MessagesSendMediaRequest{
		Peer: f.peer(), Media: f.uploadedDoc(t, f.carol, "x.bin"), RandomID: nextReplyRandom(),
	})
	requireRPCError(t, err, "CHAT_ID_INVALID")

	if err := f.st.SetBasicGroupDefaultBannedRights(context.Background(), f.alice.ID, f.groupID, database.BasicGroupBanSendMedia, 0); err != nil {
		t.Fatalf("ban send media: %v", err)
	}
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesSendMediaRequest{
		Peer: f.peer(), Media: f.uploadedDoc(t, f.bob, "blocked.bin"), RandomID: nextReplyRandom(),
	})
	requireRPCError(t, err, "CHAT_WRITE_FORBIDDEN")
}

func (f *basicGroupFixture) bobCanSee(t *testing.T, msgID int) bool {
	t.Helper()
	out, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetMessagesRequest{
		ID: []tg.InputMessageClass{&tg.InputMessageID{ID: msgID}},
	})
	if err != nil {
		t.Fatalf("getMessages: %v", err)
	}
	msgs := out.(*tg.MessagesMessages).Messages
	return len(msgs) == 1 && !strings.Contains(msgs[0].TypeName(), "Empty") && hasChat(out, f.chatID)
}

func TestBasicGroupEditMessage(t *testing.T) {
	f := newBasicGroupFixture(t)
	msg := f.sendText(t, f.bob, "before")

	out, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesEditMessageRequest{
		Peer: f.peer(), ID: msg.ID, Message: "after",
	})
	if err != nil {
		t.Fatalf("editMessage: %v", err)
	}
	edited := make([]*tg.Message, 0)
	for _, u := range out.(*tg.Updates).Updates {
		if e, ok := u.(*tg.UpdateEditMessage); ok {
			if m, ok := e.Message.(*tg.Message); ok {
				edited = append(edited, m)
			}
		}
	}
	if len(edited) != 1 || edited[0].Message != "after" || edited[0].EditDate == 0 {
		t.Fatalf("editMessage updates = %+v", edited)
	}

	_, err = replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesEditMessageRequest{
		Peer: f.peer(), ID: msg.ID, Message: "hijack",
	})
	requireRPCError(t, err, "MESSAGE_AUTHOR_REQUIRED")

	_, err = replyRPCErr(t, f.d, testSession(f.carol.ID), &tg.MessagesEditMessageRequest{
		Peer: f.peer(), ID: msg.ID, Message: "intruder",
	})
	requireRPCError(t, err, "CHAT_ID_INVALID")

	diffOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.UpdatesGetDifferenceRequest{Pts: 0})
	if err != nil {
		t.Fatalf("getDifference: %v", err)
	}
	foundEdit := false
	for _, u := range diffOut.(*tg.UpdatesDifference).OtherUpdates {
		if e, ok := u.(*tg.UpdateEditMessage); ok {
			if m, ok := e.Message.(*tg.Message); ok && m.ID == msg.ID && m.Message == "after" {
				foundEdit = true
			}
		}
	}
	if !foundEdit {
		t.Fatal("getDifference missing UpdateEditMessage")
	}
}

func TestBasicGroupPinAndSearch(t *testing.T) {
	f := newBasicGroupFixture(t)
	msg := f.sendText(t, f.bob, "pin me")

	// Regular members can pin unless restricted by default banned rights.
	if err := f.st.SetBasicGroupDefaultBannedRights(context.Background(), f.alice.ID, f.groupID, database.BasicGroupBanPinMessages, 0); err != nil {
		t.Fatalf("ban pin: %v", err)
	}
	_, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesUpdatePinnedMessageRequest{
		Peer: f.peer(), ID: msg.ID,
	})
	requireRPCError(t, err, "CHAT_ADMIN_REQUIRED")
	if err := f.st.SetBasicGroupDefaultBannedRights(context.Background(), f.alice.ID, f.groupID, 0, 0); err != nil {
		t.Fatalf("unban pin: %v", err)
	}

	upd, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesUpdatePinnedMessageRequest{
		Peer: f.peer(), ID: msg.ID,
	})
	if err != nil {
		t.Fatalf("pinMessage: %v", err)
	}
	foundPin := false
	for _, u := range upd.(*tg.Updates).Updates {
		if p, ok := u.(*tg.UpdatePinnedMessages); ok {
			foundPin = true
			if peer, ok := p.Peer.(*tg.PeerChat); !ok || peer.ChatID != f.chatID || !p.GetPinned() {
				t.Fatalf("unexpected pin update: %+v", p)
			}
		}
	}
	if !foundPin {
		t.Fatal("pin response missing UpdatePinnedMessages")
	}

	searchOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesSearchRequest{
		Peer: f.peer(), Filter: &tg.InputMessagesFilterPinned{},
	})
	if err != nil {
		t.Fatalf("search pinned: %v", err)
	}
	if msgs := updatesOrMessages(t, searchOut); len(msgs) != 1 || msgs[0].ID != msg.ID {
		t.Fatalf("pinned search = %+v", msgs)
	}

	_, err = replyRPCErr(t, f.d, testSession(f.carol.ID), &tg.MessagesSearchRequest{
		Peer: f.peer(), Filter: &tg.InputMessagesFilterEmpty{}, Q: "pin",
	})
	requireRPCError(t, err, "CHAT_ID_INVALID")

	textOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesSearchRequest{
		Peer: f.peer(), Filter: &tg.InputMessagesFilterEmpty{}, Q: "pin",
	})
	if err != nil {
		t.Fatalf("search text: %v", err)
	}
	if msgs := updatesOrMessages(t, textOut); len(msgs) != 1 {
		t.Fatalf("text search returned %d messages", len(msgs))
	}

	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesUnpinAllMessagesRequest{Peer: f.peer()}); err != nil {
		t.Fatalf("unpinAllMessages: %v", err)
	}
	afterOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesSearchRequest{
		Peer: f.peer(), Filter: &tg.InputMessagesFilterPinned{},
	})
	if err != nil {
		t.Fatalf("search pinned after unpin: %v", err)
	}
	if msgs := updatesOrMessages(t, afterOut); len(msgs) != 0 {
		t.Fatalf("pinned search after unpin = %+v", msgs)
	}
}

func updatesOrMessages(t *testing.T, out layerx.Out) []*tg.Message {
	t.Helper()
	switch v := out.(type) {
	case *tg.MessagesMessages:
		msgs := make([]*tg.Message, 0, len(v.Messages))
		for _, m := range v.Messages {
			if msg, ok := m.(*tg.Message); ok {
				msgs = append(msgs, msg)
			}
		}
		return msgs
	case *tg.MessagesMessagesSlice:
		msgs := make([]*tg.Message, 0, len(v.Messages))
		for _, m := range v.Messages {
			if msg, ok := m.(*tg.Message); ok {
				msgs = append(msgs, msg)
			}
		}
		return msgs
	default:
		t.Fatalf("unexpected search result %T", out)
		return nil
	}
}

func TestBasicGroupReadHistoryAndTyping(t *testing.T) {
	f := newBasicGroupFixture(t)
	msg := f.sendText(t, f.bob, "please read")

	out, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesReadHistoryRequest{
		Peer: f.peer(), MaxID: msg.ID,
	})
	if err != nil {
		t.Fatalf("readHistory: %v", err)
	}
	if affected, ok := out.(*tg.MessagesAffectedMessages); !ok || affected.Pts <= 0 {
		t.Fatalf("readHistory = %+v", out)
	}
	inbox, _, err := f.st.ReadState(context.Background(), f.alice.ID, f.groupID)
	if err != nil {
		t.Fatalf("ReadState: %v", err)
	}
	if inbox < int64(msg.ID) {
		t.Fatalf("read inbox = %d, want >= %d", inbox, msg.ID)
	}

	diffOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.UpdatesGetDifferenceRequest{Pts: 0})
	if err != nil {
		t.Fatalf("getDifference: %v", err)
	}
	foundOutbox := false
	for _, u := range diffOut.(*tg.UpdatesDifference).OtherUpdates {
		if o, ok := u.(*tg.UpdateReadHistoryOutbox); ok && o.MaxID == msg.ID {
			foundOutbox = true
			if p, ok := o.Peer.(*tg.PeerChat); !ok || p.ChatID != f.chatID {
				t.Fatalf("outbox peer = %+v", o.Peer)
			}
		}
	}
	if !foundOutbox {
		t.Fatal("getDifference missing UpdateReadHistoryOutbox")
	}
	_, groupOutbox, err := f.st.ReadState(context.Background(), f.bob.ID, f.groupID)
	if err != nil {
		t.Fatalf("ReadState group outbox: %v", err)
	}
	if groupOutbox != int64(msg.ID) {
		t.Fatalf("group outbox = %d, want %d", groupOutbox, msg.ID)
	}

	_, err = replyRPCErr(t, f.d, testSession(f.carol.ID), &tg.MessagesReadHistoryRequest{Peer: f.peer()})
	requireRPCError(t, err, "CHAT_ID_INVALID")

	typingOut, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSetTypingRequest{
		Peer: f.peer(), Action: &tg.SendMessageTypingAction{},
	})
	if err != nil {
		t.Fatalf("setTyping: %v", err)
	}
	if _, ok := typingOut.(*tg.BoolTrue); !ok {
		t.Fatalf("setTyping = %T", typingOut)
	}
}

func TestBasicGroupDeleteMessagesAuthorization(t *testing.T) {
	f := newBasicGroupFixture(t)
	bobMsg := f.sendText(t, f.bob, "bob message")
	aliceMsg := f.sendText(t, f.alice, "alice message")

	// Ordinary member can delete own message, but not another member's.
	_, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesDeleteMessagesRequest{
		ID: []int{int(aliceMsg.ID)}, Revoke: false,
	})
	if err != nil {
		t.Fatalf("delete other's message: %v", err)
	}
	if row := messageExists(t, f.st, aliceMsg.ID); !row {
		t.Fatal("ordinary member deleted another user's message")
	}

	out, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesDeleteMessagesRequest{
		ID: []int{int(bobMsg.ID)}, Revoke: false,
	})
	if err != nil {
		t.Fatalf("delete own group message: %v", err)
	}
	if affected := out.(*tg.MessagesAffectedMessages); affected.PtsCount < 1 {
		t.Fatalf("delete own group message affected = %+v", affected)
	}
	if messageExists(t, f.st, bobMsg.ID) {
		t.Fatal("own group message was not deleted")
	}

	// Owner can delete any member's message.
	out, err = replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesDeleteMessagesRequest{
		ID: []int{int(aliceMsg.ID)}, Revoke: false,
	})
	if err != nil {
		t.Fatalf("owner delete: %v", err)
	}
	if out.(*tg.MessagesAffectedMessages).PtsCount < 1 || messageExists(t, f.st, aliceMsg.ID) {
		t.Fatal("owner failed to delete group message")
	}

	diffOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.UpdatesGetDifferenceRequest{Pts: 0})
	if err != nil {
		t.Fatalf("getDifference: %v", err)
	}
	foundDelete := false
	for _, u := range diffOut.(*tg.UpdatesDifference).OtherUpdates {
		if d, ok := u.(*tg.UpdateDeleteMessages); ok && len(d.Messages) > 0 {
			foundDelete = true
		}
	}
	if !foundDelete {
		t.Fatal("getDifference missing UpdateDeleteMessages")
	}
}

func messageExists(t *testing.T, st *database.Store, id int) bool {
	t.Helper()
	var one int
	err := st.DB.QueryRow(`SELECT 1 FROM messages WHERE id=?`, id).Scan(&one)
	return err == nil
}
