package rpc

import (
	"context"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func createGroupWithRPC(t *testing.T, f *basicGroupFixture, actor *database.User, title string, members ...*database.User) int64 {
	t.Helper()
	users := make([]tg.InputUserClass, 0, len(members))
	for _, m := range members {
		users = append(users, &tg.InputUser{UserID: m.ID, AccessHash: m.AccessHash})
	}
	out, err := replyRPCErr(t, f.d, testSession(actor.ID), &tg.MessagesCreateChatRequest{Title: title, Users: users})
	if err != nil {
		t.Fatalf("createChat %s: %v", title, err)
	}
	updates := out.(*tg.MessagesInvitedUsers).Updates.(*tg.Updates)
	var chatID int64
	for _, c := range updates.Chats {
		if chat, ok := c.(*tg.Chat); ok {
			chatID = chat.ID
			break
		}
	}
	if chatID == 0 {
		t.Fatalf("createChat %s returned no chat", title)
	}
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = f.st.DB.ExecContext(ctx, `DELETE FROM message_pins WHERE peer_id=?`, -chatID)
		_, _ = f.st.DB.ExecContext(ctx, `DELETE FROM basic_group_invites WHERE chat_id=?`, -chatID)
		_, _ = f.st.DB.ExecContext(ctx, `DELETE FROM basic_group_photo_previews WHERE chat_id=?`, -chatID)
		_, _ = f.st.DB.ExecContext(ctx, `DELETE FROM basic_group_members WHERE chat_id=?`, -chatID)
		_, _ = f.st.DB.ExecContext(ctx, `DELETE FROM messages WHERE to_id=?`, -chatID)
		_, _ = f.st.DB.ExecContext(ctx, `DELETE FROM basic_groups WHERE id=?`, -chatID)
		_, _ = f.st.DB.ExecContext(ctx, `DELETE FROM photos WHERE owner_id=?`, -chatID)
		_, _ = f.st.DB.ExecContext(ctx, `DELETE FROM user_state WHERE user_id=?`, -chatID)
		_, _ = f.st.DB.ExecContext(ctx, `DELETE FROM user_updates WHERE user_id=?`, -chatID)
	})
	return chatID
}

func TestBasicGroupDoesNotWriteGroupPeerPtsRows(t *testing.T) {
	f := newBasicGroupFixture(t)
	f.sendText(t, f.alice, "hello")
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesEditChatTitleRequest{
		ChatID: f.chatID, Title: "renamed",
	}); err != nil {
		t.Fatalf("editChatTitle: %v", err)
	}
	var state, updates int
	if err := f.st.DB.QueryRow(`SELECT COUNT(*) FROM user_state WHERE user_id=?`, f.groupID).Scan(&state); err != nil {
		t.Fatal(err)
	}
	if err := f.st.DB.QueryRow(`SELECT COUNT(*) FROM user_updates WHERE user_id=?`, f.groupID).Scan(&updates); err != nil {
		t.Fatal(err)
	}
	if state != 0 || updates != 0 {
		t.Fatalf("basic group peer got pts rows: user_state=%d user_updates=%d", state, updates)
	}
}

func TestBasicGroupDialogUnreadAndPagination(t *testing.T) {
	f := newBasicGroupFixture(t)
	groupMsg := f.sendText(t, f.alice, "group hello")

	dave := newTestUser(t, f.st, "GD1")
	eve := newTestUser(t, f.st, "GD2")
	for _, from := range []*database.User{dave, eve} {
		if _, err := replyRPCErr(t, f.d, testSession(from.ID), &tg.MessagesSendMessageRequest{
			Peer: peerOf(f.bob), Message: "private", RandomID: nextReplyRandom(),
		}); err != nil {
			t.Fatalf("send private: %v", err)
		}
	}

	page1, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetDialogsRequest{
		OffsetPeer: &tg.InputPeerEmpty{}, Limit: 2,
	})
	if err != nil {
		t.Fatalf("getDialogs page1: %v", err)
	}
	md1 := page1.(*tg.MessagesDialogs)
	if len(md1.Dialogs) != 2 {
		t.Fatalf("page1 dialogs = %d, want 2", len(md1.Dialogs))
	}
	cursor := 0
	for _, dc := range md1.Dialogs {
		dlg := dc.(*tg.Dialog)
		if _, isChat := dlg.Peer.(*tg.PeerChat); isChat {
			t.Fatal("group dialog should not fill the private-only first page")
		}
		if cursor == 0 || dlg.TopMessage < cursor {
			cursor = dlg.TopMessage
		}
	}

	page2, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetDialogsRequest{
		OffsetID: cursor, OffsetPeer: &tg.InputPeerEmpty{}, Limit: 10,
	})
	if err != nil {
		t.Fatalf("getDialogs page2: %v", err)
	}
	md2 := page2.(*tg.MessagesDialogs)
	var groupDlg *tg.Dialog
	for _, dc := range md2.Dialogs {
		dlg := dc.(*tg.Dialog)
		if pc, ok := dlg.Peer.(*tg.PeerChat); ok && pc.ChatID == f.chatID {
			groupDlg = dlg
		}
	}
	if groupDlg == nil {
		t.Fatalf("group dialog missing on second page: %+v", md2.Dialogs)
	}
	// Two unread messages: the group-creation service message and alice's text.
	if groupDlg.TopMessage != int(groupMsg.ID) || groupDlg.UnreadCount != 2 || groupDlg.ReadInboxMaxID != 0 {
		t.Fatalf("group dialog = %+v, want top=%d unread=2", groupDlg, groupMsg.ID)
	}

	peerOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetPeerDialogsRequest{
		Peers: []tg.InputDialogPeerClass{&tg.InputDialogPeer{Peer: f.peer()}},
	})
	if err != nil {
		t.Fatalf("getPeerDialogs: %v", err)
	}
	gd := peerOut.(*tg.MessagesPeerDialogs).Dialogs[0].(*tg.Dialog)
	if gd.UnreadCount != 2 || gd.ReadInboxMaxID != 0 {
		t.Fatalf("getPeerDialogs group = %+v, want unread=2", gd)
	}

	if _, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesReadHistoryRequest{
		Peer: f.peer(), MaxID: int(groupMsg.ID),
	}); err != nil {
		t.Fatalf("readHistory: %v", err)
	}
	peerOut, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetPeerDialogsRequest{
		Peers: []tg.InputDialogPeerClass{&tg.InputDialogPeer{Peer: f.peer()}},
	})
	if err != nil {
		t.Fatalf("getPeerDialogs after read: %v", err)
	}
	gd = peerOut.(*tg.MessagesPeerDialogs).Dialogs[0].(*tg.Dialog)
	if gd.UnreadCount != 0 || gd.ReadInboxMaxID != int(groupMsg.ID) {
		t.Fatalf("getPeerDialogs after read = %+v, want unread=0 read=%d", gd, groupMsg.ID)
	}
}

func TestBasicGroupPinnedFlagInHistory(t *testing.T) {
	f := newBasicGroupFixture(t)
	msg := f.sendText(t, f.bob, "pin me")
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesUpdatePinnedMessageRequest{
		Peer: f.peer(), ID: msg.ID,
	}); err != nil {
		t.Fatalf("pin: %v", err)
	}
	historyPinned := func() bool {
		out, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetHistoryRequest{Peer: f.peer(), Limit: 10})
		if err != nil {
			t.Fatalf("getHistory: %v", err)
		}
		for _, m := range updatesOrMessages(t, out) {
			if m.ID == msg.ID {
				return m.GetPinned()
			}
		}
		t.Fatalf("message %d missing from history", msg.ID)
		return false
	}
	if !historyPinned() {
		t.Fatal("pinned basic group message has Pinned=false in history")
	}
	// Pinning a message must not mark the dialog as pinned in the chat list.
	peerOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetPeerDialogsRequest{
		Peers: []tg.InputDialogPeerClass{&tg.InputDialogPeer{Peer: f.peer()}},
	})
	if err != nil {
		t.Fatalf("getPeerDialogs: %v", err)
	}
	if gd := peerOut.(*tg.MessagesPeerDialogs).Dialogs[0].(*tg.Dialog); gd.Pinned {
		t.Fatal("pinned message must not pin the group dialog")
	}
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesUpdatePinnedMessageRequest{
		Peer: f.peer(), ID: msg.ID, Unpin: true,
	}); err != nil {
		t.Fatalf("unpin: %v", err)
	}
	if historyPinned() {
		t.Fatal("unpinned basic group message still has Pinned=true in history")
	}
}

func TestBasicGroupUnpinPushesAllMembers(t *testing.T) {
	f := newBasicGroupFixture(t)
	msg := f.sendText(t, f.bob, "pin me")
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesUpdatePinnedMessageRequest{
		Peer: f.peer(), ID: msg.ID,
	}); err != nil {
		t.Fatalf("pin: %v", err)
	}
	ctx := context.Background()
	beforePts, _, _, err := f.st.GetUserState(ctx, f.bob.ID)
	if err != nil {
		t.Fatal(err)
	}

	var pushes []capturedPush
	f.d.SetPusher(func(userID int64, obj bin.Object) int {
		pushes = append(pushes, capturedPush{userID: userID, obj: obj})
		return 1
	})
	defer f.d.SetPusher(nil)

	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesUpdatePinnedMessageRequest{
		Peer: f.peer(), ID: msg.ID, Unpin: true,
	}); err != nil {
		t.Fatalf("unpin: %v", err)
	}
	found := false
	for _, p := range pushes {
		if p.userID != f.bob.ID {
			continue
		}
		upd, ok := p.obj.(*tg.Updates)
		if !ok {
			continue
		}
		for _, u := range upd.Updates {
			pin, ok := u.(*tg.UpdatePinnedMessages)
			if !ok {
				continue
			}
			if pc, ok := pin.Peer.(*tg.PeerChat); !ok || pc.ChatID != f.chatID {
				t.Fatalf("pin push peer = %#v", pin.Peer)
			}
			if pin.GetPinned() || len(pin.Messages) != 1 || pin.Messages[0] != msg.ID || pin.Pts <= beforePts || pin.PtsCount != 1 {
				t.Fatalf("unpin push = %+v, want unpinned msg %d pts>%d", pin, msg.ID, beforePts)
			}
			found = true
		}
	}
	if !found {
		t.Fatal("unpin did not push UpdatePinnedMessages to other members")
	}

	diffOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.UpdatesGetDifferenceRequest{Pts: beforePts})
	if err != nil {
		t.Fatalf("getDifference: %v", err)
	}
	diffFound := false
	for _, u := range diffOut.(*tg.UpdatesDifference).OtherUpdates {
		if pin, ok := u.(*tg.UpdatePinnedMessages); ok && !pin.GetPinned() && len(pin.Messages) == 1 && pin.Messages[0] == msg.ID {
			diffFound = true
		}
	}
	if !diffFound {
		t.Fatal("getDifference missing unpin UpdatePinnedMessages")
	}

	// Pin again, then unpinAll must reach other members as well.
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesUpdatePinnedMessageRequest{
		Peer: f.peer(), ID: msg.ID,
	}); err != nil {
		t.Fatalf("re-pin: %v", err)
	}
	pushes = nil
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesUnpinAllMessagesRequest{
		Peer: f.peer(),
	}); err != nil {
		t.Fatalf("unpinAll: %v", err)
	}
	allFound := false
	for _, p := range pushes {
		if p.userID != f.bob.ID {
			continue
		}
		upd, ok := p.obj.(*tg.Updates)
		if !ok {
			continue
		}
		for _, u := range upd.Updates {
			if pin, ok := u.(*tg.UpdatePinnedMessages); ok && !pin.GetPinned() && len(pin.Messages) == 0 {
				allFound = true
			}
		}
	}
	if !allFound {
		t.Fatal("unpinAll did not push UpdatePinnedMessages to other members")
	}
}

func TestBasicGroupDeleteIsolatesGroups(t *testing.T) {
	f := newBasicGroupFixture(t)
	otherChatID := createGroupWithRPC(t, f, f.alice, "second group", f.carol)
	otherPeer := &tg.InputPeerChat{ChatID: otherChatID}

	msg1 := f.sendText(t, f.alice, "group one")
	out, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSendMessageRequest{
		Peer: otherPeer, Message: "group two", RandomID: nextReplyRandom(),
	})
	if err != nil {
		t.Fatalf("send to second group: %v", err)
	}
	msg2 := updatesMessages(t, out)[0]

	var pushes []capturedPush
	f.d.SetPusher(func(userID int64, obj bin.Object) int {
		pushes = append(pushes, capturedPush{userID: userID, obj: obj})
		return 1
	})
	defer f.d.SetPusher(nil)

	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesDeleteMessagesRequest{
		ID: []int{int(msg1.ID), int(msg2.ID)},
	}); err != nil {
		t.Fatalf("deleteMessages: %v", err)
	}
	idsFor := func(uid int64) []int {
		var ids []int
		for _, p := range pushes {
			if p.userID != uid {
				continue
			}
			upd, ok := p.obj.(*tg.Updates)
			if !ok {
				continue
			}
			for _, u := range upd.Updates {
				if del, ok := u.(*tg.UpdateDeleteMessages); ok {
					ids = append(ids, del.Messages...)
					if del.PtsCount != len(del.Messages) {
						t.Fatalf("user %d PtsCount=%d messages=%v", uid, del.PtsCount, del.Messages)
					}
				}
			}
		}
		return ids
	}
	bobIDs := idsFor(f.bob.ID)
	if len(bobIDs) != 1 || bobIDs[0] != int(msg1.ID) {
		t.Fatalf("bob delete push = %v, want only group one message %d", bobIDs, msg1.ID)
	}
	carolIDs := idsFor(f.carol.ID)
	if len(carolIDs) != 1 || carolIDs[0] != int(msg2.ID) {
		t.Fatalf("carol delete push = %v, want only group two message %d", carolIDs, msg2.ID)
	}
}

func TestGroupAvatarUploadReuseAcrossGroups(t *testing.T) {
	f := newBasicGroupFixture(t)
	otherChatID := createGroupWithRPC(t, f, f.alice, "second group", f.carol)
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = f.st.DB.ExecContext(ctx, `DELETE FROM photos WHERE owner_id=?`, -otherChatID)
	})

	fileID := nextReplyRandom()
	raw := testPNG(t, 480, 320)
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.UploadSaveFilePartRequest{
		FileID: fileID, Bytes: raw,
	}); err != nil {
		t.Fatalf("saveFilePart: %v", err)
	}
	input := &tg.InputChatUploadedPhoto{File: &tg.InputFile{ID: fileID, Parts: 1, Name: "avatar.png"}}
	for _, chatID := range []int64{f.chatID, otherChatID} {
		if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesEditChatPhotoRequest{
			ChatID: chatID, Photo: input,
		}); err != nil {
			t.Fatalf("editChatPhoto chat %d: %v", chatID, err)
		}
	}
	first, err := f.st.GetBasicGroupViewer(ctx, f.alice.ID, f.groupID)
	if err != nil {
		t.Fatal(err)
	}
	second, err := f.st.GetBasicGroupViewer(ctx, f.alice.ID, -otherChatID)
	if err != nil {
		t.Fatal(err)
	}
	if first.PhotoID == 0 || second.PhotoID == 0 {
		t.Fatalf("photo ids = %d, %d; want both set", first.PhotoID, second.PhotoID)
	}
	if first.PhotoID == second.PhotoID {
		t.Fatal("groups must not share the same avatar photo row")
	}
}

func TestBasicGroupForwardRespectsSendPlainBan(t *testing.T) {
	f := newBasicGroupFixture(t)
	srcOut, err := replyRPCErr(t, f.d, testSession(f.carol.ID), &tg.MessagesSendMessageRequest{
		Peer: peerOf(f.bob), Message: "source", RandomID: nextReplyRandom(),
	})
	if err != nil {
		t.Fatalf("send source: %v", err)
	}
	src := updatesMessages(t, srcOut)[0]
	if err := f.st.SetBasicGroupDefaultBannedRights(context.Background(), f.alice.ID, f.groupID, database.BasicGroupBanSendPlain, 0); err != nil {
		t.Fatal(err)
	}
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(f.carol),
		ID:       []int{int(src.ID)},
		RandomID: []int64{nextReplyRandom()},
		ToPeer:   f.peer(),
	})
	requireRPCError(t, err, "CHAT_WRITE_FORBIDDEN")

	// Media forwards are gated by send_media instead.
	if err := f.st.SetBasicGroupDefaultBannedRights(context.Background(), f.alice.ID, f.groupID, database.BasicGroupBanSendMedia, 0); err != nil {
		t.Fatal(err)
	}
	fileID, parts := seedPhotoUpload(t, f.d, f.carol)
	mediaOut, err := replyRPCErr(t, f.d, testSession(f.carol.ID), &tg.MessagesSendMediaRequest{
		Peer:     peerOf(f.bob),
		Media:    &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: fileID, Parts: parts}},
		RandomID: nextReplyRandom(),
	})
	if err != nil {
		t.Fatalf("send media source: %v", err)
	}
	mediaSrc := updatesMessages(t, mediaOut)[0]
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(f.carol),
		ID:       []int{int(mediaSrc.ID)},
		RandomID: []int64{nextReplyRandom()},
		ToPeer:   f.peer(),
	})
	requireRPCError(t, err, "CHAT_WRITE_FORBIDDEN")
}

func TestBasicGroupUnpinAllRequiresViewRight(t *testing.T) {
	f := newBasicGroupFixture(t)
	msg := f.sendText(t, f.bob, "pin me")
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesUpdatePinnedMessageRequest{
		Peer: f.peer(), ID: msg.ID,
	}); err != nil {
		t.Fatalf("pin: %v", err)
	}
	if err := f.st.SetBasicGroupDefaultBannedRights(context.Background(), f.alice.ID, f.groupID, database.BasicGroupBanViewMessages, 0); err != nil {
		t.Fatal(err)
	}
	_, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesUnpinAllMessagesRequest{Peer: f.peer()})
	requireRPCError(t, err, "CHAT_RESTRICTED")
}

func TestDeleteGroupMessageAfterLeavingNotDeleted(t *testing.T) {
	f := newBasicGroupFixture(t)
	msg := f.sendText(t, f.bob, "bob old message")
	ctx := context.Background()
	if _, _, err := f.st.RemoveBasicGroupMember(ctx, f.bob.ID, f.groupID, f.bob.ID); err != nil {
		t.Fatalf("leave group: %v", err)
	}
	out, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesDeleteMessagesRequest{
		ID: []int{int(msg.ID)},
	})
	if err != nil {
		t.Fatalf("deleteMessages: %v", err)
	}
	if !messageExists(t, f.st, msg.ID) {
		t.Fatal("left member deleted a group message through the private delete path")
	}
	if affected := out.(*tg.MessagesAffectedMessages); affected.PtsCount != 0 {
		t.Fatalf("affected = %+v, want PtsCount 0", affected)
	}
	var n int
	if err := f.st.DB.QueryRow(`SELECT COUNT(*) FROM user_state WHERE user_id=?`, f.groupID).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatal("private delete path wrote pts rows for the group peer")
	}
}

func TestBasicGroupUnpinDifferenceHidesFromViewBannedMember(t *testing.T) {
	f := newBasicGroupFixture(t)
	msg := f.sendText(t, f.bob, "pin me")
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesUpdatePinnedMessageRequest{
		Peer: f.peer(), ID: msg.ID,
	}); err != nil {
		t.Fatalf("pin: %v", err)
	}
	ctx := context.Background()
	beforePts, _, _, err := f.st.GetUserState(ctx, f.bob.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.st.SetBasicGroupDefaultBannedRights(ctx, f.alice.ID, f.groupID, database.BasicGroupBanViewMessages, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesUpdatePinnedMessageRequest{
		Peer: f.peer(), ID: msg.ID, Unpin: true,
	}); err != nil {
		t.Fatalf("unpin: %v", err)
	}
	diffOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.UpdatesGetDifferenceRequest{Pts: beforePts})
	if err != nil {
		t.Fatalf("getDifference: %v", err)
	}
	diff, ok := diffOut.(*tg.UpdatesDifference)
	if !ok {
		t.Fatalf("getDifference = %T", diffOut)
	}
	for _, u := range diff.OtherUpdates {
		if _, ok := u.(*tg.UpdatePinnedMessages); ok {
			t.Fatalf("view-banned member received pin update: %+v", u)
		}
	}
}

func TestExportGroupCallInviteRequiresInviteRight(t *testing.T) {
	f := newBasicGroupFixture(t)
	cleanupGroupCallFixture(t, f.st, f.groupID)
	call, _ := createBasicGroupCall(t, f, f.alice, &tg.PhoneCreateGroupCallRequest{Peer: f.peer(), RandomID: 1})
	input := &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash}
	joinBasicGroupCall(t, f, f.alice, call, 9001)
	joinBasicGroupCall(t, f, f.bob, call, 9002)

	if err := f.st.SetBasicGroupDefaultBannedRights(context.Background(), f.alice.ID, f.groupID, database.BasicGroupBanInviteUsers, 0); err != nil {
		t.Fatal(err)
	}
	_, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneExportGroupCallInviteRequest{Call: input})
	requireRPCError(t, err, "CHAT_WRITE_FORBIDDEN")

	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneExportGroupCallInviteRequest{Call: input}); err != nil {
		t.Fatalf("admin exportGroupCallInvite: %v", err)
	}
}

func TestEditMediaPreservesNoForwards(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "NF1")
	bob := newTestUser(t, st, "NF2")

	fileID, parts := seedPhotoUpload(t, d, alice)
	out, err := replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer:    peerOf(bob),
		Media:   &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: fileID, Parts: parts}},
		Message: "protected", RandomID: nextReplyRandom(), Noforwards: true,
	})
	if err != nil {
		t.Fatalf("sendMedia: %v", err)
	}
	sent := updatesMessages(t, out)[0]
	if !sent.GetNoforwards() {
		t.Fatal("sent media missing noforwards")
	}
	newFile, newParts := seedPhotoUpload(t, d, alice)
	editOut, err := replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesEditMessageRequest{
		Peer: peerOf(bob), ID: sent.ID,
		Media: &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: newFile, Parts: newParts}},
	})
	if err != nil {
		t.Fatalf("editMessage: %v", err)
	}
	updates, ok := editOut.(*tg.Updates)
	if !ok {
		t.Fatalf("editMessage result = %T", editOut)
	}
	var edited *tg.Message
	for _, u := range updates.Updates {
		if e, ok := u.(*tg.UpdateEditMessage); ok {
			edited, _ = e.Message.(*tg.Message)
		}
	}
	if edited == nil || !edited.GetNoforwards() {
		t.Fatalf("edited media lost noforwards: %+v", edited)
	}
	// Removing the media entirely must keep the noforwards protection too.
	clearOut, err := replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesEditMessageRequest{
		Peer: peerOf(bob), ID: sent.ID, Media: &tg.InputMediaEmpty{},
	})
	if err != nil {
		t.Fatalf("editMessage clear media: %v", err)
	}
	clearUpdates, ok := clearOut.(*tg.Updates)
	if !ok {
		t.Fatalf("clear media result = %T", clearOut)
	}
	var cleared *tg.Message
	for _, u := range clearUpdates.Updates {
		if e, ok := u.(*tg.UpdateEditMessage); ok {
			cleared, _ = e.Message.(*tg.Message)
		}
	}
	if cleared == nil || !cleared.GetNoforwards() {
		t.Fatalf("cleared media lost noforwards: %+v", cleared)
	}
}
