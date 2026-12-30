package rpc

import (
	"bytes"
	"testing"
	"time"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func TestBasicGroupInviteWireFlow(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := t.Context()

	exported, _ := callRPCAsWire(t, f.d, testSession(f.alice.ID), &tg.MessagesExportChatInviteRequest{
		Peer: f.peer(),
	})
	link, ok := exported.(*tg.ChatInviteExported)
	if !ok {
		t.Fatalf("exportChatInvite = %T, want *tg.ChatInviteExported", exported)
	}
	if got := inviteToken(link.Link); got == "" {
		t.Fatalf("exported link invalid: %q", link.Link)
	}

	invite, err := f.st.GetBasicGroupDefaultInvite(ctx, f.groupID)
	if err != nil || invite == nil {
		t.Fatalf("default invite: %v, %+v", err, invite)
	}
	for _, hash := range []string{invite.Key, inviteLink(invite.Key), link.Link} {
		preview, _ := callRPCAsWire(t, f.d, testSession(f.carol.ID), &tg.MessagesCheckChatInviteRequest{Hash: hash})
		chatInvite, ok := preview.(*tg.ChatInvite)
		if !ok {
			t.Fatalf("checkChatInvite(%q) = %T, want *tg.ChatInvite", hash, preview)
		}
		if chatInvite.Title != "group ops" || chatInvite.ParticipantsCount != 2 {
			t.Fatalf("checkChatInvite(%q) = %+v", hash, chatInvite)
		}
	}

	joined, _ := callRPCAsWire(t, f.d, testSession(f.carol.ID), &tg.MessagesImportChatInviteRequest{
		Hash: invite.Key,
	})
	if okJoin, ok := joined.(*tg.MessagesChatInviteJoinResultOk); !ok || okJoin.Updates == nil {
		t.Fatalf("importChatInvite = %T, want *tg.MessagesChatInviteJoinResultOk", joined)
	}
	if _, members, err := f.st.GetBasicGroup(ctx, f.carol.ID, f.groupID); err != nil || len(members) != 3 {
		t.Fatalf("carol membership: members=%d err=%v", len(members), err)
	}
	already, _ := callRPCAsWire(t, f.d, testSession(f.carol.ID), &tg.MessagesCheckChatInviteRequest{Hash: invite.Key})
	if _, ok := already.(*tg.ChatInviteAlready); !ok {
		t.Fatalf("checkChatInvite after join = %T, want *tg.ChatInviteAlready", already)
	}

	_, err = callRPCAsErr(t, f.d, testSession(f.carol.ID), &tg.MessagesCheckChatInviteRequest{Hash: "not_a_real_invite_hash_123"})
	requireRPCError(t, err, "INVITE_HASH_INVALID")

	now := int(time.Now().Unix())
	expiredKey := "expired_invite_hash_123456789"
	if err := f.st.CreateBasicGroupInvite(ctx, f.alice.ID, f.groupID, database.BasicGroupInvite{
		Key: expiredKey, CreatedAt: now - 3600, ExpireDate: now - 60,
	}); err != nil {
		t.Fatalf("create expired invite: %v", err)
	}
	_, err = callRPCAsErr(t, f.d, testSession(f.carol.ID), &tg.MessagesCheckChatInviteRequest{Hash: expiredKey})
	requireRPCError(t, err, "INVITE_HASH_EXPIRED")
	_, err = callRPCAsErr(t, f.d, testSession(f.carol.ID), &tg.MessagesImportChatInviteRequest{Hash: expiredKey})
	requireRPCError(t, err, "INVITE_HASH_EXPIRED")
}

func TestBasicGroupInvitePreviewAvatars(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := t.Context()
	t.Cleanup(func() {
		_, _ = f.st.DB.ExecContext(ctx, `DELETE FROM photos WHERE owner_id IN (?,?)`, f.groupID, f.alice.ID)
	})

	raw := testPNG(t, 480, 320)
	groupFileID := nextReplyRandom()
	replyRPC(t, f.d, testSession(f.alice.ID), &tg.UploadSaveFilePartRequest{FileID: groupFileID, Bytes: raw})
	edited := replyRPC(t, f.d, testSession(f.alice.ID), &tg.MessagesEditChatPhotoRequest{
		ChatID: f.chatID,
		Photo:  &tg.InputChatUploadedPhoto{File: &tg.InputFile{ID: groupFileID, Parts: 1, Name: "avatar.png"}},
	}).(*tg.Updates)
	groupPhoto := edited.Updates[0].(*tg.UpdateNewMessage).Message.(*tg.MessageService).Action.(*tg.MessageActionChatEditPhoto).Photo.(*tg.Photo)

	alicePhoto := uploadTestPNGAvatar(t, f.d, testSession(f.alice.ID), 1, nextReplyRandom())

	invite, err := f.st.GetBasicGroupDefaultInvite(ctx, f.groupID)
	if err != nil || invite == nil {
		t.Fatalf("default invite: %v, %+v", err, invite)
	}
	preview, _ := callRPCAsWire(t, f.d, testSession(f.carol.ID), &tg.MessagesCheckChatInviteRequest{Hash: invite.Key})
	chatInvite, ok := preview.(*tg.ChatInvite)
	if !ok {
		t.Fatalf("checkChatInvite = %T, want *tg.ChatInvite", preview)
	}
	photo, ok := chatInvite.Photo.(*tg.Photo)
	if !ok || photo.ID != groupPhoto.ID || len(photo.Sizes) == 0 {
		t.Fatalf("invite preview photo = %+v, want group photo %d", chatInvite.Photo, groupPhoto.ID)
	}
	if len(chatInvite.Participants) != 2 {
		t.Fatalf("invite preview participants = %d, want 2", len(chatInvite.Participants))
	}
	var alicePreview *tg.User
	for _, user := range chatInvite.Participants {
		if u, ok := user.(*tg.User); ok && u.ID == f.alice.ID {
			alicePreview = u
		}
	}
	if alicePreview == nil || alicePreview.Photo == nil || alicePreview.Photo.(*tg.UserProfilePhoto).PhotoID != alicePhoto.ID {
		t.Fatalf("invite preview missing alice avatar: %+v", alicePreview)
	}

	// Non-member can download the group avatar shown in the invite preview.
	groupLocation := &tg.InputPhotoFileLocation{
		ID: photo.ID, AccessHash: photo.AccessHash, FileReference: photo.FileReference, ThumbSize: "c",
	}
	avatar := replyRPC(t, f.d, testSession(f.carol.ID), &tg.UploadGetFileRequest{Location: groupLocation, Limit: 1 << 20}).(*tg.UploadFile)
	if !bytes.Equal(avatar.Bytes, raw) {
		t.Fatal("invite preview group avatar mismatch")
	}
	peerAvatar := replyRPC(t, f.d, testSession(f.carol.ID), &tg.UploadGetFileRequest{
		Location: &tg.InputPeerPhotoFileLocation{Peer: f.peer(), PhotoID: groupPhoto.ID, Big: true}, Limit: 1 << 20,
	}).(*tg.UploadFile)
	if !bytes.Equal(peerAvatar.Bytes, raw) {
		t.Fatal("invite preview peer photo mismatch")
	}

	// Non-member can download the participant avatar shown in the invite preview.
	replyRPC(t, f.d, testSession(f.carol.ID), &tg.UploadGetFileRequest{
		Location: &tg.InputPeerPhotoFileLocation{
			Peer:    &tg.InputPeerUser{UserID: f.alice.ID, AccessHash: f.alice.AccessHash},
			PhotoID: alicePhoto.ID,
		}, Limit: 1 << 20,
	})

	if err := f.st.RevokeBasicGroupInvitesCreatedBy(ctx, f.alice.ID, f.groupID); err != nil {
		t.Fatal(err)
	}
	_, err = replyRPCErr(t, f.d, testSession(f.carol.ID), &tg.UploadGetFileRequest{Location: groupLocation, Limit: 1 << 20})
	requireRPCError(t, err, "FILE_ID_INVALID")
	_, err = callRPCAsErr(t, f.d, testSession(f.carol.ID), &tg.MessagesCheckChatInviteRequest{Hash: invite.Key})
	requireRPCError(t, err, "INVITE_HASH_INVALID")
}
