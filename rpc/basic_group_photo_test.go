package rpc

import (
	"bytes"
	"context"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/media"
)

func TestBasicGroupPhotoLifecycle(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()
	t.Cleanup(func() { _, _ = f.st.DB.ExecContext(ctx, "DELETE FROM photos WHERE owner_id=?", f.groupID) })
	edit := func(photo tg.InputChatPhotoClass) *tg.MessagesEditChatPhotoRequest {
		return &tg.MessagesEditChatPhotoRequest{ChatID: f.chatID, Photo: photo}
	}
	remove := edit(&tg.InputChatPhotoEmpty{})
	_, err := replyRPCErr(t, f.d, testSession(f.carol.ID), remove)
	requireRPCError(t, err, "CHAT_ID_INVALID")

	raw := testPNG(t, 480, 320)
	fileID := nextReplyRandom()
	replyRPC(t, f.d, testSession(f.bob.ID), &tg.UploadSaveFilePartRequest{FileID: fileID, Bytes: raw})
	set := edit(&tg.InputChatUploadedPhoto{File: &tg.InputFile{ID: fileID, Parts: 1, Name: "avatar.png"}})
	if err := f.st.SetBasicGroupDefaultBannedRights(ctx, f.alice.ID, f.groupID, database.BasicGroupBanChangeInfo, 0); err != nil {
		t.Fatal(err)
	}
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), set)
	requireRPCError(t, err, "CHAT_WRITE_FORBIDDEN")
	if err := f.st.SetBasicGroupDefaultBannedRights(ctx, f.alice.ID, f.groupID, 0, 0); err != nil {
		t.Fatal(err)
	}

	var pushed *tg.Updates
	f.d.SetPusher(func(uid int64, obj bin.Object) int {
		if uid == f.alice.ID {
			pushed, _ = obj.(*tg.Updates)
		}
		return 1
	})
	result := replyRPC(t, f.d, testSession(f.bob.ID), set).(*tg.Updates)
	photo := result.Updates[0].(*tg.UpdateNewMessage).Message.(*tg.MessageService).Action.(*tg.MessageActionChatEditPhoto).Photo.(*tg.Photo)
	if pushed == nil || pushed.Chats[0].(*tg.Chat).Photo.(*tg.ChatPhoto).PhotoID != photo.ID {
		t.Fatalf("missing group photo push to another member")
	}
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), set)
	requireRPCError(t, err, "CHAT_NOT_MODIFIED")

	fullReq := &tg.MessagesGetFullChatRequest{ChatID: f.chatID}
	full := replyRPC(t, f.d, testSession(f.alice.ID), fullReq).(*tg.MessagesChatFull).FullChat.(*tg.ChatFull)
	if got, ok := full.GetChatPhoto(); !ok || got.(*tg.Photo).ID != photo.ID {
		t.Fatal("missing full chat photo")
	}
	download := &tg.UploadGetFileRequest{Location: &tg.InputPeerPhotoFileLocation{Peer: f.peer(), PhotoID: photo.ID}, Limit: 1 << 20}
	small := replyRPC(t, f.d, testSession(f.alice.ID), download).(*tg.UploadFile)
	if w, h, ok := media.Dimensions(small.Bytes); !ok || w != 160 || h != 160 {
		t.Fatalf("small avatar dimensions: %d x %d", w, h)
	}
	download.Location.(*tg.InputPeerPhotoFileLocation).Big = true
	big := replyRPC(t, f.d, testSession(f.alice.ID), download).(*tg.UploadFile)
	if !bytes.Equal(big.Bytes, raw) {
		t.Fatal("large avatar differs from the uploaded image")
	}
	original := &tg.UploadGetFileRequest{Location: &tg.InputPhotoFileLocation{ID: photo.ID, AccessHash: photo.AccessHash, FileReference: photo.FileReference, ThumbSize: "c"}, Limit: 1 << 20}

	// A non-member cannot fetch the avatar just because a default invite exists.
	_, err = replyRPCErr(t, f.d, testSession(f.carol.ID), download)
	requireRPCError(t, err, "FILE_ID_INVALID")
	_, err = replyRPCErr(t, f.d, testSession(f.carol.ID), original)
	requireRPCError(t, err, "FILE_ID_INVALID")

	// After resolving the invite link the non-member can preview the avatar.
	invite, err := f.st.GetBasicGroupDefaultInvite(ctx, f.groupID)
	if err != nil || invite == nil {
		t.Fatalf("default invite: %v", err)
	}
	if _, err := replyRPCErr(t, f.d, testSession(f.carol.ID), &tg.MessagesCheckChatInviteRequest{Hash: invite.Key}); err != nil {
		t.Fatalf("checkChatInvite: %v", err)
	}
	guestBig := replyRPC(t, f.d, testSession(f.carol.ID), download).(*tg.UploadFile)
	if !bytes.Equal(guestBig.Bytes, raw) {
		t.Fatal("invite preview avatar differs from the uploaded image")
	}

	replyRPC(t, f.d, testSession(f.alice.ID), original)
	replyRPC(t, f.d, testSession(f.carol.ID), original)

	if err := f.st.RevokeBasicGroupInvitesCreatedBy(ctx, f.alice.ID, f.groupID); err != nil {
		t.Fatal(err)
	}
	_, err = replyRPCErr(t, f.d, testSession(f.carol.ID), download)
	requireRPCError(t, err, "FILE_ID_INVALID")
	_, err = replyRPCErr(t, f.d, testSession(f.carol.ID), original)
	requireRPCError(t, err, "FILE_ID_INVALID")

	removed := replyRPC(t, f.d, testSession(f.alice.ID), remove).(*tg.Updates)
	if _, ok := removed.Updates[0].(*tg.UpdateNewMessage).Message.(*tg.MessageService).Action.(*tg.MessageActionChatDeletePhoto); !ok {
		t.Fatal("missing delete photo service message")
	}
	full = replyRPC(t, f.d, testSession(f.bob.ID), fullReq).(*tg.MessagesChatFull).FullChat.(*tg.ChatFull)
	if _, ok := full.GetChatPhoto(); ok {
		t.Fatal("removed photo still present in full chat")
	}
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), download)
	requireRPCError(t, err, "FILE_ID_INVALID")
	gallery := replyRPC(t, f.d, testSession(f.alice.ID), &tg.MessagesSearchRequest{Peer: f.peer(), Filter: &tg.InputMessagesFilterChatPhotos{}, Limit: 10}).(*tg.MessagesMessages)
	if len(gallery.Messages) != 1 || gallery.Messages[0].(*tg.MessageService).Action.(*tg.MessageActionChatEditPhoto).Photo.(*tg.Photo).ID != photo.ID {
		t.Fatal("avatar history did not retain the photo")
	}
	replyRPC(t, f.d, testSession(f.alice.ID), original)
	restore := edit(&tg.InputChatPhoto{ID: &tg.InputPhoto{ID: photo.ID, AccessHash: photo.AccessHash, FileReference: photo.FileReference}})
	replyRPC(t, f.d, testSession(f.alice.ID), restore)
	// A member banned from viewing the group loses avatar access as well.
	if err := f.st.SetBasicGroupDefaultBannedRights(ctx, f.alice.ID, f.groupID, database.BasicGroupBanViewMessages, 0); err != nil {
		t.Fatal(err)
	}
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), original)
	requireRPCError(t, err, "FILE_ID_INVALID")
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), download)
	requireRPCError(t, err, "FILE_ID_INVALID")
	if err := f.st.SetBasicGroupDefaultBannedRights(ctx, f.alice.ID, f.groupID, 0, 0); err != nil {
		t.Fatal(err)
	}
	replyRPC(t, f.d, testSession(f.bob.ID), original)

	if _, _, err := f.st.RemoveBasicGroupMember(ctx, f.alice.ID, f.groupID, f.bob.ID); err != nil {
		t.Fatal(err)
	}
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), original)
	requireRPCError(t, err, "FILE_ID_INVALID")
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), download)
	requireRPCError(t, err, "FILE_ID_INVALID")
}

func TestBasicGroupPhotoFromExistingPhoto(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()
	t.Cleanup(func() { _, _ = f.st.DB.ExecContext(ctx, "DELETE FROM photos WHERE owner_id=?", f.groupID) })
	src := uploadTestPNGAvatar(t, f.d, testSession(f.alice.ID), 1, nextReplyRandom())
	input := &tg.InputPhoto{ID: src.ID, AccessHash: src.AccessHash, FileReference: src.FileReference}
	set := &tg.MessagesEditChatPhotoRequest{ChatID: f.chatID, Photo: &tg.InputChatPhoto{ID: input}}
	out := replyRPC(t, f.d, testSession(f.alice.ID), set).(*tg.Updates)
	id := out.Chats[0].(*tg.Chat).Photo.(*tg.ChatPhoto).PhotoID
	if id == src.ID {
		t.Fatal("group reused personal avatar storage")
	}
	replyRPC(t, f.d, testSession(f.alice.ID), &tg.PhotosDeletePhotosRequest{ID: []tg.InputPhotoClass{input}})
	replyRPC(t, f.d, testSession(f.bob.ID), &tg.UploadGetFileRequest{
		Location: &tg.InputPeerPhotoFileLocation{Peer: f.peer(), PhotoID: id, Big: true}, Limit: 4096,
	})
}
