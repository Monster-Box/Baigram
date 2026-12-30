package rpc

import (
	"testing"

	"github.com/gotd/td/tg"
)

func editTestUpload(t *testing.T, d *Dispatcher, owner int64, data []byte) *tg.InputFile {
	t.Helper()
	ms, err := d.mediaStore()
	if err != nil {
		t.Fatalf("media store: %v", err)
	}
	fileID := nextReplyRandom()
	parts := seedUploadParts(t, ms, owner, fileID, data, 1<<20)
	return &tg.InputFile{ID: fileID, Parts: parts}
}

func editTestPhoto(t *testing.T, d *Dispatcher, owner int64) *tg.InputMediaUploadedPhoto {
	t.Helper()
	return &tg.InputMediaUploadedPhoto{File: editTestUpload(t, d, owner, testPNG(t, 320, 320))}
}

func editTestDoc(t *testing.T, d *Dispatcher, owner int64, name string) *tg.InputMediaUploadedDocument {
	t.Helper()
	return &tg.InputMediaUploadedDocument{
		File:     editTestUpload(t, d, owner, []byte("edited-doc-"+name)),
		MimeType: "application/octet-stream",
		Attributes: []tg.DocumentAttributeClass{
			&tg.DocumentAttributeFilename{FileName: name},
		},
	}
}

func editedMessageFromUpdates(t *testing.T, out interface{}) *tg.Message {
	t.Helper()
	updates, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("editMessage result = %T, want *tg.Updates", out)
	}
	for _, u := range updates.Updates {
		if edit, ok := u.(*tg.UpdateEditMessage); ok {
			if msg, ok := edit.Message.(*tg.Message); ok {
				return msg
			}
		}
	}
	t.Fatalf("editMessage updates missing UpdateEditMessage: %+v", updates.Updates)
	return nil
}

func TestEditMessageMediaPrivateAndGroup(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := t.Context()

	// Private chat: Alice owns the message; Bob cannot edit it.
	sent := replyRPC(t, f.d, testSession(f.alice.ID), &tg.MessagesSendMessageRequest{
		Peer: peerOf(f.bob), Message: "original", RandomID: nextReplyRandom(),
	}).(*tg.Updates)
	privateID := sent.Updates[0].(*tg.UpdateMessageID).ID

	_, err := callRPCAsErr(t, f.d, testSession(f.bob.ID), &tg.MessagesEditMessageRequest{
		Peer: peerOf(f.alice), ID: privateID, Media: editTestPhoto(t, f.d, f.bob.ID),
	})
	requireRPCError(t, err, "MESSAGE_AUTHOR_REQUIRED")

	edited := editedMessageFromUpdates(t, replyRPC(t, f.d, testSession(f.alice.ID), &tg.MessagesEditMessageRequest{
		Peer: peerOf(f.bob), ID: privateID, Message: "edited photo", Media: editTestPhoto(t, f.d, f.alice.ID),
	}))
	photoMedia, ok := edited.Media.(*tg.MessageMediaPhoto)
	if !ok || edited.Message != "edited photo" || edited.EditDate == 0 {
		t.Fatalf("private photo edit = %+v", edited)
	}
	photo := photoMedia.Photo.(*tg.Photo)
	peerPhoto := replyRPC(t, f.d, testSession(f.bob.ID), &tg.UploadGetFileRequest{
		Location: &tg.InputPhotoFileLocation{ID: photo.ID, AccessHash: photo.AccessHash, FileReference: photo.FileReference, ThumbSize: "m"},
		Limit:    1 << 20,
	}).(*tg.UploadFile)
	if len(peerPhoto.Bytes) == 0 {
		t.Fatal("private peer cannot download edited photo")
	}
	_, err = callRPCAsErr(t, f.d, testSession(f.carol.ID), &tg.UploadGetFileRequest{
		Location: &tg.InputPhotoFileLocation{ID: photo.ID, AccessHash: photo.AccessHash, FileReference: photo.FileReference, ThumbSize: "m"},
		Limit:    1 << 20,
	})
	requireRPCError(t, err, "FILE_ID_INVALID")

	// Existing photo references require reuse authorization.
	carolMsg := replyRPC(t, f.d, testSession(f.carol.ID), &tg.MessagesSendMessageRequest{
		Peer: peerOf(f.alice), Message: "carol", RandomID: nextReplyRandom(),
	}).(*tg.Updates)
	carolID := carolMsg.Updates[0].(*tg.UpdateMessageID).ID
	_, err = callRPCAsErr(t, f.d, testSession(f.carol.ID), &tg.MessagesEditMessageRequest{
		Peer: peerOf(f.alice), ID: carolID,
		Media: &tg.InputMediaPhoto{ID: &tg.InputPhoto{ID: photo.ID, AccessHash: photo.AccessHash, FileReference: photo.FileReference}},
	})
	requireRPCError(t, err, "PHOTO_INVALID")

	docEdited := editedMessageFromUpdates(t, replyRPC(t, f.d, testSession(f.alice.ID), &tg.MessagesEditMessageRequest{
		Peer: peerOf(f.bob), ID: privateID, Media: editTestDoc(t, f.d, f.alice.ID, "private.bin"),
	}))
	doc := docEdited.Media.(*tg.MessageMediaDocument).Document.(*tg.Document)
	replyRPC(t, f.d, testSession(f.bob.ID), &tg.UploadGetFileRequest{
		Location: &tg.InputDocumentFileLocation{ID: doc.ID, AccessHash: doc.AccessHash, FileReference: doc.FileReference},
		Limit:    1 << 20,
	})
	_, err = callRPCAsErr(t, f.d, testSession(f.carol.ID), &tg.UploadGetFileRequest{
		Location: &tg.InputDocumentFileLocation{ID: doc.ID, AccessHash: doc.AccessHash, FileReference: doc.FileReference},
		Limit:    1 << 20,
	})
	requireRPCError(t, err, "FILE_ID_INVALID")

	cleared := editedMessageFromUpdates(t, replyRPC(t, f.d, testSession(f.alice.ID), &tg.MessagesEditMessageRequest{
		Peer: peerOf(f.bob), ID: privateID, Media: &tg.InputMediaEmpty{},
	}))
	if cleared.Media != nil {
		if _, ok := cleared.Media.(*tg.MessageMediaEmpty); !ok {
			t.Fatalf("cleared media = %T, want empty", cleared.Media)
		}
	}

	// Basic group: same ownership rules, members can access edited media, outsiders cannot.
	groupMsg := f.sendText(t, f.alice, "group original")
	_, err = callRPCAsErr(t, f.d, testSession(f.bob.ID), &tg.MessagesEditMessageRequest{
		Peer: f.peer(), ID: int(groupMsg.ID), Media: editTestPhoto(t, f.d, f.bob.ID),
	})
	requireRPCError(t, err, "MESSAGE_AUTHOR_REQUIRED")

	groupEdited := editedMessageFromUpdates(t, replyRPC(t, f.d, testSession(f.alice.ID), &tg.MessagesEditMessageRequest{
		Peer: f.peer(), ID: int(groupMsg.ID), Message: "group photo", Media: editTestPhoto(t, f.d, f.alice.ID),
	}))
	groupPhoto := groupEdited.Media.(*tg.MessageMediaPhoto).Photo.(*tg.Photo)
	groupPhotoLoc := &tg.UploadGetFileRequest{
		Location: &tg.InputPhotoFileLocation{ID: groupPhoto.ID, AccessHash: groupPhoto.AccessHash, FileReference: groupPhoto.FileReference, ThumbSize: "m"},
		Limit:    1 << 20,
	}
	replyRPC(t, f.d, testSession(f.bob.ID), groupPhotoLoc)
	_, err = callRPCAsErr(t, f.d, testSession(f.carol.ID), groupPhotoLoc)
	requireRPCError(t, err, "FILE_ID_INVALID")

	if err := f.st.SetBasicGroupNoForwards(ctx, f.alice.ID, f.groupID, true); err != nil {
		t.Fatalf("enable noforwards: %v", err)
	}
	groupDocEdited := editedMessageFromUpdates(t, replyRPC(t, f.d, testSession(f.alice.ID), &tg.MessagesEditMessageRequest{
		Peer: f.peer(), ID: int(groupMsg.ID), Media: editTestDoc(t, f.d, f.alice.ID, "group.bin"),
	}))
	groupDoc := groupDocEdited.Media.(*tg.MessageMediaDocument)
	groupDocTL := groupDoc.Document.(*tg.Document)
	if !groupDocEdited.GetNoforwards() {
		t.Fatal("edited media in protected group lost noforwards flag")
	}
	replyRPC(t, f.d, testSession(f.bob.ID), &tg.UploadGetFileRequest{
		Location: &tg.InputDocumentFileLocation{ID: groupDocTL.ID, AccessHash: groupDocTL.AccessHash, FileReference: groupDocTL.FileReference},
		Limit:    1 << 20,
	})
	dbDoc, err := f.st.GetDocument(ctx, groupDocTL.ID)
	if err != nil {
		t.Fatalf("get document: %v", err)
	}
	if reusable, err := f.d.canReuseDocument(ctx, f.st, f.bob.ID, dbDoc); err != nil || reusable {
		t.Fatalf("member reuse of protected edited doc = %v, %v; want false, nil", reusable, err)
	}
}
