package rpc

import (
	"bytes"
	"context"
	"testing"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func TestBasicGroupDocumentDownloadAuthorization(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()

	out, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSendMediaRequest{
		Peer: f.peer(), Media: f.uploadedDoc(t, f.alice, "shared.bin"), RandomID: nextReplyRandom(),
	})
	if err != nil {
		t.Fatalf("sendMedia document: %v", err)
	}
	msgs := updatesMessages(t, out)
	if len(msgs) != 1 {
		t.Fatalf("sendMedia returned %d messages", len(msgs))
	}
	mediaDoc, ok := msgs[0].Media.(*tg.MessageMediaDocument)
	if !ok {
		t.Fatalf("sendMedia media = %T, want document", msgs[0].Media)
	}
	doc, ok := mediaDoc.Document.(*tg.Document)
	if !ok {
		t.Fatalf("document = %T", mediaDoc.Document)
	}
	loc := &tg.InputDocumentFileLocation{ID: doc.ID, AccessHash: doc.AccessHash, FileReference: doc.FileReference}
	want := []byte("group-file-shared.bin")

	for _, viewer := range []*database.User{f.alice, f.bob} {
		served, err := f.d.serveDocumentFile(ctx, f.st, viewer.ID, loc, 0, len(want))
		if err != nil {
			t.Fatalf("member %d download: %v", viewer.ID, err)
		}
		file, ok := served.(*tg.UploadFile)
		if !ok || !bytes.Equal(file.Bytes, want) {
			t.Fatalf("member %d download = %T, want %q", viewer.ID, served, want)
		}
	}

	_, err = f.d.serveDocumentFile(ctx, f.st, f.carol.ID, loc, 0, len(want))
	requireRPCError(t, err, "FILE_ID_INVALID")

	dbDoc, err := f.st.GetDocument(ctx, doc.ID)
	if err != nil {
		t.Fatalf("get document: %v", err)
	}
	if reusable, err := f.d.canReuseDocument(ctx, f.st, f.bob.ID, dbDoc); err != nil || !reusable {
		t.Fatalf("member reuse = %v, %v; want true, nil", reusable, err)
	}
	if reusable, err := f.d.canReuseDocument(ctx, f.st, f.carol.ID, dbDoc); err != nil || reusable {
		t.Fatalf("non-member reuse = %v, %v; want false, nil", reusable, err)
	}

	if _, _, err := f.st.RemoveBasicGroupMember(ctx, f.alice.ID, f.groupID, f.bob.ID); err != nil {
		t.Fatalf("remove bob: %v", err)
	}
	_, err = f.d.serveDocumentFile(ctx, f.st, f.bob.ID, loc, 0, len(want))
	requireRPCError(t, err, "FILE_ID_INVALID")
	if reusable, err := f.d.canReuseDocument(ctx, f.st, f.bob.ID, dbDoc); err != nil || reusable {
		t.Fatalf("removed member reuse = %v, %v; want false, nil", reusable, err)
	}
}
