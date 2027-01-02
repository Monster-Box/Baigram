package rpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/media"
	"github.com/Monster-Box/Baigram/mtp"
)

func newMediaDispatcher(t *testing.T, st *database.Store) *Dispatcher {
	t.Helper()
	ms, err := media.New(media.Config{
		MediaDir:  t.TempDir(),
		UploadDir: t.TempDir(),
		Driver:    "local",
	})
	if err != nil {
		t.Fatalf("media store: %v", err)
	}
	t.Cleanup(func() { _ = ms.Close() })
	d := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.SetStore(st)
	d.SetMedia(ms)
	return d
}

func callGetFile(t *testing.T, d *Dispatcher, sess *mtp.Session, loc tg.InputFileLocationClass) (tg.UploadFileClass, error) {
	t.Helper()
	var b bin.Buffer
	req := &tg.UploadGetFileRequest{Location: loc, Offset: 0, Limit: 1 << 20}
	if err := req.Encode(&b); err != nil {
		t.Fatalf("encode getFile: %v", err)
	}
	taken, err := d.table.TakeOpt(layerx.L228, &b, layerx.Opts{})
	if err != nil {
		t.Fatalf("take getFile: %v", err)
	}
	out, err := d.table.Serve(withRPCSession(context.Background(), sess), taken)
	if err != nil {
		return nil, err
	}
	file, ok := out.(tg.UploadFileClass)
	if !ok {
		t.Fatalf("getFile returned %T", out)
	}
	return file, nil
}

func assertRPCError(t *testing.T, err error, message string) {
	t.Helper()
	var rpcErr *tgerr.Error
	if !errors.As(err, &rpcErr) {
		t.Fatalf("expected rpc error %s, got %v", message, err)
	}
	if rpcErr.Message != message {
		t.Fatalf("expected rpc error %s, got %s", message, rpcErr.Message)
	}
}

func TestDocumentFileAuthorization(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "DocA")
	bob := newTestUser(t, st, "DocB")
	carol := newTestUser(t, st, "DocC")

	docID := time.Now().UnixNano() & 0x7fffffffffffffff
	if docID == 0 {
		docID = 1
	}
	accessHash := docID ^ 0x55aa55aa
	fileRef := []byte("0123456789abcdef")
	payload := []byte("document-body")
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM documents WHERE id=?`, docID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM file_blobs WHERE location_key=?`, fmt.Sprintf("doc:%d", docID))
	})

	if err := st.CreateDocument(ctx, &database.Document{
		ID: docID, OwnerID: alice.ID, AccessHash: accessHash, FileReference: fileRef,
		Date: int(time.Now().Unix()), DCID: serverDC, MimeType: "application/octet-stream",
		Size: int64(len(payload)),
		Attributes: []database.DocumentAttribute{
			{Kind: database.DocAttrFilename, FileName: "a.bin"},
		},
	}); err != nil {
		t.Fatalf("create document: %v", err)
	}
	objectKey := fmt.Sprintf("test-doc-%d", docID)
	ms, err := d.mediaStore()
	if err != nil {
		t.Fatalf("media store: %v", err)
	}
	if err := ms.WriteBlob(ctx, objectKey, bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatalf("write blob: %v", err)
	}
	if err := st.PutFileBlob(ctx, database.FileBlob{
		LocationKey: fmt.Sprintf("doc:%d", docID), Backend: "local", ObjectKey: objectKey,
		Size: int64(len(payload)), MimeType: "application/octet-stream",
	}); err != nil {
		t.Fatalf("put blob: %v", err)
	}

	loc := &tg.InputDocumentFileLocation{
		ID: docID, AccessHash: accessHash, FileReference: fileRef, ThumbSize: "",
	}

	file, err := callGetFile(t, d, testSession(alice.ID), loc)
	if err != nil {
		t.Fatalf("owner download: %v", err)
	}
	got, ok := file.(*tg.UploadFile)
	if !ok || !bytes.Equal(got.Bytes, payload) {
		t.Fatalf("owner download bytes mismatch: %#v", file)
	}

	if _, err := callGetFile(t, d, testSession(bob.ID), loc); err == nil {
		t.Fatal("stranger download must fail")
	} else {
		assertRPCError(t, err, "FILE_ID_INVALID")
	}

	badHash := *loc
	badHash.AccessHash = accessHash ^ 1
	if _, err := callGetFile(t, d, testSession(bob.ID), &badHash); err == nil {
		t.Fatal("wrong access hash must fail")
	} else {
		assertRPCError(t, err, "FILE_ID_INVALID")
	}

	badRef := *loc
	badRef.FileReference = []byte("ffffffffffffffff")
	if _, err := callGetFile(t, d, testSession(bob.ID), &badRef); err == nil {
		t.Fatal("wrong file reference must fail")
	} else {
		assertRPCError(t, err, "FILE_REFERENCE_INVALID")
	}

	if _, _, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: alice.ID, ToID: bob.ID, Text: "", Date: int(time.Now().Unix()),
		MediaKind: database.MediaKindDocument, MediaID: docID,
	}); err != nil {
		t.Fatalf("send media message: %v", err)
	}

	if _, err := callGetFile(t, d, testSession(bob.ID), loc); err != nil {
		t.Fatalf("recipient download: %v", err)
	}
	if _, err := callGetFile(t, d, testSession(carol.ID), loc); err == nil {
		t.Fatal("non-participant download must fail")
	} else {
		assertRPCError(t, err, "FILE_ID_INVALID")
	}
}

func TestPhotoFileAuthorization(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "PicA")
	bob := newTestUser(t, st, "PicB")
	carol := newTestUser(t, st, "PicC")

	photoID := time.Now().UnixNano() & 0x7fffffffffffffff
	if photoID == 0 {
		photoID = 1
	}
	accessHash := photoID ^ 0x33cc33cc
	fileRef := []byte("fedcba9876543210")
	payload := []byte("photo-bytes")
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM photos WHERE id=?`, photoID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM file_blobs WHERE location_key=?`, fmt.Sprintf("photo:%d:c", photoID))
	})

	ms, err := d.mediaStore()
	if err != nil {
		t.Fatalf("media store: %v", err)
	}
	if _, _, err := ms.WritePhoto(ctx, photoID, payload); err != nil {
		t.Fatalf("write photo: %v", err)
	}
	if _, err := st.DB.ExecContext(ctx,
		`INSERT INTO photos (id, owner_id, file_id, access_hash, file_reference, date, dc_id, width, height, size, sizes)
		 VALUES (?,?,?,?,?,?,?,?,?,?,?)`,
		photoID, alice.ID, 0, accessHash, fileRef, int(time.Now().Unix()), serverDC, 640, 640, len(payload),
		[]byte(`[{"t":"c","w":640,"h":640,"s":11}]`)); err != nil {
		t.Fatalf("insert photo: %v", err)
	}

	loc := &tg.InputPhotoFileLocation{
		ID: photoID, AccessHash: accessHash, FileReference: fileRef, ThumbSize: "c",
	}

	if _, _, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: alice.ID, ToID: bob.ID, Text: "", Date: int(time.Now().Unix()),
		MediaKind: database.MediaKindPhoto, MediaID: photoID,
	}); err != nil {
		t.Fatalf("send photo message: %v", err)
	}

	if _, err := callGetFile(t, d, testSession(bob.ID), loc); err != nil {
		t.Fatalf("recipient photo download: %v", err)
	}
	if _, err := callGetFile(t, d, testSession(carol.ID), loc); err == nil {
		t.Fatal("non-participant photo download must fail")
	} else {
		assertRPCError(t, err, "FILE_ID_INVALID")
	}
}
