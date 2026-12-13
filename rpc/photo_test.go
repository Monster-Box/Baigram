package rpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	"image/png"
	"log/slog"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/media"
	"github.com/Monster-Box/Baigram/mtp"
)

func servePhotoRPC(t *testing.T, d *Dispatcher, sess *mtp.Session, req bin.Object) (layerx.Out, error) {
	t.Helper()
	var b bin.Buffer
	if err := req.Encode(&b); err != nil {
		t.Fatalf("encode request: %v", err)
	}
	taken, err := d.table.TakeOpt(layerx.L228, &b, layerx.Opts{})
	if err != nil {
		t.Fatalf("take request: %v", err)
	}
	return d.table.Serve(withRPCSession(context.Background(), sess), taken)
}

func TestPhotoCrossUserDenied(t *testing.T) {
	st, err := database.Open(database.Config{
		MySQLHost: "127.0.0.1", MySQLPort: 3306, MySQLUser: "root",
		MySQLDatabase: "baigram_test", RedisHost: "127.0.0.1", RedisPort: 6380, RedisDB: 9,
	})
	if err != nil {
		t.Skipf("local mysql/redis not available: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	ctx := context.Background()
	a, err := st.CreateUser(ctx, fmt.Sprintf("+86134%08d", randomPhoneSuffix(t)), "Alice", "Photo")
	if err != nil {
		t.Fatalf("create alice: %v", err)
	}
	b, err := st.CreateUser(ctx, fmt.Sprintf("+86133%08d", randomPhoneSuffix(t)), "Bob", "Photo")
	if err != nil {
		t.Fatalf("create bob: %v", err)
	}
	defer st.DB.ExecContext(ctx, `DELETE FROM users WHERE id IN (?,?)`, a.ID, b.ID)
	defer st.DB.ExecContext(ctx, `DELETE FROM photos WHERE owner_id IN (?,?)`, a.ID, b.ID)
	defer st.DB.ExecContext(ctx, `DELETE FROM files WHERE owner_id IN (?,?)`, a.ID, b.ID)

	ms, err := media.New(media.Config{MediaDir: t.TempDir(), UploadDir: t.TempDir(), Driver: "local"})
	if err != nil {
		t.Fatalf("media: %v", err)
	}
	d := NewDispatcher(slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
	d.SetStore(st)
	d.SetMedia(ms)
	sessA := &mtp.Session{}
	sessA.SetUserID(a.ID)
	sessB := &mtp.Session{}
	sessB.SetUserID(b.ID)

	var raw bytes.Buffer
	if err := png.Encode(&raw, image.NewRGBA(image.Rect(0, 0, 2, 2))); err != nil {
		t.Fatalf("encode png: %v", err)
	}
	const fileID = int64(778001)
	if _, err := servePhotoRPC(t, d, sessA, &tg.UploadSaveFilePartRequest{
		FileID: fileID, FilePart: 0, Bytes: raw.Bytes(),
	}); err != nil {
		t.Fatalf("alice saveFilePart: %v", err)
	}
	uploaded, err := servePhotoRPC(t, d, sessA, &tg.PhotosUploadProfilePhotoRequest{
		File: &tg.InputFile{ID: fileID, Parts: 1, Name: "a.png"},
	})
	if err != nil {
		t.Fatalf("alice uploadProfilePhoto: %v", err)
	}
	ph, ok := uploaded.(*tg.PhotosPhoto).Photo.(*tg.Photo)
	if !ok {
		t.Fatalf("unexpected photo result: %#v", uploaded)
	}
	if len(ph.Sizes) != 3 {
		t.Fatalf("photo sizes = %d, want 3", len(ph.Sizes))
	}

	got, err := servePhotoRPC(t, d, sessB, &tg.UploadGetFileRequest{
		Location: &tg.InputPeerPhotoFileLocation{Peer: &tg.InputPeerUser{UserID: a.ID, AccessHash: a.AccessHash}, PhotoID: ph.ID},
		Limit:    1 << 20,
	})
	if err != nil {
		t.Fatalf("bob download alice avatar: %v", err)
	}
	if file, ok := got.(*tg.UploadFile); !ok || len(file.Bytes) == 0 {
		t.Fatalf("bob avatar bytes: %#v", got)
	}

	got, err = servePhotoRPC(t, d, sessA, &tg.UploadGetFileRequest{
		Location: &tg.InputPhotoFileLocation{
			ID: ph.ID, AccessHash: ph.AccessHash, FileReference: ph.FileReference, ThumbSize: "c",
		},
		Limit: 1 << 20,
	})
	if err != nil {
		t.Fatalf("alice download own photo: %v", err)
	}
	if file, ok := got.(*tg.UploadFile); !ok || !bytes.Equal(file.Bytes, raw.Bytes()) {
		t.Fatalf("alice photo bytes mismatch: %#v", got)
	}

	_, err = servePhotoRPC(t, d, sessB, &tg.PhotosUpdateProfilePhotoRequest{
		ID: &tg.InputPhoto{ID: ph.ID, AccessHash: ph.AccessHash, FileReference: ph.FileReference},
	})
	var rpcErr *tgerr.Error
	if !errors.As(err, &rpcErr) || rpcErr.Message != "PHOTO_ID_INVALID" {
		t.Fatalf("bob set alice photo: err=%v", err)
	}

	deleted, err := servePhotoRPC(t, d, sessB, &tg.PhotosDeletePhotosRequest{
		ID: []tg.InputPhotoClass{&tg.InputPhoto{ID: ph.ID, AccessHash: ph.AccessHash, FileReference: ph.FileReference}},
	})
	if err != nil {
		t.Fatalf("bob deletePhotos: %v", err)
	}
	if vec, ok := deleted.(longVector); !ok || len(vec) != 0 {
		t.Fatalf("bob deleted alice photo: %#v", deleted)
	}

	if _, err := st.GetLivePhoto(ctx, ph.ID); err != nil {
		t.Fatalf("alice photo is gone: %v", err)
	}
	owner, err := st.GetUserByID(ctx, a.ID)
	if err != nil || owner.ProfilePhotoID != ph.ID {
		t.Fatalf("alice profile photo changed: %#v %v", owner, err)
	}

	_, err = servePhotoRPC(t, d, sessB, &tg.UploadGetFileRequest{
		Location: &tg.InputPhotoFileLocation{
			ID: ph.ID, AccessHash: ph.AccessHash + 1, FileReference: ph.FileReference, ThumbSize: "c",
		},
		Limit: 1024,
	})
	if !errors.As(err, &rpcErr) || rpcErr.Message != "FILE_ID_INVALID" {
		t.Fatalf("bob used wrong access hash: err=%v", err)
	}

	const fileID2 = int64(778002)
	if _, err := servePhotoRPC(t, d, sessA, &tg.UploadSaveFilePartRequest{
		FileID: fileID2, FilePart: 0, Bytes: raw.Bytes(),
	}); err != nil {
		t.Fatalf("alice save second photo: %v", err)
	}
	second, err := servePhotoRPC(t, d, sessA, &tg.PhotosUploadProfilePhotoRequest{
		File: &tg.InputFile{ID: fileID2, Parts: 1, Name: "b.png"},
	})
	if err != nil {
		t.Fatalf("alice upload second photo: %v", err)
	}
	ph2, ok := second.(*tg.PhotosPhoto).Photo.(*tg.Photo)
	if !ok || ph2.ID == ph.ID {
		t.Fatalf("second photo: %#v", second)
	}
	me, err := st.GetUserByID(ctx, a.ID)
	if err != nil || me.ProfilePhotoID != ph2.ID {
		t.Fatalf("current photo = %d, want %d", me.ProfilePhotoID, ph2.ID)
	}

	if _, err := servePhotoRPC(t, d, sessA, &tg.PhotosDeletePhotosRequest{
		ID: []tg.InputPhotoClass{&tg.InputPhoto{ID: ph2.ID, AccessHash: ph2.AccessHash}},
	}); err != nil {
		t.Fatalf("alice delete current photo: %v", err)
	}
	me, err = st.GetUserByID(ctx, a.ID)
	if err != nil || me.ProfilePhotoID != ph.ID {
		t.Fatalf("fallback photo = %d, want %d", me.ProfilePhotoID, ph.ID)
	}

	if _, err := servePhotoRPC(t, d, sessA, &tg.PhotosUpdateProfilePhotoRequest{
		ID: &tg.InputPhotoEmpty{},
	}); err != nil {
		t.Fatalf("alice clear photo: %v", err)
	}
	me, err = st.GetUserByID(ctx, a.ID)
	if err != nil || me.ProfilePhotoID != 0 {
		t.Fatalf("cleared photo = %d", me.ProfilePhotoID)
	}
	if _, err := st.GetLivePhoto(ctx, ph.ID); err != nil {
		t.Fatalf("clear removed album photo: %v", err)
	}
}
