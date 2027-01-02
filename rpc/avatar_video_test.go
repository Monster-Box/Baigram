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
	"time"

	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/media"
)

func newAvatarTestDispatcher(t *testing.T) (*Dispatcher, *database.Store, *database.User, *database.User) {
	t.Helper()
	st, err := database.Open(testStoreConfig())
	if err != nil {
		t.Skipf("local mysql/redis not available: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	ctx := context.Background()
	alice := newTestUser(t, st, "AvatarA")
	bob := newTestUser(t, st, "AvatarB")
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM photos WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM files WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id IN (?,?)`, alice.ID, bob.ID)
	})

	ms, err := media.New(media.Config{MediaDir: t.TempDir(), UploadDir: t.TempDir(), Driver: "local"})
	if err != nil {
		t.Fatalf("media: %v", err)
	}
	t.Cleanup(func() { _ = ms.Close() })
	d := NewDispatcher(slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
	d.SetStore(st)
	d.SetMedia(ms)
	return d, st, alice, bob
}

func TestUploadProfilePhotoVideoAvatar(t *testing.T) {
	d, st, alice, _ := newAvatarTestDispatcher(t)
	sess := testSession(alice.ID)

	const fileID = int64(779001)
	video := []byte("fake-mp4-avatar-video-bytes")
	if _, err := servePhotoRPC(t, d, sess, &tg.UploadSaveFilePartRequest{
		FileID: fileID, FilePart: 0, Bytes: video,
	}); err != nil {
		t.Fatalf("saveFilePart: %v", err)
	}

	req := &tg.PhotosUploadProfilePhotoRequest{}
	req.SetVideo(&tg.InputFile{ID: fileID, Parts: 1, Name: "avatar.mp4"})
	req.SetVideoStartTs(0.25)
	out, err := servePhotoRPC(t, d, sess, req)
	if err != nil {
		t.Fatalf("upload video profile photo: %v", err)
	}
	got, ok := out.(*tg.PhotosPhoto)
	if !ok {
		t.Fatalf("result = %T", out)
	}
	ph, ok := got.Photo.(*tg.Photo)
	if !ok {
		t.Fatalf("photo = %T", got.Photo)
	}
	if len(ph.Sizes) != 3 {
		t.Fatalf("static sizes = %d, want 3", len(ph.Sizes))
	}
	if len(ph.VideoSizes) != 1 {
		t.Fatalf("video sizes = %d, want 1", len(ph.VideoSizes))
	}
	vs, ok := ph.VideoSizes[0].(*tg.VideoSize)
	if !ok || vs.Type != "u" || vs.W != 640 || vs.H != 640 || vs.Size != len(video) {
		t.Fatalf("video size = %#v", ph.VideoSizes[0])
	}
	if ts, ok := vs.GetVideoStartTs(); !ok || ts != 0.25 {
		t.Fatalf("video_start_ts = %v ok=%v, want 0.25", ts, ok)
	}
	if len(got.Users) != 1 {
		t.Fatalf("users = %d, want 1", len(got.Users))
	}
	self, ok := got.Users[0].(*tg.User)
	if !ok {
		t.Fatalf("user = %T", got.Users[0])
	}
	profilePhoto, ok := self.Photo.(*tg.UserProfilePhoto)
	if !ok || !profilePhoto.HasVideo || profilePhoto.PhotoID != ph.ID {
		t.Fatalf("user profile photo = %#v, want has_video photo %d", self.Photo, ph.ID)
	}

	owner, err := st.GetUserByID(context.Background(), alice.ID)
	if err != nil || owner.ProfilePhotoID != ph.ID {
		t.Fatalf("owner profile photo = %d err=%v, want %d", owner.ProfilePhotoID, err, ph.ID)
	}

	// Download the animated video through the modern photo location.
	videoOut, err := servePhotoRPC(t, d, sess, &tg.UploadGetFileRequest{
		Location: &tg.InputPhotoFileLocation{
			ID: ph.ID, AccessHash: ph.AccessHash, FileReference: ph.FileReference, ThumbSize: "u",
		},
		Limit: 1 << 20,
	})
	if err != nil {
		t.Fatalf("getFile video: %v", err)
	}
	file, ok := videoOut.(*tg.UploadFile)
	if !ok || !bytes.Equal(file.Bytes, video) {
		t.Fatalf("video download = %#v, want original video bytes", videoOut)
	}

	// Android legacy location must also resolve the animated video.
	videoOut, err = servePhotoRPC(t, d, sess, &tg.UploadGetFileRequest{
		Location: &tg.InputFileLocation{
			VolumeID: -ph.ID, LocalID: int('u'), FileReference: ph.FileReference,
		},
		Limit: 1 << 20,
	})
	if err != nil {
		t.Fatalf("legacy getFile video: %v", err)
	}
	if file, ok := videoOut.(*tg.UploadFile); !ok || !bytes.Equal(file.Bytes, video) {
		t.Fatalf("legacy video download = %#v, want original video bytes", videoOut)
	}

	// Static preview sizes remain downloadable.
	staticOut, err := servePhotoRPC(t, d, sess, &tg.UploadGetFileRequest{
		Location: &tg.InputPhotoFileLocation{
			ID: ph.ID, AccessHash: ph.AccessHash, FileReference: ph.FileReference, ThumbSize: "c",
		},
		Limit: 1 << 20,
	})
	if err != nil {
		t.Fatalf("getFile static preview: %v", err)
	}
	if file, ok := staticOut.(*tg.UploadFile); !ok || len(file.Bytes) == 0 {
		t.Fatalf("static preview download = %#v", staticOut)
	}
}

func TestUploadProfilePhotoEmojiMarkupAvatar(t *testing.T) {
	d, _, alice, _ := newAvatarTestDispatcher(t)
	sess := testSession(alice.ID)

	req := &tg.PhotosUploadProfilePhotoRequest{}
	req.SetVideoEmojiMarkup(&tg.VideoSizeEmojiMarkup{
		EmojiID:          99,
		BackgroundColors: []int{0x112233, 0x445566},
	})
	out, err := servePhotoRPC(t, d, sess, req)
	if err != nil {
		t.Fatalf("upload emoji markup avatar: %v", err)
	}
	got, ok := out.(*tg.PhotosPhoto)
	if !ok {
		t.Fatalf("result = %T", out)
	}
	ph, ok := got.Photo.(*tg.Photo)
	if !ok || len(ph.Sizes) != 3 || len(ph.VideoSizes) != 1 {
		t.Fatalf("photo sizes=%d video_sizes=%d", len(ph.Sizes), len(ph.VideoSizes))
	}
	markup, ok := ph.VideoSizes[0].(*tg.VideoSizeEmojiMarkup)
	if !ok || markup.EmojiID != 99 || len(markup.BackgroundColors) != 2 {
		t.Fatalf("video markup = %#v", ph.VideoSizes[0])
	}
	self := got.Users[0].(*tg.User)
	if pp, ok := self.Photo.(*tg.UserProfilePhoto); !ok || !pp.HasVideo {
		t.Fatalf("self profile photo = %#v, want has_video", self.Photo)
	}
}

func TestUploadProfilePhotoInvalidAnimatedCombinations(t *testing.T) {
	d, _, alice, _ := newAvatarTestDispatcher(t)
	sess := testSession(alice.ID)

	var raw bytes.Buffer
	if err := png.Encode(&raw, image.NewRGBA(image.Rect(0, 0, 2, 2))); err != nil {
		t.Fatal(err)
	}
	const fileID = int64(779002)
	if _, err := servePhotoRPC(t, d, sess, &tg.UploadSaveFilePartRequest{
		FileID: fileID, FilePart: 0, Bytes: raw.Bytes(),
	}); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		req  *tg.PhotosUploadProfilePhotoRequest
	}{
		{
			name: "file-and-video",
			req: func() *tg.PhotosUploadProfilePhotoRequest {
				r := &tg.PhotosUploadProfilePhotoRequest{}
				r.SetFile(&tg.InputFile{ID: fileID, Parts: 1})
				r.SetVideo(&tg.InputFile{ID: fileID, Parts: 1})
				return r
			}(),
		},
		{
			name: "video-start-without-video",
			req: func() *tg.PhotosUploadProfilePhotoRequest {
				r := &tg.PhotosUploadProfilePhotoRequest{}
				r.SetVideoStartTs(0.5)
				return r
			}(),
		},
		{
			name: "invalid-markup",
			req: func() *tg.PhotosUploadProfilePhotoRequest {
				r := &tg.PhotosUploadProfilePhotoRequest{}
				r.SetVideoEmojiMarkup(&tg.VideoSizeEmojiMarkup{EmojiID: 99})
				return r
			}(),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := servePhotoRPC(t, d, sess, tc.req)
			var rpcErr *tgerr.Error
			if !errors.As(err, &rpcErr) || rpcErr.Message != "PHOTO_INVALID" {
				t.Fatalf("error = %v, want PHOTO_INVALID", err)
			}
		})
	}
}

func TestUploadContactProfilePhotoVideoAvatar(t *testing.T) {
	d, st, alice, bob := newAvatarTestDispatcher(t)
	ctx := context.Background()
	if _, err := st.DB.ExecContext(ctx,
		`INSERT INTO user_contacts (owner_id, contact_id, first_name, last_name, date) VALUES (?,?,?,?,?)
		 ON DUPLICATE KEY UPDATE first_name=VALUES(first_name)`,
		alice.ID, bob.ID, "Bob", "", int(time.Now().Unix())); err != nil {
		t.Fatalf("insert contact: %v", err)
	}
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_contacts WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM contact_avatars WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
	})

	sess := testSession(alice.ID)
	const fileID = int64(779003)
	video := fmt.Appendf(nil, "contact-avatar-video-%d", time.Now().UnixNano())
	if _, err := servePhotoRPC(t, d, sess, &tg.UploadSaveFilePartRequest{
		FileID: fileID, FilePart: 0, Bytes: video,
	}); err != nil {
		t.Fatalf("saveFilePart: %v", err)
	}
	req := &tg.PhotosUploadContactProfilePhotoRequest{
		UserID: &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
	}
	req.SetVideo(&tg.InputFile{ID: fileID, Parts: 1, Name: "contact.mp4"})
	req.SetVideoStartTs(0.5)
	out, err := servePhotoRPC(t, d, sess, req)
	if err != nil {
		t.Fatalf("upload contact video avatar: %v", err)
	}
	got, ok := out.(*tg.PhotosPhoto)
	if !ok {
		t.Fatalf("result = %T", out)
	}
	ph, ok := got.Photo.(*tg.Photo)
	if !ok || len(ph.VideoSizes) != 1 {
		t.Fatalf("contact photo = %#v", got.Photo)
	}
	if vs, ok := ph.VideoSizes[0].(*tg.VideoSize); !ok || vs.Type != "u" || vs.Size != len(video) {
		t.Fatalf("contact video size = %#v", ph.VideoSizes[0])
	}
	if id, ok, err := st.GetContactAvatar(ctx, alice.ID, bob.ID); err != nil || !ok || id != ph.ID {
		t.Fatalf("contact avatar = %d ok=%v err=%v, want %d", id, ok, err, ph.ID)
	}
}
