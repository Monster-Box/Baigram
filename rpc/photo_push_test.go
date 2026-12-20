package rpc

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"image"
	"image/png"
	"sync"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

type photoPushRecord struct {
	userID     int64
	authKeyHex string
	sessionID  int64
	obj        bin.Object
}

type photoPushLog struct {
	mu       sync.Mutex
	user     []photoPushRecord
	session  []photoPushRecord
	excluded []photoPushRecord
}

func (l *photoPushLog) clear() {
	l.mu.Lock()
	l.user = nil
	l.session = nil
	l.excluded = nil
	l.mu.Unlock()
}

func (l *photoPushLog) snapshot(kind string) []photoPushRecord {
	l.mu.Lock()
	defer l.mu.Unlock()
	var src []photoPushRecord
	switch kind {
	case "user":
		src = l.user
	case "session":
		src = l.session
	case "excluded":
		src = l.excluded
	}
	return append([]photoPushRecord(nil), src...)
}

func installPhotoPushCapture(d *Dispatcher, log *photoPushLog) {
	d.SetPusher(func(userID int64, obj bin.Object) int {
		log.mu.Lock()
		log.user = append(log.user, photoPushRecord{userID: userID, obj: obj})
		log.mu.Unlock()
		return 1
	})
	d.SetSessionPusher(func(userID int64, authKeyHex string, sessionID int64, obj bin.Object) int {
		log.mu.Lock()
		log.session = append(log.session, photoPushRecord{userID: userID, authKeyHex: authKeyHex, sessionID: sessionID, obj: obj})
		log.mu.Unlock()
		return 1
	})
	d.SetSessionExcluder(func(userID int64, authKeyHex string, sessionID int64, obj bin.Object) int {
		log.mu.Lock()
		log.excluded = append(log.excluded, photoPushRecord{userID: userID, authKeyHex: authKeyHex, sessionID: sessionID, obj: obj})
		log.mu.Unlock()
		return 1
	})
}

func callPhotoRPCWithSession(t *testing.T, d *Dispatcher, sess *mtp.Session, sessionID int64, req bin.Object) (layerx.Out, error) {
	t.Helper()
	var b bin.Buffer
	if err := req.Encode(&b); err != nil {
		t.Fatalf("encode request: %v", err)
	}
	taken, err := d.table.TakeOpt(layerx.L228, &b, layerx.Opts{})
	if err != nil {
		t.Fatalf("take request: %v", err)
	}
	ctx := withRPCSession(context.Background(), sess)
	ctx = withPresenceSession(ctx, sess, &mtp.Envelope{SessionID: sessionID})
	return d.table.Serve(ctx, taken)
}

func testAvatarPNG(t *testing.T) []byte {
	t.Helper()
	var raw bytes.Buffer
	if err := png.Encode(&raw, image.NewRGBA(image.Rect(0, 0, 4, 4))); err != nil {
		t.Fatalf("encode png: %v", err)
	}
	return raw.Bytes()
}

func uploadTestPNGAvatar(t *testing.T, d *Dispatcher, sess *mtp.Session, sessionID, fileID int64) *tg.Photo {
	t.Helper()
	if _, err := callPhotoRPCWithSession(t, d, sess, sessionID, &tg.UploadSaveFilePartRequest{
		FileID: fileID, FilePart: 0, Bytes: testAvatarPNG(t),
	}); err != nil {
		t.Fatalf("saveFilePart %d: %v", fileID, err)
	}
	out, err := callPhotoRPCWithSession(t, d, sess, sessionID, &tg.PhotosUploadProfilePhotoRequest{
		File: &tg.InputFile{ID: fileID, Parts: 1, Name: fmt.Sprintf("%d.png", fileID)},
	})
	if err != nil {
		t.Fatalf("uploadProfilePhoto %d: %v", fileID, err)
	}
	res, ok := out.(*tg.PhotosPhoto)
	if !ok {
		t.Fatalf("uploadProfilePhoto result = %T", out)
	}
	photo, ok := res.Photo.(*tg.Photo)
	if !ok {
		t.Fatalf("uploadProfilePhoto photo = %T", res.Photo)
	}
	return photo
}

func assertSelfPhotoPushRecords(t *testing.T, recs []photoPushRecord, userID, sessionID int64, wantPhoto bool, wantPhotoID int64, wantVideo bool) {
	t.Helper()
	if len(recs) != 1 {
		t.Fatalf("push records = %d, want 1: %+v", len(recs), recs)
	}
	rec := recs[0]
	if rec.userID != userID {
		t.Fatalf("push user = %d, want %d", rec.userID, userID)
	}
	if sessionID != 0 && rec.sessionID != sessionID {
		t.Fatalf("push session = %d, want %d", rec.sessionID, sessionID)
	}
	upd, ok := rec.obj.(*tg.Updates)
	if !ok {
		t.Fatalf("push object = %T, want *tg.Updates", rec.obj)
	}
	hasUserUpdate := false
	for _, u := range upd.Updates {
		if uu, ok := u.(*tg.UpdateUser); ok && uu.UserID == userID {
			hasUserUpdate = true
		}
	}
	if !hasUserUpdate {
		t.Fatalf("push updates = %+v, want UpdateUser for %d", upd.Updates, userID)
	}
	if len(upd.Users) != 1 {
		t.Fatalf("push users = %d, want self user", len(upd.Users))
	}
	self, ok := upd.Users[0].(*tg.User)
	if !ok || self.ID != userID || !self.Self {
		t.Fatalf("push user = %T %+v, want self %d", upd.Users[0], upd.Users[0], userID)
	}
	pp, hasProfilePhoto := self.Photo.(*tg.UserProfilePhoto)
	if !wantPhoto {
		if hasProfilePhoto {
			t.Fatalf("push self photo = %+v, want cleared", self.Photo)
		}
		return
	}
	if !hasProfilePhoto || pp.PhotoID != wantPhotoID {
		t.Fatalf("push self photo = %+v, want photo %d", self.Photo, wantPhotoID)
	}
	if pp.HasVideo != wantVideo {
		t.Fatalf("push self photo has_video = %v, want %v", pp.HasVideo, wantVideo)
	}
}

func TestProfilePhotoDeleteCurrentPromotesFallbackAndPushes(t *testing.T) {
	d, st, alice, bob := newAvatarTestDispatcher(t)
	sess := newAuthTestSession(t)
	sess.SetUserID(alice.ID)
	const sessionID = int64(88011)

	log := &photoPushLog{}
	installPhotoPushCapture(d, log)
	d.selfPhotoEchoPushDelay = 0

	var photos []*tg.Photo
	for i := 0; i < 3; i++ {
		photos = append(photos, uploadTestPNGAvatar(t, d, sess, sessionID, int64(880101+i)))
		// Force the same Unix second: order must still follow upload order via the monotonic ID.
		if _, err := st.DB.ExecContext(context.Background(),
			`UPDATE photos SET date=? WHERE id=?`, int64(1700000000), photos[i].ID); err != nil {
			t.Fatalf("set photo date: %v", err)
		}
	}
	if got := len(log.snapshot("excluded")); got != 3 {
		t.Fatalf("other-session pushes after 3 uploads = %d, want 3", got)
	}
	if got := len(log.snapshot("session")); got != 3 {
		t.Fatalf("current-session echoes after 3 uploads = %d, want 3", got)
	}
	for i, photo := range photos {
		recs := log.snapshot("excluded")
		assertSelfPhotoPushRecords(t, recs[i:i+1], alice.ID, sessionID, true, photo.ID, false)
	}
	log.clear()

	// Insert a newer message photo (file_id=0) to ensure profile fallback never promotes it.
	messagePhotoID := int64(880199)
	if err := st.CreateMessagePhoto(context.Background(), &database.Photo{
		ID: messagePhotoID, OwnerID: alice.ID, FileID: 0, AccessHash: 77, FileReference: []byte{1, 2, 3},
		Date: int(time.Now().Unix()) + 3600, DCID: photoDC, Width: 640, Height: 640, Size: 10,
		Sizes: []byte(`[{"t":"a","w":150,"h":150,"s":10},{"t":"c","w":640,"h":640,"s":10}]`),
		Thumb: []byte{1, 2, 3},
	}); err != nil {
		t.Fatalf("create message photo: %v", err)
	}

	// DrKLO deletes the current avatar with photos.updateProfilePhoto(InputPhotoEmpty).
	out, err := callPhotoRPCWithSession(t, d, sess, sessionID, &tg.PhotosUpdateProfilePhotoRequest{
		ID: &tg.InputPhotoEmpty{},
	})
	if err != nil {
		t.Fatalf("updateProfilePhoto(empty): %v", err)
	}
	res, ok := out.(*tg.PhotosPhoto)
	if !ok {
		t.Fatalf("updateProfilePhoto(empty) result = %T", out)
	}
	next, ok := res.Photo.(*tg.Photo)
	if !ok || next.ID != photos[1].ID {
		t.Fatalf("promoted photo = %#v, want %d", res.Photo, photos[1].ID)
	}
	if len(res.Users) != 1 {
		t.Fatalf("response users = %d, want self", len(res.Users))
	}
	self, ok := res.Users[0].(*tg.User)
	if !ok {
		t.Fatalf("response user = %T", res.Users[0])
	}
	if pp, ok := self.Photo.(*tg.UserProfilePhoto); !ok || pp.PhotoID != photos[1].ID {
		t.Fatalf("response self photo = %+v, want %d", self.Photo, photos[1].ID)
	}

	me, err := st.GetUserByID(context.Background(), alice.ID)
	if err != nil || me.ProfilePhotoID != photos[1].ID {
		t.Fatalf("current photo = %d err=%v, want %d", me.ProfilePhotoID, err, photos[1].ID)
	}
	if _, err := st.GetLivePhoto(context.Background(), photos[2].ID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("deleted current photo still live: err=%v", err)
	}
	if _, err := st.GetLivePhoto(context.Background(), messagePhotoID); err != nil {
		t.Fatalf("message photo should be untouched: %v", err)
	}

	assertSelfPhotoPushRecords(t, log.snapshot("excluded"), alice.ID, sessionID, true, photos[1].ID, false)
	assertSelfPhotoPushRecords(t, log.snapshot("session"), alice.ID, sessionID, true, photos[1].ID, false)
	log.clear()

	albumOut, err := callPhotoRPCWithSession(t, d, sess, sessionID, &tg.PhotosGetUserPhotosRequest{
		UserID: &tg.InputUserSelf{}, Limit: maxPhotoList,
	})
	if err != nil {
		t.Fatalf("getUserPhotos: %v", err)
	}
	album, ok := albumOut.(*tg.PhotosPhotos)
	if !ok {
		t.Fatalf("getUserPhotos result = %T", albumOut)
	}
	if len(album.Photos) != 2 {
		t.Fatalf("album photos = %d, want 2 remaining profile photos", len(album.Photos))
	}
	firstAlbum, ok1 := album.Photos[0].(*tg.Photo)
	secondAlbum, ok2 := album.Photos[1].(*tg.Photo)
	if !ok1 || !ok2 || firstAlbum.ID != photos[1].ID || secondAlbum.ID != photos[0].ID {
		t.Fatalf("album order = %v, want [%d, %d] newest first even with equal date", album.Photos, photos[1].ID, photos[0].ID)
	}
	seen := map[int64]bool{}
	for _, pc := range album.Photos {
		if p, ok := pc.(*tg.Photo); ok {
			seen[p.ID] = true
		}
	}
	if !seen[photos[0].ID] || !seen[photos[1].ID] || seen[photos[2].ID] || seen[messagePhotoID] {
		t.Fatalf("album photos = %v, want only %d and %d", seen, photos[0].ID, photos[1].ID)
	}

	//owner-scop and does not require the access hash
	delOut, err := callPhotoRPCWithSession(t, d, sess, sessionID, &tg.PhotosDeletePhotosRequest{
		ID: []tg.InputPhotoClass{&tg.InputPhoto{ID: photos[0].ID}},
	})
	if err != nil {
		t.Fatalf("deletePhotos non-current: %v", err)
	}
	vec, ok := delOut.(longVector)
	if !ok || len(vec) != 1 || vec[0] != photos[0].ID {
		t.Fatalf("deletePhotos result = %#v, want [%d]", delOut, photos[0].ID)
	}
	assertSelfPhotoPushRecords(t, log.snapshot("excluded"), alice.ID, sessionID, true, photos[1].ID, false)
	assertSelfPhotoPushRecords(t, log.snapshot("session"), alice.ID, sessionID, true, photos[1].ID, false)
	log.clear()

	// Cross-user delete must not touch Alice's profile photos and must not push.
	bobSess := newAuthTestSession(t)
	bobSess.SetUserID(bob.ID)
	deniedOut, err := callPhotoRPCWithSession(t, d, bobSess, 88012, &tg.PhotosDeletePhotosRequest{
		ID: []tg.InputPhotoClass{&tg.InputPhoto{ID: photos[1].ID, AccessHash: photos[1].AccessHash}},
	})
	if err != nil {
		t.Fatalf("bob deletePhotos: %v", err)
	}
	if vec, ok := deniedOut.(longVector); !ok || len(vec) != 0 {
		t.Fatalf("bob deleted alice photo: %#v", deniedOut)
	}
	if _, err := st.GetLivePhoto(context.Background(), photos[1].ID); err != nil {
		t.Fatalf("alice current photo removed by bob: %v", err)
	}
	if got := len(log.snapshot("excluded")) + len(log.snapshot("session")) + len(log.snapshot("user")); got != 0 {
		t.Fatalf("denied delete pushed %d updates, want 0", got)
	}
}

func TestProfilePhotoChangeDoesNotPushToRelatedUsers(t *testing.T) {
	d, st, alice, bob := newAvatarTestDispatcher(t)
	ctx := context.Background()
	if _, err := st.DB.ExecContext(ctx,
		`INSERT INTO user_contacts (owner_id, contact_id, first_name, last_name, date) VALUES (?,?,?,?,?)`,
		bob.ID, alice.ID, "Alias", "", int(time.Now().Unix())); err != nil {
		t.Fatalf("insert contact: %v", err)
	}

	sess := newAuthTestSession(t)
	sess.SetUserID(alice.ID)
	const sessionID = int64(88044)
	log := &photoPushLog{}
	installPhotoPushCapture(d, log)
	d.selfPhotoEchoPushDelay = 0

	_ = uploadTestPNGAvatar(t, d, sess, sessionID, 880501)
	if recs := log.snapshot("user"); len(recs) != 0 {
		t.Fatalf("related-user pushes after upload = %+v, want none", recs)
	}

	bobSess := newAuthTestSession(t)
	bobSess.SetUserID(bob.ID)
	diffOut, err := callPhotoRPCWithSession(t, d, bobSess, 88045, &tg.UpdatesGetDifferenceRequest{Pts: 0, Date: 0, Qts: 0})
	if err != nil {
		t.Fatalf("bob getDifference: %v", err)
	}
	if diff, ok := diffOut.(*tg.UpdatesDifference); ok {
		for _, uc := range diff.OtherUpdates {
			if uu, isUser := uc.(*tg.UpdateUser); isUser && uu.UserID == alice.ID {
				t.Fatalf("bob difference updates = %+v, want no UpdateUser(%d)", diff.OtherUpdates, alice.ID)
			}
		}
	}

	if _, err := callPhotoRPCWithSession(t, d, sess, sessionID, &tg.PhotosUpdateProfilePhotoRequest{
		ID: &tg.InputPhotoEmpty{},
	}); err != nil {
		t.Fatalf("clear profile photo: %v", err)
	}
	if recs := log.snapshot("user"); len(recs) != 0 {
		t.Fatalf("related-user pushes after clear = %+v, want none", recs)
	}
}

func TestVideoAvatarUploadAndDeletePushHasVideo(t *testing.T) {
	d, st, alice, _ := newAvatarTestDispatcher(t)
	sess := newAuthTestSession(t)
	sess.SetUserID(alice.ID)
	const sessionID = int64(88022)

	log := &photoPushLog{}
	installPhotoPushCapture(d, log)
	d.selfPhotoEchoPushDelay = 0

	uploadMarkup := func(emojiID int64) *tg.Photo {
		req := &tg.PhotosUploadProfilePhotoRequest{}
		req.SetVideoEmojiMarkup(&tg.VideoSizeEmojiMarkup{
			EmojiID:          emojiID,
			BackgroundColors: []int{0x112233, 0x445566},
		})
		out, err := callPhotoRPCWithSession(t, d, sess, sessionID, req)
		if err != nil {
			t.Fatalf("upload markup avatar: %v", err)
		}
		res, ok := out.(*tg.PhotosPhoto)
		if !ok {
			t.Fatalf("upload markup result = %T", out)
		}
		photo, ok := res.Photo.(*tg.Photo)
		if !ok || len(photo.VideoSizes) != 1 {
			t.Fatalf("markup photo = %#v, want video_sizes", res.Photo)
		}
		self := res.Users[0].(*tg.User)
		if pp, ok := self.Photo.(*tg.UserProfilePhoto); !ok || !pp.HasVideo || pp.PhotoID != photo.ID {
			t.Fatalf("upload markup self photo = %+v, want has_video %d", self.Photo, photo.ID)
		}
		log.clear()
		return photo
	}

	first := uploadMarkup(99)
	second := uploadMarkup(100)

	// The uploads themselves echoed updateUser + a full self user with has_video.
	out, err := callPhotoRPCWithSession(t, d, sess, sessionID, &tg.PhotosUpdateProfilePhotoRequest{
		ID: &tg.InputPhotoEmpty{},
	})
	if err != nil {
		t.Fatalf("clear current video avatar: %v", err)
	}
	res, ok := out.(*tg.PhotosPhoto)
	if !ok {
		t.Fatalf("clear result = %T", out)
	}
	promoted, ok := res.Photo.(*tg.Photo)
	if !ok || promoted.ID != first.ID {
		t.Fatalf("clear promoted photo = %#v, want %d", res.Photo, first.ID)
	}
	if vs, ok := promoted.VideoSizes[0].(*tg.VideoSizeEmojiMarkup); !ok || vs.EmojiID != 99 {
		t.Fatalf("clear promoted video_sizes = %#v", promoted.VideoSizes)
	}
	self := res.Users[0].(*tg.User)
	pp, ok := self.Photo.(*tg.UserProfilePhoto)
	if !ok || !pp.HasVideo || pp.PhotoID != first.ID || len(pp.StrippedThumb) == 0 {
		t.Fatalf("clear response self photo = %+v, want %d has_video with stripped_thumb", self.Photo, first.ID)
	}
	assertSelfPhotoPushRecords(t, log.snapshot("excluded"), alice.ID, sessionID, true, first.ID, true)
	assertSelfPhotoPushRecords(t, log.snapshot("session"), alice.ID, sessionID, true, first.ID, true)

	if _, err := st.GetLivePhoto(context.Background(), second.ID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("deleted video avatar still live: err=%v", err)
	}
	if _, err := st.GetLivePhoto(context.Background(), first.ID); err != nil {
		t.Fatalf("promoted video avatar not live: %v", err)
	}
}

func TestSelfPhotoCurrentSessionEchoIsDelayed(t *testing.T) {
	d, _, alice, _ := newAvatarTestDispatcher(t)
	sess := newAuthTestSession(t)
	sess.SetUserID(alice.ID)
	const sessionID = int64(88033)

	log := &photoPushLog{}
	installPhotoPushCapture(d, log)
	d.selfPhotoEchoPushDelay = defaultSelfPhotoEchoPushDelay

	req := &tg.PhotosUploadProfilePhotoRequest{}
	req.SetVideoEmojiMarkup(&tg.VideoSizeEmojiMarkup{EmojiID: 101, BackgroundColors: []int{0x223344}})
	out, err := callPhotoRPCWithSession(t, d, sess, sessionID, req)
	if err != nil {
		t.Fatalf("upload markup avatar: %v", err)
	}
	photo := out.(*tg.PhotosPhoto).Photo.(*tg.Photo)

	if got := len(log.snapshot("session")); got != 0 {
		t.Fatalf("current-session echo fired synchronously: %d pushes", got)
	}
	assertSelfPhotoPushRecords(t, log.snapshot("excluded"), alice.ID, sessionID, true, photo.ID, true)

	deadline := time.Now().Add(3 * time.Second)
	for len(log.snapshot("session")) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	assertSelfPhotoPushRecords(t, log.snapshot("session"), alice.ID, sessionID, true, photo.ID, true)
}
