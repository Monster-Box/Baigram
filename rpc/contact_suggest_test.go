package rpc

import (
	"bytes"
	"context"
	"errors"
	"image"
	"image/png"
	"log/slog"
	"testing"
	"time"

	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/media"
	"github.com/Monster-Box/Baigram/mtp"
)

func newSuggestDispatcher(t *testing.T, st *database.Store) *Dispatcher {
	t.Helper()
	ms, err := media.New(media.Config{MediaDir: t.TempDir(), UploadDir: t.TempDir(), Driver: "local"})
	if err != nil {
		t.Fatalf("media: %v", err)
	}
	t.Cleanup(func() { _ = ms.Close() })
	d := NewDispatcher(slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
	d.SetStore(st)
	d.SetMedia(ms)
	return d
}

func contactPNG(t *testing.T) []byte {
	t.Helper()
	var raw bytes.Buffer
	if err := png.Encode(&raw, image.NewRGBA(image.Rect(0, 0, 2, 2))); err != nil {
		t.Fatalf("encode png: %v", err)
	}
	return raw.Bytes()
}

func savePart(t *testing.T, d *Dispatcher, sess *mtp.Session, fileID int64, data []byte) {
	t.Helper()
	if _, err := callRPCAsErr(t, d, sess, &tg.UploadSaveFilePartRequest{FileID: fileID, FilePart: 0, Bytes: data}); err != nil {
		t.Fatalf("saveFilePart: %v", err)
	}
}

func fullUserOf(t *testing.T, d *Dispatcher, viewer, target *database.User) *tg.UsersUserFull {
	t.Helper()
	out, err := callRPCAsErr(t, d, testSession(viewer.ID), &tg.UsersGetFullUserRequest{
		ID: &tg.InputUser{UserID: target.ID, AccessHash: target.AccessHash},
	})
	if err != nil {
		t.Fatalf("getFullUser: %v", err)
	}
	full, ok := out.(*tg.UsersUserFull)
	if !ok {
		t.Fatalf("getFullUser returned %T", out)
	}
	return full
}

func userPhotoID(t *testing.T, users []tg.UserClass, id int64) (int64, bool) {
	t.Helper()
	u := userInUsers(t, users, id)
	photo, ok := u.Photo.(*tg.UserProfilePhoto)
	if !ok || photo == nil {
		return 0, false
	}
	return photo.PhotoID, photo.Personal
}

func TestContactAvatarOverridePerViewer(t *testing.T) {
	st := openTestStore(t)
	d := newSuggestDispatcher(t, st)
	alice := newTestUser(t, st, "AvA")
	bob := newTestUser(t, st, "AvB")
	carol := newTestUser(t, st, "AvC")
	ctx := context.Background()

	addContactAs(t, d, alice, bob, "Bobby", "", "")

	savePart(t, d, testSession(bob.ID), 900001, contactPNG(t))
	out, err := callRPCAsErr(t, d, testSession(bob.ID), &tg.PhotosUploadProfilePhotoRequest{
		File: &tg.InputFile{ID: 900001, Parts: 1, Name: "b.png"},
	})
	if err != nil {
		t.Fatalf("bob uploadProfilePhoto: %v", err)
	}
	if _, ok := out.(*tg.PhotosPhoto); !ok {
		t.Fatalf("uploadProfilePhoto returned %T", out)
	}
	bobUser, err := st.GetUserByID(ctx, bob.ID)
	if err != nil || bobUser.ProfilePhotoID == 0 {
		t.Fatalf("bob profile photo not set: %v", err)
	}
	realPhoto := bobUser.ProfilePhotoID

	savePart(t, d, testSession(alice.ID), 900002, contactPNG(t))
	out, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.PhotosUploadContactProfilePhotoRequest{
		UserID: &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		File:   &tg.InputFile{ID: 900002, Parts: 1, Name: "c.png"},
	})
	if err != nil {
		t.Fatalf("alice uploadContactProfilePhoto: %v", err)
	}
	res, ok := out.(*tg.PhotosPhoto)
	if !ok {
		t.Fatalf("uploadContactProfilePhoto returned %T", out)
	}
	overridePhoto, ok := res.Photo.(*tg.Photo)
	if !ok || overridePhoto.ID == 0 {
		t.Fatalf("override photo = %#v", res.Photo)
	}
	override := overridePhoto.ID

	if id, personal := userPhotoID(t, res.Users, bob.ID); id != override || !personal {
		t.Fatalf("upload response user photo=%d personal=%v, want %d personal", id, personal, override)
	}

	replayOut, rerr := callRPCAsErr(t, d, testSession(alice.ID), &tg.PhotosUploadContactProfilePhotoRequest{
		UserID: &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		File:   &tg.InputFile{ID: 900002, Parts: 1, Name: "c.png"},
	})
	if rerr != nil {
		t.Fatalf("replay contact photo: %v", rerr)
	}
	replayRes, ok := replayOut.(*tg.PhotosPhoto)
	if !ok {
		t.Fatalf("replay returned %T", replayOut)
	}
	if photo, ok := replayRes.Photo.(*tg.Photo); !ok || photo.ID != override {
		t.Fatalf("replay photo = %#v, want %d", replayRes.Photo, override)
	}

	full := fullUserOf(t, d, alice, bob)
	if id, personal := userPhotoID(t, full.Users, bob.ID); id != override || !personal {
		t.Fatalf("alice entity photo=%d personal=%v", id, personal)
	}
	if p, ok := full.FullUser.GetPersonalPhoto(); !ok {
		t.Fatalf("alice personal_photo missing")
	} else if photo, ok := p.(*tg.Photo); !ok || photo.ID != override {
		t.Fatalf("alice personal_photo = %#v", p)
	}
	if p, ok := full.FullUser.GetProfilePhoto(); !ok {
		t.Fatalf("alice real profile_photo missing")
	} else if photo, ok := p.(*tg.Photo); !ok || photo.ID != realPhoto {
		t.Fatalf("alice real profile_photo = %#v, want %d", p, realPhoto)
	}

	foreign := fullUserOf(t, d, carol, bob)
	if id, personal := userPhotoID(t, foreign.Users, bob.ID); id != realPhoto || personal {
		t.Fatalf("carol entity photo=%d personal=%v, want real %d", id, personal, realPhoto)
	}
	if _, ok := foreign.FullUser.GetPersonalPhoto(); ok {
		t.Fatalf("carol sees alice personal_photo")
	}
	if p, ok := foreign.FullUser.GetProfilePhoto(); !ok {
		t.Fatalf("carol real profile_photo missing")
	} else if photo, ok := p.(*tg.Photo); !ok || photo.ID != realPhoto {
		t.Fatalf("carol profile_photo = %#v", p)
	}

	self := fullUserOf(t, d, bob, bob)
	if id, personal := userPhotoID(t, self.Users, bob.ID); id != realPhoto || personal {
		t.Fatalf("bob view of self photo=%d personal=%v", id, personal)
	}

	got, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.UploadGetFileRequest{
		Location: &tg.InputPeerPhotoFileLocation{
			Peer:    &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash},
			PhotoID: override,
			Big:     true,
		},
		Limit: 1 << 20,
	})
	if err != nil {
		t.Fatalf("alice download override: %v", err)
	}
	if file, ok := got.(*tg.UploadFile); !ok || len(file.Bytes) == 0 {
		t.Fatalf("override download = %#v", got)
	}
	var dlErr *tgerr.Error
	_, err = callRPCAsErr(t, d, testSession(carol.ID), &tg.UploadGetFileRequest{
		Location: &tg.InputPeerPhotoFileLocation{
			Peer:    &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash},
			PhotoID: override,
		},
		Limit: 1 << 20,
	})
	if !errors.As(err, &dlErr) || dlErr.Message != "FILE_ID_INVALID" {
		t.Fatalf("carol override download err = %v", err)
	}

	setPrivacy(t, d, st, bob.ID, database.PrivacyKeyProfilePhoto, database.PrivacyDisallowAll)
	d.invalidatePrivacy(bob.ID)
	hidden := fullUserOf(t, d, alice, bob)
	if id, personal := userPhotoID(t, hidden.Users, bob.ID); id != override || !personal {
		t.Fatalf("override did not bypass privacy: id=%d personal=%v", id, personal)
	}
	if _, ok := hidden.FullUser.GetPersonalPhoto(); !ok {
		t.Fatalf("personal_photo missing under privacy")
	}
	if _, ok := hidden.FullUser.GetProfilePhoto(); ok {
		t.Fatalf("real profile_photo leaked past privacy")
	}
	hiddenForeign := fullUserOf(t, d, carol, bob)
	if _, ok := hiddenForeign.FullUser.GetProfilePhoto(); ok {
		t.Fatalf("carol got hidden real photo")
	}
	if u := userInUsers(t, hiddenForeign.Users, bob.ID); u.Photo != nil {
		t.Fatalf("carol got a photo under privacy: %#v", u.Photo)
	}

	out, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.PhotosUploadContactProfilePhotoRequest{
		Save:   true,
		UserID: &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
	})
	if err != nil {
		t.Fatalf("alice clear contact photo: %v", err)
	}
	if _, ok := out.(*tg.PhotosPhoto); !ok {
		t.Fatalf("clear returned %T", out)
	}
	cleared := fullUserOf(t, d, alice, bob)
	if _, ok := cleared.FullUser.GetPersonalPhoto(); ok {
		t.Fatalf("personal_photo still set after clear")
	}
	if u := userInUsers(t, cleared.Users, bob.ID); u.Photo != nil {
		t.Fatalf("cleared entity photo leaked: %#v", u.Photo)
	}

	var rpcErr *tgerr.Error
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.PhotosUploadContactProfilePhotoRequest{
		Save:   true,
		UserID: &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		Video:  &tg.InputFile{ID: 1, Parts: 1, Name: "v.mp4"},
	})
	if !errors.As(err, &rpcErr) || rpcErr.Message != "FILE_PARTS_INVALID" {
		t.Fatalf("video-only save missing upload err = %v", err)
	}

	_, err = callRPCAsErr(t, d, &mtp.Session{}, &tg.PhotosUploadContactProfilePhotoRequest{
		Save:   true,
		UserID: &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
	})
	if !errors.As(err, &rpcErr) || rpcErr.Message != "AUTH_KEY_UNREGISTERED" {
		t.Fatalf("unauthenticated contact photo err = %v", err)
	}

	_, err = callRPCAsErr(t, d, testSession(carol.ID), &tg.PhotosUploadContactProfilePhotoRequest{
		Save:   true,
		UserID: &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
	})
	if !errors.As(err, &rpcErr) || rpcErr.Message != "CONTACT_MISSING" {
		t.Fatalf("non-contact photo err = %v", err)
	}

	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.PhotosUploadContactProfilePhotoRequest{
		Save:   true,
		UserID: &tg.InputUserSelf{},
	})
	if !errors.As(err, &rpcErr) || rpcErr.Message != "USER_ID_INVALID" {
		t.Fatalf("self contact photo err = %v", err)
	}

	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.PhotosUploadContactProfilePhotoRequest{
		UserID: &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
	})
	if !errors.As(err, &rpcErr) || rpcErr.Message != "NEED_ACTION_MISSING" {
		t.Fatalf("no-action photo err = %v", err)
	}
}

func TestSuggestBirthdayServiceMessage(t *testing.T) {
	st := openTestStore(t)
	d := newSuggestDispatcher(t, st)
	alice := newTestUser(t, st, "SbA")
	bob := newTestUser(t, st, "SbB")
	ctx := context.Background()
	addContactAs(t, d, bob, alice, "Alice", "", "")
	if _, err := st.SendMessage(ctx, bob.ID, alice.ID, "hi", int(time.Now().Unix())); err != nil {
		t.Fatalf("seed message: %v", err)
	}

	birthday := tg.Birthday{Day: 9, Month: 12}
	birthday.SetYear(2005)
	out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.UsersSuggestBirthdayRequest{
		ID:       &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		Birthday: birthday,
	})
	if err != nil {
		t.Fatalf("suggestBirthday: %v", err)
	}
	upd, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("suggestBirthday returned %T", out)
	}
	act := serviceBirthdayAction(t, upd.Updates)
	if act.Birthday.Day != 9 || act.Birthday.Month != 12 || act.Birthday.Year != 2005 {
		t.Fatalf("birthday = %+v", act.Birthday)
	}

	out, err = callRPCAsErr(t, d, testSession(bob.ID), &tg.MessagesGetHistoryRequest{
		Peer: inputPeerOf(alice), Limit: 10,
	})
	if err != nil {
		t.Fatalf("bob getHistory: %v", err)
	}
	hist, ok := out.(*tg.MessagesMessagesSlice)
	if !ok {
		t.Fatalf("getHistory returned %T", out)
	}
	var found *tg.MessageActionSuggestBirthday
	for _, mc := range hist.Messages {
		svc, ok := mc.(*tg.MessageService)
		if !ok {
			continue
		}
		if action, ok := svc.Action.(*tg.MessageActionSuggestBirthday); ok {
			found = action
		}
	}
	if found == nil || found.Birthday.Day != 9 || found.Birthday.Month != 12 {
		t.Fatalf("bob history missing birthday suggestion: %+v", found)
	}

	bad := tg.Birthday{Day: 32, Month: 1}
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.UsersSuggestBirthdayRequest{
		ID:       &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		Birthday: bad,
	})
	var rpcErr *tgerr.Error
	if !errors.As(err, &rpcErr) || rpcErr.Message != "BIRTHDAY_INVALID" {
		t.Fatalf("invalid birthday err = %v", err)
	}

	future := tg.Birthday{Day: 1, Month: 1}
	future.SetYear(time.Now().Year() + 1)
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.UsersSuggestBirthdayRequest{
		ID:       &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		Birthday: future,
	})
	if !errors.As(err, &rpcErr) || rpcErr.Message != "BIRTHDAY_INVALID" {
		t.Fatalf("future birthday err = %v", err)
	}

	if err := st.UpdateUserBirthday(ctx, bob.ID, 3, 5, 1990); err != nil {
		t.Fatalf("set bob birthday: %v", err)
	}
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.UsersSuggestBirthdayRequest{
		ID:       &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		Birthday: birthday,
	})
	if !errors.As(err, &rpcErr) || rpcErr.Message != "BIRTHDAY_ALREADY" {
		t.Fatalf("birthday already err = %v", err)
	}

	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.UsersSuggestBirthdayRequest{
		ID:       &tg.InputUser{UserID: alice.ID, AccessHash: alice.AccessHash},
		Birthday: tg.Birthday{Day: 1, Month: 1},
	})
	if !errors.As(err, &rpcErr) || rpcErr.Message != "USER_ID_INVALID" {
		t.Fatalf("self suggest err = %v", err)
	}

	_, err = callRPCAsErr(t, d, &mtp.Session{}, &tg.UsersSuggestBirthdayRequest{
		ID:       &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		Birthday: birthday,
	})
	if !errors.As(err, &rpcErr) || rpcErr.Message != "AUTH_KEY_UNREGISTERED" {
		t.Fatalf("unauthenticated suggest err = %v", err)
	}
}

func serviceBirthdayAction(t *testing.T, updates []tg.UpdateClass) *tg.MessageActionSuggestBirthday {
	t.Helper()
	for _, uc := range updates {
		unm, ok := uc.(*tg.UpdateNewMessage)
		if !ok {
			continue
		}
		svc, ok := unm.Message.(*tg.MessageService)
		if !ok {
			continue
		}
		if action, ok := svc.Action.(*tg.MessageActionSuggestBirthday); ok {
			return action
		}
	}
	t.Fatalf("no suggestBirthday service message in %#v", updates)
	return nil
}

func TestSuggestProfilePhotoServiceMessage(t *testing.T) {
	st := openTestStore(t)
	d := newSuggestDispatcher(t, st)
	alice := newTestUser(t, st, "SpA")
	bob := newTestUser(t, st, "SpB")
	addContactAs(t, d, alice, bob, "Bobby", "", "")
	if _, err := st.SendMessage(context.Background(), bob.ID, alice.ID, "hi", int(time.Now().Unix())); err != nil {
		t.Fatalf("seed message: %v", err)
	}

	savePart(t, d, testSession(alice.ID), 910001, contactPNG(t))
	out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.PhotosUploadContactProfilePhotoRequest{
		Suggest: true,
		UserID:  &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		File:    &tg.InputFile{ID: 910001, Parts: 1, Name: "s.png"},
	})
	if err != nil {
		t.Fatalf("suggest photo: %v", err)
	}
	res, ok := out.(*tg.PhotosPhoto)
	if !ok {
		t.Fatalf("suggest photo returned %T", out)
	}
	photo, ok := res.Photo.(*tg.Photo)
	if !ok {
		t.Fatalf("suggest photo result %#v", res.Photo)
	}

	out, err = callRPCAsErr(t, d, testSession(bob.ID), &tg.MessagesGetHistoryRequest{
		Peer: inputPeerOf(alice), Limit: 10,
	})
	if err != nil {
		t.Fatalf("bob getHistory: %v", err)
	}
	hist, ok := out.(*tg.MessagesMessagesSlice)
	if !ok {
		t.Fatalf("getHistory returned %T", out)
	}
	var found *tg.MessageActionSuggestProfilePhoto
	for _, mc := range hist.Messages {
		svc, ok := mc.(*tg.MessageService)
		if !ok {
			continue
		}
		if action, ok := svc.Action.(*tg.MessageActionSuggestProfilePhoto); ok {
			found = action
		}
	}
	if found == nil {
		t.Fatalf("bob history missing photo suggestion")
	}
	suggested, ok := found.Photo.(*tg.Photo)
	if !ok || suggested.ID != photo.ID {
		t.Fatalf("suggested photo = %#v, want %d", found.Photo, photo.ID)
	}

	full := fullUserOf(t, d, alice, bob)
	if _, ok := full.FullUser.GetPersonalPhoto(); ok {
		t.Fatalf("suggest created a personal photo override")
	}
}

func TestSuggestRequiresExchangedMessages(t *testing.T) {
	st := openTestStore(t)
	d := newSuggestDispatcher(t, st)
	alice := newTestUser(t, st, "EmA")
	bob := newTestUser(t, st, "EmB")
	ctx := context.Background()
	addContactAs(t, d, alice, bob, "Bobby", "", "")

	var rpcErr *tgerr.Error
	birthday := tg.Birthday{Day: 9, Month: 12}
	_, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.UsersSuggestBirthdayRequest{
		ID:       &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		Birthday: birthday,
	})
	if !errors.As(err, &rpcErr) || rpcErr.Message != "BAD_REQUEST" {
		t.Fatalf("empty-chat suggestBirthday err = %v", err)
	}

	savePart(t, d, testSession(alice.ID), 950001, contactPNG(t))
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.PhotosUploadContactProfilePhotoRequest{
		Suggest: true,
		UserID:  &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		File:    &tg.InputFile{ID: 950001, Parts: 1, Name: "s.png"},
	})
	if !errors.As(err, &rpcErr) || rpcErr.Message != "BAD_REQUEST" {
		t.Fatalf("empty-chat suggest photo err = %v", err)
	}

	var suggestions, msgs int
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM birthday_suggestions WHERE owner_id=? AND target_id=?`,
		alice.ID, bob.ID).Scan(&suggestions); err != nil {
		t.Fatalf("count birthday suggestions: %v", err)
	}
	if suggestions != 0 {
		t.Fatalf("birthday suggestion persisted in empty chat: %d", suggestions)
	}
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM messages WHERE (from_id=? AND to_id=?) OR (from_id=? AND to_id=?)`,
		alice.ID, bob.ID, bob.ID, alice.ID).Scan(&msgs); err != nil {
		t.Fatalf("count messages: %v", err)
	}
	if msgs != 0 {
		t.Fatalf("suggest wrote %d messages in empty chat", msgs)
	}

	if _, err := st.SendMessage(ctx, bob.ID, alice.ID, "hello", int(time.Now().Unix())); err != nil {
		t.Fatalf("seed message: %v", err)
	}
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.UsersSuggestBirthdayRequest{
		ID:       &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		Birthday: birthday,
	}); err != nil {
		t.Fatalf("suggestBirthday after message: %v", err)
	}
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.PhotosUploadContactProfilePhotoRequest{
		Suggest: true,
		UserID:  &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		File:    &tg.InputFile{ID: 950001, Parts: 1, Name: "s.png"},
	}); err != nil {
		t.Fatalf("suggest photo after message: %v", err)
	}
}

func TestGetBirthdaysWindow(t *testing.T) {
	st := openTestStore(t)
	d := newSuggestDispatcher(t, st)
	alice := newTestUser(t, st, "BdA")
	bob := newTestUser(t, st, "BdB")
	carol := newTestUser(t, st, "BdC")
	dave := newTestUser(t, st, "BdD")
	ctx := context.Background()

	addContactAs(t, d, alice, bob, "Bobby", "", "")
	addContactAs(t, d, alice, carol, "Carol", "", "")
	addContactAs(t, d, alice, dave, "Dave", "", "")
	addContactAs(t, d, bob, alice, "Alice", "", "")
	addContactAs(t, d, carol, alice, "Alice", "", "")

	now := time.Now()
	day, month := now.Day(), int(now.Month())
	far := now.AddDate(0, 0, 3)
	if err := st.UpdateUserBirthday(ctx, bob.ID, day, month, 1990); err != nil {
		t.Fatalf("set bob birthday: %v", err)
	}
	if err := st.UpdateUserBirthday(ctx, carol.ID, far.Day(), int(far.Month()), 0); err != nil {
		t.Fatalf("set carol birthday: %v", err)
	}

	birthdays := func() *tg.ContactsContactBirthdays {
		out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.ContactsGetBirthdaysRequest{})
		if err != nil {
			t.Fatalf("getBirthdays: %v", err)
		}
		res, ok := out.(*tg.ContactsContactBirthdays)
		if !ok {
			t.Fatalf("getBirthdays returned %T", out)
		}
		return res
	}

	res := birthdays()
	if len(res.Contacts) != 1 || res.Contacts[0].ContactID != bob.ID {
		t.Fatalf("birthdays = %#v, want only bob", res.Contacts)
	}
	b := res.Contacts[0].Birthday
	if b.Day != day || b.Month != month {
		t.Fatalf("birthday = %+v, want %d/%d", b, day, month)
	}
	if year, ok := b.GetYear(); !ok || year != 1990 {
		t.Fatalf("birthday year = %d found=%v", year, ok)
	}
	if peer := userInUsers(t, res.Users, bob.ID); peer.FirstName != "Bobby" {
		t.Fatalf("birthday user name %q", peer.FirstName)
	}

	setPrivacy(t, d, st, bob.ID, database.PrivacyKeyBirthday, database.PrivacyDisallowAll)
	d.invalidatePrivacy(bob.ID)
	if got := birthdays(); len(got.Contacts) != 0 {
		t.Fatalf("hidden birthday leaked: %#v", got.Contacts)
	}
	d.invalidatePrivacy(bob.ID)

	setPrivacy(t, d, st, bob.ID, database.PrivacyKeyBirthday, database.PrivacyAllowAll)
	d.invalidatePrivacy(bob.ID)
	if err := st.UpdateUserBirthday(ctx, carol.ID, day, month, 0); err != nil {
		t.Fatalf("set carol birthday: %v", err)
	}
	res = birthdays()
	if len(res.Contacts) != 2 {
		t.Fatalf("birthdays = %#v, want bob and carol", res.Contacts)
	}
	for _, c := range res.Contacts {
		if c.ContactID == carol.ID {
			if _, ok := c.Birthday.GetYear(); ok {
				t.Fatalf("yearless birthday got a year: %+v", c.Birthday)
			}
		}
	}
}

func TestBirthdayInWindowBoundaries(t *testing.T) {
	jan1 := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	if !birthdayInWindow(jan1, 12, 31) {
		t.Fatalf("yesterday birthday not matched")
	}
	if !birthdayInWindow(jan1, 1, 1) || !birthdayInWindow(jan1, 1, 2) {
		t.Fatalf("today/tomorrow birthday not matched")
	}
	if birthdayInWindow(jan1, 1, 3) || birthdayInWindow(jan1, 12, 30) {
		t.Fatalf("out-of-window birthday matched")
	}
	feb28 := time.Date(2026, 2, 28, 12, 0, 0, 0, time.UTC)
	if !birthdayInWindow(feb28, 2, 29) {
		t.Fatalf("Feb 29 not matched on a non-leap year's Feb 28")
	}
	leapDay := time.Date(2028, 2, 29, 12, 0, 0, 0, time.UTC)
	if !birthdayInWindow(leapDay, 2, 29) {
		t.Fatalf("Feb 29 not matched on a leap day")
	}
}

func TestAcceptSuggestedProfilePhoto(t *testing.T) {
	st := openTestStore(t)
	d := newSuggestDispatcher(t, st)
	alice := newTestUser(t, st, "AcA")
	bob := newTestUser(t, st, "AcB")
	carol := newTestUser(t, st, "AcC")
	ctx := context.Background()

	addContactAs(t, d, alice, bob, "Bobby", "", "")
	if _, err := st.SendMessage(ctx, alice.ID, bob.ID, "hi", int(time.Now().Unix())); err != nil {
		t.Fatalf("seed message: %v", err)
	}
	savePart(t, d, testSession(alice.ID), 920001, contactPNG(t))
	out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.PhotosUploadContactProfilePhotoRequest{
		Suggest: true,
		UserID:  &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		File:    &tg.InputFile{ID: 920001, Parts: 1, Name: "s.png"},
	})
	if err != nil {
		t.Fatalf("suggest photo: %v", err)
	}
	res, ok := out.(*tg.PhotosPhoto)
	if !ok {
		t.Fatalf("suggest returned %T", out)
	}
	suggested, ok := res.Photo.(*tg.Photo)
	if !ok {
		t.Fatalf("suggested photo = %#v", res.Photo)
	}
	sizes := map[string]bool{}
	for _, sc := range suggested.Sizes {
		if size, ok := sc.(*tg.PhotoSize); ok {
			sizes[size.Type] = true
		}
	}
	if !sizes["a"] || !sizes["c"] {
		t.Fatalf("suggested photo sizes = %v, want profile a/c", sizes)
	}
	before, err := st.GetLivePhoto(ctx, suggested.ID)
	if err != nil || before.OwnerID != alice.ID {
		t.Fatalf("suggested photo owner = %v (%v)", before, err)
	}

	out, err = callRPCAsErr(t, d, testSession(bob.ID), &tg.PhotosUpdateProfilePhotoRequest{
		ID: &tg.InputPhoto{ID: suggested.ID, AccessHash: suggested.AccessHash, FileReference: suggested.FileReference},
	})
	if err != nil {
		t.Fatalf("bob accept suggested photo: %v", err)
	}
	if _, ok := out.(*tg.PhotosPhoto); !ok {
		t.Fatalf("accept returned %T", out)
	}
	bobUser, err := st.GetUserByID(ctx, bob.ID)
	if err != nil || bobUser.ProfilePhotoID != suggested.ID {
		t.Fatalf("bob profile photo = %d (%v)", bobUser.ProfilePhotoID, err)
	}
	after, err := st.GetLivePhoto(ctx, suggested.ID)
	if err != nil || after.OwnerID != bob.ID {
		t.Fatalf("claimed photo owner = %v (%v)", after, err)
	}

	got, err := callRPCAsErr(t, d, testSession(carol.ID), &tg.UploadGetFileRequest{
		Location: &tg.InputPeerPhotoFileLocation{
			Peer:    &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash},
			PhotoID: suggested.ID,
			Big:     true,
		},
		Limit: 1 << 20,
	})
	if err != nil {
		t.Fatalf("carol download accepted avatar: %v", err)
	}
	if file, ok := got.(*tg.UploadFile); !ok || len(file.Bytes) == 0 {
		t.Fatalf("accepted avatar download = %#v", got)
	}
}

func TestDeleteContactClearsOverride(t *testing.T) {
	st := openTestStore(t)
	d := newSuggestDispatcher(t, st)
	alice := newTestUser(t, st, "DcA")
	bob := newTestUser(t, st, "DcB")
	ctx := context.Background()

	addContactAs(t, d, alice, bob, "Bobby", "", "")
	savePart(t, d, testSession(alice.ID), 930001, contactPNG(t))
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.PhotosUploadContactProfilePhotoRequest{
		UserID: &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		File:   &tg.InputFile{ID: 930001, Parts: 1, Name: "c.png"},
	}); err != nil {
		t.Fatalf("set contact photo: %v", err)
	}

	count := func() int {
		var n int
		if err := st.DB.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM contact_avatars WHERE owner_id=? AND target_id=?`, alice.ID, bob.ID).Scan(&n); err != nil {
			t.Fatalf("count overrides: %v", err)
		}
		return n
	}
	if count() != 1 {
		t.Fatalf("override rows = %d, want 1", count())
	}

	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.ContactsDeleteContactsRequest{
		ID: []tg.InputUserClass{&tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash}},
	}); err != nil {
		t.Fatalf("delete contact: %v", err)
	}
	if count() != 0 {
		t.Fatalf("override rows survived delete: %d", count())
	}
	if _, ok := fullUserOf(t, d, alice, bob).FullUser.GetPersonalPhoto(); ok {
		t.Fatalf("personal_photo survived delete")
	}
}

func TestDeleteOverridePhotoClearsRow(t *testing.T) {
	st := openTestStore(t)
	d := newSuggestDispatcher(t, st)
	alice := newTestUser(t, st, "DoA")
	bob := newTestUser(t, st, "DoB")
	ctx := context.Background()

	addContactAs(t, d, alice, bob, "Bobby", "", "")
	savePart(t, d, testSession(alice.ID), 940001, contactPNG(t))
	out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.PhotosUploadContactProfilePhotoRequest{
		UserID: &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		File:   &tg.InputFile{ID: 940001, Parts: 1, Name: "c.png"},
	})
	if err != nil {
		t.Fatalf("set contact photo: %v", err)
	}
	res, ok := out.(*tg.PhotosPhoto)
	if !ok {
		t.Fatalf("set contact photo returned %T", out)
	}
	photo, ok := res.Photo.(*tg.Photo)
	if !ok {
		t.Fatalf("set contact photo result %#v", res.Photo)
	}
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.PhotosDeletePhotosRequest{
		ID: []tg.InputPhotoClass{&tg.InputPhoto{
			ID: photo.ID, AccessHash: photo.AccessHash, FileReference: photo.FileReference,
		}},
	}); err != nil {
		t.Fatalf("delete override photo: %v", err)
	}
	var n int
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM contact_avatars WHERE owner_id=? AND target_id=?`, alice.ID, bob.ID).Scan(&n); err != nil {
		t.Fatalf("count overrides: %v", err)
	}
	if n != 0 {
		t.Fatalf("override row survived photo delete: %d", n)
	}
	if _, ok := fullUserOf(t, d, alice, bob).FullUser.GetPersonalPhoto(); ok {
		t.Fatalf("personal_photo survived photo delete")
	}
}

func TestClaimRejectsProfilePhoto(t *testing.T) {
	st := openTestStore(t)
	d := newSuggestDispatcher(t, st)
	alice := newTestUser(t, st, "CpA")
	bob := newTestUser(t, st, "CpB")

	addContactAs(t, d, alice, bob, "Bobby", "", "")
	if _, err := st.SendMessage(context.Background(), bob.ID, alice.ID, "hi", int(time.Now().Unix())); err != nil {
		t.Fatalf("seed message: %v", err)
	}
	savePart(t, d, testSession(alice.ID), 950001, contactPNG(t))
	out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.PhotosUploadContactProfilePhotoRequest{
		Suggest: true,
		UserID:  &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		File:    &tg.InputFile{ID: 950001, Parts: 1, Name: "s.png"},
	})
	if err != nil {
		t.Fatalf("suggest photo: %v", err)
	}
	suggested := out.(*tg.PhotosPhoto).Photo.(*tg.Photo)

	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.PhotosUpdateProfilePhotoRequest{
		ID: &tg.InputPhoto{ID: suggested.ID, AccessHash: suggested.AccessHash, FileReference: suggested.FileReference},
	}); err != nil {
		t.Fatalf("suggester uses photo as own avatar: %v", err)
	}

	_, err = callRPCAsErr(t, d, testSession(bob.ID), &tg.PhotosUpdateProfilePhotoRequest{
		ID: &tg.InputPhoto{ID: suggested.ID, AccessHash: suggested.AccessHash, FileReference: suggested.FileReference},
	})
	var rpcErr *tgerr.Error
	if !errors.As(err, &rpcErr) || rpcErr.Message != "PHOTO_ID_INVALID" {
		t.Fatalf("claim of profile photo err = %v", err)
	}
}

func TestBirthdayDefaultContactsOnly(t *testing.T) {
	st := openTestStore(t)
	d := newSuggestDispatcher(t, st)
	bob := newTestUser(t, st, "PrB")
	dave := newTestUser(t, st, "PrD")
	ctx := context.Background()

	if err := st.UpdateUserBirthday(ctx, bob.ID, 3, 5, 1990); err != nil {
		t.Fatalf("set bob birthday: %v", err)
	}
	if _, ok := fullUserOf(t, d, dave, bob).FullUser.GetBirthday(); ok {
		t.Fatalf("non-contact saw the birthday by default")
	}
	addContactAs(t, d, bob, dave, "Dave", "", "")
	if _, ok := fullUserOf(t, d, dave, bob).FullUser.GetBirthday(); !ok {
		t.Fatalf("contact did not see the birthday")
	}
}
