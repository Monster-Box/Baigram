package rpc

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func seedPhotoUpload(t *testing.T, d *Dispatcher, owner *database.User) (int64, int) {
	t.Helper()
	ms, err := d.mediaStore()
	if err != nil {
		t.Fatalf("media store: %v", err)
	}
	fileID := time.Now().UnixNano() & 0x3fffffffffffffff
	parts := seedUploadParts(t, ms, owner.ID, fileID, testPNG(t, 640, 480), 1<<20)
	return fileID, parts
}

func updatesMessages(t *testing.T, out layerx.Out) []*tg.Message {
	t.Helper()
	updates, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("expected *tg.Updates, got %T", out)
	}
	var messages []*tg.Message
	for _, update := range updates.Updates {
		switch v := update.(type) {
		case *tg.UpdateNewMessage:
			if msg, ok := v.Message.(*tg.Message); ok {
				messages = append(messages, msg)
			}
		case *tg.UpdateNewScheduledMessage:
			if msg, ok := v.Message.(*tg.Message); ok {
				messages = append(messages, msg)
			}
		}
	}
	return messages
}

func messageMediaRow(t *testing.T, st *database.Store, from, to int64) (string, int64, int, int64) {
	t.Helper()
	var kind string
	var id int64
	var flags int
	var grouped int64
	if err := st.DB.QueryRow(
		`SELECT media_kind, media_id, media_flags, grouped_id FROM messages WHERE from_id=? AND to_id=? ORDER BY id DESC LIMIT 1`,
		from, to).Scan(&kind, &id, &flags, &grouped); err != nil {
		t.Fatalf("read message media: %v", err)
	}
	return kind, id, flags, grouped
}

func TestSendMediaPhoto(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "SendA")
	bob := newTestUser(t, st, "SendB")
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM photos WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM documents WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
	})

	fileID, parts := seedPhotoUpload(t, d, alice)
	out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer:     inputPeerOf(bob),
		Media:    &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: fileID, Parts: parts}, Spoiler: true},
		Message:  "look",
		RandomID: 101,
	})
	if err != nil {
		t.Fatalf("sendMedia: %v", err)
	}
	msgs := updatesMessages(t, out)
	if len(msgs) != 1 {
		t.Fatalf("expected one message, got %d", len(msgs))
	}
	media, ok := msgs[0].Media.(*tg.MessageMediaPhoto)
	if !ok {
		t.Fatalf("media type %T", msgs[0].Media)
	}
	if !media.Spoiler {
		t.Fatal("spoiler flag not set")
	}
	if _, ok := media.Photo.(*tg.Photo); !ok {
		t.Fatalf("photo type %T", media.Photo)
	}

	kind, id, flags, _ := messageMediaRow(t, st, alice.ID, bob.ID)
	if kind != database.MediaKindPhoto || id == 0 || flags&database.MediaFlagSpoiler == 0 {
		t.Fatalf("stored media: kind=%s id=%d flags=%d", kind, id, flags)
	}

	hist, err := callRPCAsErr(t, d, testSession(bob.ID), &tg.MessagesGetHistoryRequest{
		Peer: inputPeerOf(alice), Limit: 10,
	})
	if err != nil {
		t.Fatalf("getHistory: %v", err)
	}
	history := searchMessages(t, hist)
	if len(history) != 1 {
		t.Fatalf("history: %#v", hist)
	}
	received, ok := history[0].(*tg.Message)
	if !ok || received.Media == nil {
		t.Fatalf("history message media missing: %#v", history[0])
	}
}

func TestSendMediaDocumentFlags(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "DocFlagA")
	bob := newTestUser(t, st, "DocFlagB")
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM documents WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
	})

	ms, err := d.mediaStore()
	if err != nil {
		t.Fatalf("media store: %v", err)
	}
	fileID := time.Now().UnixNano() & 0x3fffffffffffffff
	parts := seedUploadParts(t, ms, alice.ID, fileID, []byte("round-video-bytes"), 1<<20)

	out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(bob),
		Media: &tg.InputMediaUploadedDocument{
			File:      &tg.InputFile{ID: fileID, Parts: parts},
			MimeType:  "video/mp4",
			ForceFile: true,
			Spoiler:   true,
			Attributes: []tg.DocumentAttributeClass{
				&tg.DocumentAttributeVideo{RoundMessage: true, W: 240, H: 240, Duration: 3},
			},
		},
		RandomID: 202,
	})
	if err != nil {
		t.Fatalf("sendMedia document: %v", err)
	}
	msgs := updatesMessages(t, out)
	if len(msgs) != 1 {
		t.Fatalf("expected one message, got %d", len(msgs))
	}
	media, ok := msgs[0].Media.(*tg.MessageMediaDocument)
	if !ok {
		t.Fatalf("media type %T", msgs[0].Media)
	}
	if !media.Round || !media.Video || !media.Spoiler {
		t.Fatalf("document flags: round=%v video=%v spoiler=%v", media.Round, media.Video, media.Spoiler)
	}
	_, _, flags, _ := messageMediaRow(t, st, alice.ID, bob.ID)
	want := database.MediaFlagRound | database.MediaFlagVideo | database.MediaFlagSpoiler | database.MediaFlagForceFile
	if flags&want != want {
		t.Fatalf("stored flags %d missing %d", flags, want)
	}
}

func TestSendMultiMediaAlbum(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "AlbumA")
	bob := newTestUser(t, st, "AlbumB")
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM photos WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
	})

	firstID, firstParts := seedPhotoUpload(t, d, alice)
	secondID, secondParts := seedPhotoUpload(t, d, alice)
	out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMultiMediaRequest{
		Peer: inputPeerOf(bob),
		MultiMedia: []tg.InputSingleMedia{
			{Media: &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: firstID, Parts: firstParts}}, RandomID: 301},
			{Media: &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: secondID, Parts: secondParts}}, RandomID: 302},
		},
	})
	if err != nil {
		t.Fatalf("sendMultiMedia: %v", err)
	}
	msgs := updatesMessages(t, out)
	if len(msgs) != 2 {
		t.Fatalf("expected two messages, got %d", len(msgs))
	}
	if msgs[0].GroupedID == 0 || msgs[0].GroupedID != msgs[1].GroupedID {
		t.Fatalf("grouped ids: %d %d", msgs[0].GroupedID, msgs[1].GroupedID)
	}
	var grouped int64
	if err := st.DB.QueryRow(`SELECT grouped_id FROM messages WHERE from_id=? AND to_id=? ORDER BY id DESC LIMIT 1`,
		alice.ID, bob.ID).Scan(&grouped); err != nil {
		t.Fatalf("read grouped id: %v", err)
	}
	if grouped != msgs[0].GroupedID {
		t.Fatalf("stored grouped id %d != %d", grouped, msgs[0].GroupedID)
	}

	tooMany := make([]tg.InputSingleMedia, 11)
	for i := range tooMany {
		tooMany[i] = tg.InputSingleMedia{Media: &tg.InputMediaEmpty{}, RandomID: int64(400 + i)}
	}
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMultiMediaRequest{
		Peer: inputPeerOf(bob), MultiMedia: tooMany,
	}); err == nil {
		t.Fatal("eleven items must fail")
	} else {
		requireRPCError(t, err, "MULTI_MEDIA_TOO_LONG")
	}

	dup := []tg.InputSingleMedia{
		{Media: &tg.InputMediaEmpty{}, RandomID: 500},
		{Media: &tg.InputMediaEmpty{}, RandomID: 500},
	}
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMultiMediaRequest{
		Peer: inputPeerOf(bob), MultiMedia: dup,
	}); err == nil {
		t.Fatal("duplicate random ids must fail")
	} else {
		requireRPCError(t, err, "RANDOM_ID_DUPLICATE")
	}
}

func TestSendMediaErrors(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "ErrA")
	time.Sleep(time.Millisecond)
	bob := newTestUser(t, st, "ErrB")
	time.Sleep(time.Millisecond)
	carol := newTestUser(t, st, "ErrC")
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM photos WHERE owner_id IN (?,?,?)`, alice.ID, bob.ID, carol.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id IN (?,?,?)`, alice.ID, bob.ID, carol.ID)
	})

	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(bob), Media: &tg.InputMediaEmpty{}, Message: "x", RandomID: 0,
	}); err == nil {
		t.Fatal("empty random id must fail")
	} else {
		requireRPCError(t, err, "RANDOM_ID_EMPTY")
	}

	fileID, parts := seedPhotoUpload(t, d, alice)
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(bob), Message: strings.Repeat("a", maxMessageChars+1), RandomID: 601,
		Media: &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: fileID, Parts: parts}},
	}); err == nil {
		t.Fatal("long caption must fail")
	} else {
		requireRPCError(t, err, "MEDIA_CAPTION_TOO_LONG")
	}

	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(bob), RandomID: 602,
		Media: &tg.InputMediaDice{Emoticon: "invalid"},
	}); err == nil {
		t.Fatal("invalid dice emoticon must fail")
	} else {
		requireRPCError(t, err, "MEDIA_INVALID")
	}

	fileID2, parts2 := seedPhotoUpload(t, d, alice)
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(carol), RandomID: 603,
		Media: &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: fileID2, Parts: parts2}},
	}); err != nil {
		t.Fatalf("alice sends photo to carol: %v", err)
	}
	var photoID, accessHash int64
	var fileRef []byte
	if err := st.DB.QueryRow(`SELECT id, access_hash, file_reference FROM photos WHERE owner_id=? ORDER BY id DESC LIMIT 1`,
		alice.ID).Scan(&photoID, &accessHash, &fileRef); err != nil {
		t.Fatalf("read photo: %v", err)
	}
	ref := &tg.InputMediaPhoto{ID: &tg.InputPhoto{ID: photoID, AccessHash: accessHash, FileReference: fileRef}}
	if _, err := callRPCAsErr(t, d, testSession(bob.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(alice), RandomID: 604, Media: ref,
	}); err == nil {
		t.Fatal("stranger referencing a message photo must fail")
	} else {
		requireRPCError(t, err, "PHOTO_INVALID")
	}
	if _, err := callRPCAsErr(t, d, testSession(carol.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(alice), RandomID: 605, Media: ref,
	}); err != nil {
		t.Fatalf("recipient referencing the photo: %v", err)
	}
}

func TestSendScheduledMedia(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "SchedA")
	bob := newTestUser(t, st, "SchedB")
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM photos WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
	})

	fileID, parts := seedPhotoUpload(t, d, alice)
	date := int(time.Now().Unix()) + 3600
	out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(bob), RandomID: 701, ScheduleDate: date,
		Media: &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: fileID, Parts: parts}},
	})
	if err != nil {
		t.Fatalf("scheduled sendMedia: %v", err)
	}
	msgs := updatesMessages(t, out)
	if len(msgs) != 1 || msgs[0].Media == nil {
		t.Fatalf("scheduled message media missing: %#v", msgs)
	}

	var kind string
	var mediaID int64
	if err := st.DB.QueryRow(`SELECT media_kind, media_id FROM scheduled_messages WHERE owner_id=? ORDER BY scheduled_id DESC LIMIT 1`,
		alice.ID).Scan(&kind, &mediaID); err != nil {
		t.Fatalf("read scheduled media: %v", err)
	}
	if kind != database.MediaKindPhoto || mediaID == 0 {
		t.Fatalf("scheduled media: %s %d", kind, mediaID)
	}

	hist, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesGetScheduledHistoryRequest{Peer: inputPeerOf(bob)})
	if err != nil {
		t.Fatalf("getScheduledHistory: %v", err)
	}
	scheduledList, ok := hist.(*tg.MessagesMessages)
	if !ok || len(scheduledList.Messages) != 1 {
		t.Fatalf("scheduled history: %#v", hist)
	}
	scheduledMsg, _ := scheduledList.Messages[0].(*tg.Message)
	if scheduledMsg == nil || scheduledMsg.Media == nil {
		t.Fatalf("scheduled history media missing: %#v", scheduledList.Messages[0])
	}

	sent, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendScheduledMessagesRequest{
		Peer: inputPeerOf(bob), ID: []int{scheduledMsg.ID},
	})
	if err != nil {
		t.Fatalf("sendScheduledMessages: %v", err)
	}
	delivered := updatesMessages(t, sent)
	if len(delivered) != 1 || delivered[0].Media == nil {
		t.Fatalf("delivered media missing: %#v", delivered)
	}
	kind, _, _, _ = messageMediaRow(t, st, alice.ID, bob.ID)
	if kind != database.MediaKindPhoto {
		t.Fatalf("delivered media kind %s", kind)
	}
}

func TestUploadMedia(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "UpA")
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM photos WHERE owner_id=?`, alice.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM documents WHERE owner_id=?`, alice.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id=?`, alice.ID)
	})

	fileID, parts := seedPhotoUpload(t, d, alice)
	out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesUploadMediaRequest{
		Peer:  &tg.InputPeerEmpty{},
		Media: &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: fileID, Parts: parts}},
	})
	if err != nil {
		t.Fatalf("uploadMedia photo: %v", err)
	}
	if _, ok := out.(*tg.MessageMediaPhoto); !ok {
		t.Fatalf("uploadMedia photo returned %T", out)
	}

	ms, err := d.mediaStore()
	if err != nil {
		t.Fatalf("media store: %v", err)
	}
	docFileID := time.Now().UnixNano() & 0x3fffffffffffffff
	docParts := seedUploadParts(t, ms, alice.ID, docFileID, []byte("file-bytes"), 1<<20)
	out, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesUploadMediaRequest{
		Peer: &tg.InputPeerEmpty{},
		Media: &tg.InputMediaUploadedDocument{
			File:     &tg.InputFile{ID: docFileID, Parts: docParts},
			MimeType: "application/octet-stream",
			Attributes: []tg.DocumentAttributeClass{
				&tg.DocumentAttributeFilename{FileName: "a.bin"},
			},
		},
	})
	if err != nil {
		t.Fatalf("uploadMedia document: %v", err)
	}
	if _, ok := out.(*tg.MessageMediaDocument); !ok {
		t.Fatalf("uploadMedia document returned %T", out)
	}
}

func TestSendMediaRequiresAuth(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	if _, err := callRPCAsErr(t, d, testSession(0), &tg.MessagesSendMediaRequest{
		Peer: &tg.InputPeerSelf{}, Media: &tg.InputMediaEmpty{}, RandomID: 1,
	}); err == nil {
		t.Fatal("unauthenticated sendMedia must fail")
	} else {
		requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")
	}
}

func TestDiceSpec(t *testing.T) {
	cases := map[string]int64{
		"\U0001f3b2":   6,
		"\U0001f3af":   6,
		"\U0001f3b3":   6,
		"\u26bd\ufe0f": 5,
		"\U0001f3c0":   5,
		"\U0001f3b0":   64,
		"invalid":      0,
	}
	for input, want := range cases {
		got, max := diceSpec(input)
		if max != want || (want != 0 && got != strings.ReplaceAll(input, "\ufe0f", "")) {
			t.Errorf("diceSpec(%q) = %q, %d; want max %d", input, got, max, want)
		}
	}
}

func TestSendMediaDice(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "DiceA")
	bob := newTestUser(t, st, "DiceB")
	req := &tg.MessagesSendMediaRequest{Peer: inputPeerOf(bob), Media: &tg.InputMediaDice{Emoticon: "\u26bd\ufe0f"}, RandomID: 1001}
	out, err := callRPCAsErr(t, d, testSession(alice.ID), req)
	if err != nil {
		t.Fatal(err)
	}
	msgs := updatesMessages(t, out)
	if len(msgs) != 1 {
		t.Fatalf("expected one message, got %d", len(msgs))
	}
	dice, ok := msgs[0].Media.(*tg.MessageMediaDice)
	if !ok || dice.Emoticon != "\u26bd" || dice.Value < 1 || dice.Value > 5 {
		t.Fatalf("unexpected dice media: %#v", msgs[0].Media)
	}
	kind, id, _, _ := messageMediaRow(t, st, alice.ID, bob.ID)
	if kind != database.MediaKindDice || id == 0 {
		t.Fatalf("stored media: kind=%q id=%d", kind, id)
	}
	saved, err := loadDiceMedia(context.Background(), st, id)
	if err != nil {
		t.Fatal(err)
	}
	if saved.Emoticon != dice.Emoticon || saved.Value != dice.Value {
		t.Fatalf("saved dice differs: got %#v, want %#v", saved, dice)
	}
	_, err = callRPCAsErr(t, d, testSession(alice.ID), req)
	if err != nil {
		t.Fatal(err)
	}
	_, retryID, _, _ := messageMediaRow(t, st, alice.ID, bob.ID)
	if retryID != id {
		t.Fatalf("retry changed dice media: got %d, want %d", retryID, id)

	}
}
func TestSendScheduledDice(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "SchedDiceA")
	bob := newTestUser(t, st, "SchedDiceB")
	ctx := context.Background()
	var diceIDs []int64
	t.Cleanup(func() {
		for _, id := range diceIDs {
			_, _ = st.DB.ExecContext(ctx, `DELETE FROM dice_media WHERE id=?`, id)
		}
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=? OR to_id=?`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM scheduled_messages WHERE owner_id=?`, alice.ID)
	})
	for i, tc := range []struct {
		name       string
		date       int
		sendOnline bool
	}{
		{name: "at_date", date: int(time.Now().Unix()) + 3600},
		{name: "when_online", date: scheduleUntilOnline, sendOnline: true},
	} {
		if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
			Peer: inputPeerOf(bob), RandomID: int64(1002 + i), ScheduleDate: tc.date,
			Media: &tg.InputMediaDice{Emoticon: "\U0001f3af"},
		}); err != nil {
			t.Fatalf("%s schedule dice: %v", tc.name, err)
		}
		var online bool
		var kind string
		var mediaID int64
		if err := st.DB.QueryRow(
			`SELECT send_when_online, media_kind, media_id FROM scheduled_messages WHERE owner_id=? ORDER BY scheduled_id DESC LIMIT 1`,
			alice.ID).Scan(&online, &kind, &mediaID); err != nil {
			t.Fatalf("%s read scheduled row: %v", tc.name, err)
		}
		if online != tc.sendOnline || kind != database.MediaKindDice {
			t.Fatalf("%s scheduled row: online=%v kind=%s", tc.name, online, kind)
		}
		diceIDs = append(diceIDs, mediaID)
		placeholder, err := loadDiceMedia(ctx, st, mediaID)
		if err != nil {
			t.Fatalf("%s load placeholder: %v", tc.name, err)
		}
		if placeholder.Value != 0 {
			t.Fatalf("%s scheduled dice already rolled: %+v", tc.name, placeholder)
		}
	}

	// A scheduled album containing dice is stored unrolled as well.
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMultiMediaRequest{
		Peer: inputPeerOf(bob), ScheduleDate: int(time.Now().Unix()) + 3600,
		MultiMedia: []tg.InputSingleMedia{
			{RandomID: 1103, Media: &tg.InputMediaDice{Emoticon: "\U0001f3b2"}},
			{RandomID: 1104, Media: &tg.InputMediaDice{Emoticon: "\U0001f3b0"}},
		},
	}); err != nil {
		t.Fatalf("schedule dice album: %v", err)
	}
	rows, err := st.DB.Query(`SELECT media_id FROM scheduled_messages WHERE owner_id=? AND grouped_id<>0 ORDER BY scheduled_id`, alice.ID)
	if err != nil {
		t.Fatalf("read scheduled album: %v", err)
	}
	albumCount := 0
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		diceIDs = append(diceIDs, id)
		albumCount++
		if placeholder, err := loadDiceMedia(ctx, st, id); err != nil || placeholder.Value != 0 {
			rows.Close()
			t.Fatalf("album placeholder = %+v, %v", placeholder, err)
		}
	}
	rows.Close()
	if albumCount != 2 {
		t.Fatalf("scheduled album rows = %d, want 2", albumCount)
	}

	// Authentication is still enforced before any scheduled dice work.
	empty := newEmojiTestDispatcher()
	empty.SetStore(&database.Store{})
	_, err = callRPCAsErr(t, empty, testSession(0), &tg.MessagesSendMediaRequest{
		Peer: &tg.InputPeerSelf{}, RandomID: 1, ScheduleDate: scheduleUntilOnline,
		Media: &tg.InputMediaDice{Emoticon: "\U0001f3b2"},
	})
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")
}
