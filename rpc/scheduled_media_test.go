package rpc

import (
	"context"
	"testing"
	"time"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func TestScheduledMediaWhenOnline(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "OnlineA")
	bob := newTestUser(t, st, "OnlineB")
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM photos WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
	})

	fileID, parts := seedPhotoUpload(t, d, alice)
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(bob), RandomID: 801, ScheduleDate: scheduleUntilOnline,
		Media: &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: fileID, Parts: parts}},
	}); err != nil {
		t.Fatalf("schedule when online: %v", err)
	}
	var online bool
	var kind string
	if err := st.DB.QueryRow(
		`SELECT send_when_online, media_kind FROM scheduled_messages WHERE owner_id=? ORDER BY scheduled_id DESC LIMIT 1`,
		alice.ID).Scan(&online, &kind); err != nil {
		t.Fatalf("read scheduled row: %v", err)
	}
	if !online || kind != database.MediaKindPhoto {
		t.Fatalf("scheduled row: online=%v kind=%s", online, kind)
	}

	d.dispatchOnlineScheduledFor(bob.ID)

	deliveredKind, _, _, _ := messageMediaRow(t, st, alice.ID, bob.ID)
	if deliveredKind != database.MediaKindPhoto {
		t.Fatalf("delivered media kind %s", deliveredKind)
	}
	var state string
	if err := st.DB.QueryRow(`SELECT state FROM scheduled_messages WHERE owner_id=? ORDER BY scheduled_id DESC LIMIT 1`,
		alice.ID).Scan(&state); err != nil {
		t.Fatalf("read scheduled state: %v", err)
	}
	if state != database.ScheduledStateSent {
		t.Fatalf("scheduled state %s", state)
	}
}

func TestScheduledSilentMedia(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "SilentA")
	bob := newTestUser(t, st, "SilentB")
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM photos WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
	})

	fileID, parts := seedPhotoUpload(t, d, alice)
	date := int(time.Now().Unix()) + 3600
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(bob), RandomID: 811, ScheduleDate: date, Silent: true,
		Media: &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: fileID, Parts: parts}},
	}); err != nil {
		t.Fatalf("schedule silent: %v", err)
	}
	var silent bool
	if err := st.DB.QueryRow(`SELECT silent FROM scheduled_messages WHERE owner_id=? ORDER BY scheduled_id DESC LIMIT 1`,
		alice.ID).Scan(&silent); err != nil {
		t.Fatalf("read scheduled silent: %v", err)
	}
	if !silent {
		t.Fatal("scheduled media must keep silent flag")
	}

	var scheduledID int
	if err := st.DB.QueryRow(`SELECT scheduled_id FROM scheduled_messages WHERE owner_id=? ORDER BY scheduled_id DESC LIMIT 1`,
		alice.ID).Scan(&scheduledID); err != nil {
		t.Fatalf("read scheduled id: %v", err)
	}
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendScheduledMessagesRequest{
		Peer: inputPeerOf(bob), ID: []int{scheduledID},
	}); err != nil {
		t.Fatalf("send scheduled silent: %v", err)
	}
	var deliveredSilent bool
	if err := st.DB.QueryRow(`SELECT silent FROM messages WHERE from_id=? AND to_id=? ORDER BY id DESC LIMIT 1`,
		alice.ID, bob.ID).Scan(&deliveredSilent); err != nil {
		t.Fatalf("read delivered silent: %v", err)
	}
	if !deliveredSilent {
		t.Fatal("delivered media must keep silent flag")
	}
}

func TestScheduledAlbum(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "SchedAlbA")
	bob := newTestUser(t, st, "SchedAlbB")
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM photos WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
	})

	firstID, firstParts := seedPhotoUpload(t, d, alice)
	secondID, secondParts := seedPhotoUpload(t, d, alice)
	date := int(time.Now().Unix()) + 3600
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMultiMediaRequest{
		Peer: inputPeerOf(bob), ScheduleDate: date,
		MultiMedia: []tg.InputSingleMedia{
			{Media: &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: firstID, Parts: firstParts}}, RandomID: 821},
			{Media: &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: secondID, Parts: secondParts}}, RandomID: 822},
		},
	}); err != nil {
		t.Fatalf("schedule album: %v", err)
	}
	rows, err := st.DB.Query(`SELECT scheduled_id, grouped_id FROM scheduled_messages WHERE owner_id=? ORDER BY scheduled_id`, alice.ID)
	if err != nil {
		t.Fatalf("read scheduled album: %v", err)
	}
	var ids []int
	var grouped int64
	for rows.Next() {
		var id int
		var gid int64
		if err := rows.Scan(&id, &gid); err != nil {
			rows.Close()
			t.Fatalf("scan scheduled album: %v", err)
		}
		ids = append(ids, id)
		if grouped == 0 {
			grouped = gid
		} else if grouped != gid {
			rows.Close()
			t.Fatalf("scheduled grouped ids differ: %d %d", grouped, gid)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate scheduled album: %v", err)
	}
	if len(ids) != 2 || grouped == 0 {
		t.Fatalf("scheduled album rows: %v grouped=%d", ids, grouped)
	}

	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendScheduledMessagesRequest{
		Peer: inputPeerOf(bob), ID: ids,
	}); err != nil {
		t.Fatalf("deliver album: %v", err)
	}
	var deliveredGrouped int64
	if err := st.DB.QueryRow(`SELECT grouped_id FROM messages WHERE from_id=? AND to_id=? ORDER BY id DESC LIMIT 1`,
		alice.ID, bob.ID).Scan(&deliveredGrouped); err != nil {
		t.Fatalf("read delivered grouped: %v", err)
	}
	if deliveredGrouped != grouped {
		t.Fatalf("delivered grouped %d != %d", deliveredGrouped, grouped)
	}
}

func TestAlbumRetryReusesGroup(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "RetryA")
	bob := newTestUser(t, st, "RetryB")
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM photos WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM album_group_reservations WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
	})

	firstID, firstParts := seedPhotoUpload(t, d, alice)
	secondID, secondParts := seedPhotoUpload(t, d, alice)
	request := &tg.MessagesSendMultiMediaRequest{
		Peer: inputPeerOf(bob),
		MultiMedia: []tg.InputSingleMedia{
			{Media: &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: firstID, Parts: firstParts}}, RandomID: 831},
			{Media: &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: secondID, Parts: secondParts}}, RandomID: 832},
		},
	}
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), request); err != nil {
		t.Fatalf("first album send: %v", err)
	}
	var grouped int64
	if err := st.DB.QueryRow(`SELECT grouped_id FROM messages WHERE from_id=? AND to_id=? ORDER BY id DESC LIMIT 1`,
		alice.ID, bob.ID).Scan(&grouped); err != nil {
		t.Fatalf("read grouped: %v", err)
	}
	before := countMessages(t, st, alice.ID, bob.ID)

	if _, err := callRPCAsErr(t, d, testSession(alice.ID), request); err != nil {
		t.Fatalf("album retry: %v", err)
	}
	if after := countMessages(t, st, alice.ID, bob.ID); after != before {
		t.Fatalf("retry created messages: %d -> %d", before, after)
	}
	var retriedGrouped int64
	if err := st.DB.QueryRow(`SELECT grouped_id FROM messages WHERE from_id=? AND to_id=? ORDER BY id DESC LIMIT 1`,
		alice.ID, bob.ID).Scan(&retriedGrouped); err != nil {
		t.Fatalf("read retried grouped: %v", err)
	}
	if retriedGrouped != grouped {
		t.Fatalf("retry changed group: %d -> %d", grouped, retriedGrouped)
	}
}

func TestMediaMetricsCounters(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "MetricA")
	bob := newTestUser(t, st, "MetricB")
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM photos WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM files WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
	})

	beforePhotos := mediaStats.photosCreated.Load()
	beforeAlbums := mediaStats.albumsSent.Load()
	beforeBytes := mediaStats.uploadBytes.Load()

	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.UploadSaveFilePartRequest{
		FileID: 990001, FilePart: 0, Bytes: []byte("counter-bytes"),
	}); err != nil {
		t.Fatalf("saveFilePart: %v", err)
	}
	if mediaStats.uploadBytes.Load() != beforeBytes+int64(len("counter-bytes")) {
		t.Fatalf("uploadBytes counter: %d -> %d", beforeBytes, mediaStats.uploadBytes.Load())
	}

	fileID, parts := seedPhotoUpload(t, d, alice)
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(bob), RandomID: 841,
		Media: &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: fileID, Parts: parts}},
	}); err != nil {
		t.Fatalf("send photo: %v", err)
	}
	if mediaStats.photosCreated.Load() <= beforePhotos {
		t.Fatal("photosCreated counter did not move")
	}

	firstID, firstParts := seedPhotoUpload(t, d, alice)
	secondID, secondParts := seedPhotoUpload(t, d, alice)
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMultiMediaRequest{
		Peer: inputPeerOf(bob),
		MultiMedia: []tg.InputSingleMedia{
			{Media: &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: firstID, Parts: firstParts}}, RandomID: 851},
			{Media: &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: secondID, Parts: secondParts}}, RandomID: 852},
		},
	}); err != nil {
		t.Fatalf("send album: %v", err)
	}
	if mediaStats.albumsSent.Load() <= beforeAlbums {
		t.Fatal("albumsSent counter did not move")
	}
}

func TestScheduledMessageKeepsEntities(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "SchedEntA")
	bob := newTestUser(t, st, "SchedEntB")

	date := int(time.Now().Unix()) + 3600
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: inputPeerOf(bob), Message: "bold text", RandomID: 861, ScheduleDate: date,
		Entities: []tg.MessageEntityClass{&tg.MessageEntityBold{Offset: 0, Length: 4}},
	}); err != nil {
		t.Fatalf("schedule with entities: %v", err)
	}
	var scheduledID int
	if err := st.DB.QueryRow(`SELECT scheduled_id FROM scheduled_messages WHERE owner_id=? ORDER BY scheduled_id DESC LIMIT 1`,
		alice.ID).Scan(&scheduledID); err != nil {
		t.Fatalf("read scheduled id: %v", err)
	}
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendScheduledMessagesRequest{
		Peer: inputPeerOf(bob), ID: []int{scheduledID},
	}); err != nil {
		t.Fatalf("send scheduled: %v", err)
	}
	var blob []byte
	if err := st.DB.QueryRow(`SELECT entities FROM messages WHERE from_id=? AND to_id=? ORDER BY id DESC LIMIT 1`,
		alice.ID, bob.ID).Scan(&blob); err != nil {
		t.Fatalf("read delivered entities: %v", err)
	}
	ents := decodeMessageEntities(blob)
	if len(ents) != 1 {
		t.Fatalf("delivered entities = %#v", ents)
	}
	bold, ok := ents[0].(*tg.MessageEntityBold)
	if !ok || bold.Offset != 0 || bold.Length != 4 {
		t.Fatalf("delivered entity = %#v", ents[0])
	}
}
