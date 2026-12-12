package rpc

import (
	"context"
	"testing"
	"time"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func TestReplyRetryAfterSourceDeleted(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")
	source, err := st.SendMessage(ctx, carol.ID, alice.ID, "secret source", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("send source: %v", err)
	}

	randomID := nextReplyRandom()
	reply := &tg.InputReplyToMessage{ReplyToMsgID: int(source.ID), ReplyToPeerID: peerOf(carol)}
	req := &tg.MessagesSendMessageRequest{
		Peer: peerOf(bob), Message: "answer", RandomID: randomID, ReplyTo: reply,
	}
	first := sentMessageFromUpdates(t, replyRPC(t, d, testSession(alice.ID), req))

	if _, err := st.DB.ExecContext(ctx, `DELETE FROM messages WHERE id=?`, source.ID); err != nil {
		t.Fatalf("delete source: %v", err)
	}

	replayed := sentMessageFromUpdates(t, replyRPC(t, d, testSession(alice.ID), req))
	if replayed.ID != first.ID {
		t.Fatalf("replayed message id %d, want %d", replayed.ID, first.ID)
	}
	if n := countMessages(t, st, alice.ID, bob.ID); n != 1 {
		t.Fatalf("replay stored %d messages", n)
	}

	_, err = replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: peerOf(bob), Message: "answer", RandomID: nextReplyRandom(), ReplyTo: reply,
	})
	requireRPCError(t, err, "REPLY_MESSAGE_ID_INVALID")
}

func TestScheduledReplyRetryAfterSourceDeleted(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")
	source, err := st.SendMessage(ctx, carol.ID, alice.ID, "scheduled source", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("send source: %v", err)
	}

	date := int(time.Now().Unix()) + 3600
	reply := &tg.InputReplyToMessage{ReplyToMsgID: int(source.ID), ReplyToPeerID: peerOf(carol)}
	req := &tg.MessagesSendMessageRequest{
		Peer: peerOf(bob), Message: "later", RandomID: nextReplyRandom(), ScheduleDate: date, ReplyTo: reply,
	}
	first := scheduledFromUpdates(t, replyRPC(t, d, testSession(alice.ID), req).(*tg.Updates))

	if _, err := st.DB.ExecContext(ctx, `DELETE FROM messages WHERE id=?`, source.ID); err != nil {
		t.Fatalf("delete source: %v", err)
	}

	again := scheduledFromUpdates(t, replyRPC(t, d, testSession(alice.ID), req).(*tg.Updates))
	if again.ID != first.ID {
		t.Fatalf("replayed scheduled id %d, want %d", again.ID, first.ID)
	}
	var count int
	if err := st.DB.QueryRow(`SELECT COUNT(*) FROM scheduled_messages WHERE owner_id=? AND peer_id=?`,
		alice.ID, bob.ID).Scan(&count); err != nil {
		t.Fatalf("count scheduled: %v", err)
	}
	if count != 1 {
		t.Fatalf("replay stored %d scheduled rows", count)
	}
}

func TestSendMediaReplyRetryAfterSourceDeleted(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM photos WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
	})

	source, err := st.SendMessage(ctx, carol.ID, alice.ID, "media source", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("send source: %v", err)
	}
	fileID, parts := seedPhotoUpload(t, d, alice)
	reply := &tg.InputReplyToMessage{ReplyToMsgID: int(source.ID), ReplyToPeerID: peerOf(carol)}
	req := &tg.MessagesSendMediaRequest{
		Peer:     peerOf(bob),
		Media:    &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: fileID, Parts: parts}},
		Message:  "look",
		RandomID: nextReplyRandom(),
		ReplyTo:  reply,
	}
	first := updatesMessages(t, replyRPC(t, d, testSession(alice.ID), req))
	if len(first) != 1 {
		t.Fatalf("sendMedia returned %d messages", len(first))
	}

	if _, err := st.DB.ExecContext(ctx, `DELETE FROM messages WHERE id=?`, source.ID); err != nil {
		t.Fatalf("delete source: %v", err)
	}

	again := updatesMessages(t, replyRPC(t, d, testSession(alice.ID), req))
	if len(again) != 1 || again[0].ID != first[0].ID {
		t.Fatalf("replayed media message %+v, want id %d", again, first[0].ID)
	}
	if n := countMessages(t, st, alice.ID, bob.ID); n != 1 {
		t.Fatalf("replay stored %d messages", n)
	}
}

func TestAlbumReplyRetryAfterSourceDeleted(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM photos WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
	})

	source, err := st.SendMessage(ctx, carol.ID, alice.ID, "album source", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("send source: %v", err)
	}
	firstFile, firstParts := seedPhotoUpload(t, d, alice)
	secondFile, secondParts := seedPhotoUpload(t, d, alice)
	reply := &tg.InputReplyToMessage{ReplyToMsgID: int(source.ID), ReplyToPeerID: peerOf(carol)}
	req := &tg.MessagesSendMultiMediaRequest{
		Peer: peerOf(bob),
		MultiMedia: []tg.InputSingleMedia{
			{Media: &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: firstFile, Parts: firstParts}}, Message: "one", RandomID: nextReplyRandom()},
			{Media: &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: secondFile, Parts: secondParts}}, Message: "two", RandomID: nextReplyRandom()},
		},
		ReplyTo: reply,
	}
	first := updatesMessages(t, replyRPC(t, d, testSession(alice.ID), req))
	if len(first) != 2 {
		t.Fatalf("album sent %d messages", len(first))
	}

	if _, err := st.DB.ExecContext(ctx, `DELETE FROM messages WHERE id=?`, source.ID); err != nil {
		t.Fatalf("delete source: %v", err)
	}

	again := updatesMessages(t, replyRPC(t, d, testSession(alice.ID), req))
	if len(again) != 2 {
		t.Fatalf("album replay returned %d messages", len(again))
	}
	if again[0].ID != first[0].ID || again[1].ID != first[1].ID {
		t.Fatalf("album replay ids %d,%d want %d,%d", again[0].ID, again[1].ID, first[0].ID, first[1].ID)
	}
	if n := countMessages(t, st, alice.ID, bob.ID); n != 2 {
		t.Fatalf("album replay stored %d messages", n)
	}
}

func TestUnknownReplyConstructor(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")

	_, err := replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: peerOf(bob), Message: "x", RandomID: nextReplyRandom(),
		ReplyTo: &tg.InputReplyToEphemeralMessage{ID: 7},
	})
	requireRPCError(t, err, "REPLY_TO_INVALID")
}

func TestReplayScopedToSender(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")
	randomID := nextReplyRandom()

	send := func(from *database.User, text string) *tg.Message {
		t.Helper()
		return sentMessageFromUpdates(t, replyRPC(t, d, testSession(from.ID), &tg.MessagesSendMessageRequest{
			Peer: peerOf(carol), Message: text, RandomID: randomID,
		}))
	}
	first := send(alice, "alice")
	second := send(bob, "bob")
	if first.ID == second.ID {
		t.Fatalf("bob received alice's message id %d", first.ID)
	}
	if n := countMessages(t, st, alice.ID, carol.ID); n != 1 {
		t.Fatalf("alice stored %d messages", n)
	}
	if n := countMessages(t, st, bob.ID, carol.ID); n != 1 {
		t.Fatalf("bob stored %d messages", n)
	}
}

func TestReplayRejectsDifferentReply(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	first, err := st.SendMessage(ctx, bob.ID, alice.ID, "first", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("send first source: %v", err)
	}
	second, err := st.SendMessage(ctx, bob.ID, alice.ID, "second", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("send second source: %v", err)
	}

	randomID := nextReplyRandom()
	replyRPC(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: peerOf(bob), Message: "answer", RandomID: randomID,
		ReplyTo: &tg.InputReplyToMessage{ReplyToMsgID: int(first.ID)},
	})
	_, err = replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: peerOf(bob), Message: "answer", RandomID: randomID,
		ReplyTo: &tg.InputReplyToMessage{ReplyToMsgID: int(second.ID)},
	})
	requireRPCError(t, err, "RANDOM_ID_DUPLICATE")
}

func TestZeroReplyInputTreatedAsNoReply(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	req := &tg.MessagesSendMessageRequest{
		Peer: peerOf(bob), Message: "plain", RandomID: nextReplyRandom(),
		ReplyTo: &tg.InputReplyToMessage{},
	}
	sent := sentMessageFromUpdates(t, replyRPC(t, d, testSession(alice.ID), req))
	if sent.ReplyTo != nil {
		t.Fatalf("zero reply input produced %T", sent.ReplyTo)
	}
	again := sentMessageFromUpdates(t, replyRPC(t, d, testSession(alice.ID), req))
	if again.ID != sent.ID {
		t.Fatalf("zero reply replay id %d, want %d", again.ID, sent.ID)
	}
}

func TestSendMediaReplayRejectsDifferentUpload(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM photos WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
	})

	firstFile, firstParts := seedPhotoUpload(t, d, alice)
	secondFile, secondParts := seedPhotoUpload(t, d, alice)
	randomID := nextReplyRandom()
	replyRPC(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer:     peerOf(bob),
		Media:    &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: firstFile, Parts: firstParts}},
		RandomID: randomID,
	})
	replyRPC(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer:     peerOf(bob),
		Media:    &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: secondFile, Parts: secondParts}},
		RandomID: nextReplyRandom(),
	})
	_, err := replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer:     peerOf(bob),
		Media:    &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: secondFile, Parts: secondParts}},
		RandomID: randomID,
	})
	requireRPCError(t, err, "RANDOM_ID_DUPLICATE")
}

func TestScheduledReplayRejectsDifferentDate(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	randomID := nextReplyRandom()
	date := int(time.Now().Unix()) + 3600
	scheduleAs(t, d, alice, bob, "later", date, randomID, false)

	_, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: inputPeerOf(bob), Message: "later", RandomID: randomID, ScheduleDate: date + 60,
	})
	requireRPCError(t, err, "RANDOM_ID_DUPLICATE")
}

func TestScheduledAlbumReplay(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM photos WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
	})

	firstFile, firstParts := seedPhotoUpload(t, d, alice)
	secondFile, secondParts := seedPhotoUpload(t, d, alice)
	req := &tg.MessagesSendMultiMediaRequest{
		Peer:         peerOf(bob),
		ScheduleDate: int(time.Now().Unix()) + 3600,
		MultiMedia: []tg.InputSingleMedia{
			{Media: &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: firstFile, Parts: firstParts}}, Message: "one", RandomID: nextReplyRandom()},
			{Media: &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: secondFile, Parts: secondParts}}, Message: "two", RandomID: nextReplyRandom()},
		},
	}
	first := updatesMessages(t, replyRPC(t, d, testSession(alice.ID), req))
	if len(first) != 2 {
		t.Fatalf("scheduled album sent %d messages", len(first))
	}
	again := updatesMessages(t, replyRPC(t, d, testSession(alice.ID), req))
	if len(again) != 2 || again[0].ID != first[0].ID || again[1].ID != first[1].ID {
		t.Fatalf("scheduled album replay %+v, want ids %d,%d", again, first[0].ID, first[1].ID)
	}
	var count int
	if err := st.DB.QueryRow(`SELECT COUNT(*) FROM scheduled_messages WHERE owner_id=? AND peer_id=?`,
		alice.ID, bob.ID).Scan(&count); err != nil {
		t.Fatalf("count scheduled: %v", err)
	}
	if count != 2 {
		t.Fatalf("scheduled album replay stored %d rows", count)
	}
}

func TestDeliveredScheduledReplayFallsBackToMessage(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	now := int(time.Now().Unix())
	randomID := nextReplyRandom()
	req := &tg.MessagesSendMessageRequest{
		Peer: peerOf(bob), Message: "soon", RandomID: randomID, ScheduleDate: now + 60,
	}
	first := scheduledFromUpdates(t, replyRPC(t, d, testSession(alice.ID), req).(*tg.Updates))
	if _, err := st.DB.ExecContext(ctx,
		`UPDATE scheduled_messages SET schedule_date=? WHERE owner_id=? AND scheduled_id=?`,
		now-1, alice.ID, first.ID); err != nil {
		t.Fatalf("force due: %v", err)
	}
	if !d.dispatchScheduledOnce(ctx) {
		t.Fatalf("scheduler did not deliver")
	}
	delivered := sentMessageFromUpdates(t, replyRPC(t, d, testSession(alice.ID), req))
	if n := countMessages(t, st, alice.ID, bob.ID); n != 1 {
		t.Fatalf("delivery stored %d messages", n)
	}
	var scheduled int
	if err := st.DB.QueryRow(`SELECT COUNT(*) FROM scheduled_messages WHERE owner_id=? AND peer_id=?`,
		alice.ID, bob.ID).Scan(&scheduled); err != nil {
		t.Fatalf("count scheduled: %v", err)
	}
	if scheduled != 1 {
		t.Fatalf("delivered replay created %d scheduled rows", scheduled)
	}
	if delivered.ID == 0 {
		t.Fatal("delivered replay returned no message")
	}
}

func TestPartialAlbumRetryCompletes(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM photos WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
	})

	firstFile, firstParts := seedPhotoUpload(t, d, alice)
	secondFile, secondParts := seedPhotoUpload(t, d, alice)
	req := &tg.MessagesSendMultiMediaRequest{
		Peer: peerOf(bob),
		MultiMedia: []tg.InputSingleMedia{
			{Media: &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: firstFile, Parts: firstParts}}, Message: "one", RandomID: nextReplyRandom()},
			{Media: &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: secondFile, Parts: secondParts}}, Message: "two", RandomID: nextReplyRandom()},
		},
	}
	first := updatesMessages(t, replyRPC(t, d, testSession(alice.ID), req))
	if len(first) != 2 {
		t.Fatalf("album sent %d messages", len(first))
	}
	if _, err := st.DB.ExecContext(ctx, `DELETE FROM messages WHERE id=?`, first[0].ID); err != nil {
		t.Fatalf("delete album item: %v", err)
	}
	again := updatesMessages(t, replyRPC(t, d, testSession(alice.ID), req))
	if len(again) != 2 {
		t.Fatalf("partial album retry returned %d messages", len(again))
	}
	if n := countMessages(t, st, alice.ID, bob.ID); n != 2 {
		t.Fatalf("partial album retry stored %d messages", n)
	}
}

func TestReplayKeepsPts(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	req := &tg.MessagesSendMessageRequest{
		Peer: peerOf(bob), Message: "once", RandomID: nextReplyRandom(),
	}
	first := sentMessageFromUpdates(t, replyRPC(t, d, testSession(alice.ID), req))
	ptsBefore, _, _, err := st.GetUserState(ctx, alice.ID)
	if err != nil {
		t.Fatalf("read pts: %v", err)
	}
	var updatesBefore int
	if err := st.DB.QueryRow(`SELECT COUNT(*) FROM user_updates WHERE user_id=?`, alice.ID).Scan(&updatesBefore); err != nil {
		t.Fatalf("count updates: %v", err)
	}
	again := sentMessageFromUpdates(t, replyRPC(t, d, testSession(alice.ID), req))
	ptsAfter, _, _, err := st.GetUserState(ctx, alice.ID)
	if err != nil {
		t.Fatalf("read pts: %v", err)
	}
	var updatesAfter int
	if err := st.DB.QueryRow(`SELECT COUNT(*) FROM user_updates WHERE user_id=?`, alice.ID).Scan(&updatesAfter); err != nil {
		t.Fatalf("count updates: %v", err)
	}
	if again.ID != first.ID {
		t.Fatalf("replay id %d, want %d", again.ID, first.ID)
	}
	if ptsBefore != ptsAfter {
		t.Fatalf("replay advanced pts %d -> %d", ptsBefore, ptsAfter)
	}
	if updatesBefore != updatesAfter {
		t.Fatalf("replay appended updates %d -> %d", updatesBefore, updatesAfter)
	}
}

func TestSelfChatReplay(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)

	alice := newTestUser(t, st, "A")
	req := &tg.MessagesSendMessageRequest{
		Peer: &tg.InputPeerSelf{}, Message: "note", RandomID: nextReplyRandom(),
	}
	first := sentMessageFromUpdates(t, replyRPC(t, d, testSession(alice.ID), req))
	again := sentMessageFromUpdates(t, replyRPC(t, d, testSession(alice.ID), req))
	if again.ID != first.ID {
		t.Fatalf("self-chat replay id %d, want %d", again.ID, first.ID)
	}
	if n := countMessages(t, st, alice.ID, alice.ID); n != 1 {
		t.Fatalf("self-chat replay stored %d messages", n)
	}
}
