package rpc

import (
	"context"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

func inputPeerOf(u *database.User) tg.InputPeerClass {
	return &tg.InputPeerUser{UserID: u.ID, AccessHash: u.AccessHash}
}

func scheduleAs(t *testing.T, d *Dispatcher, viewer, peer *database.User, text string, scheduleDate int, randomID int64, silent bool) *tg.Updates {
	t.Helper()
	out := callRPCAs(t, d, testSession(viewer.ID), &tg.MessagesSendMessageRequest{
		Peer:         inputPeerOf(peer),
		Message:      text,
		RandomID:     randomID,
		Silent:       silent,
		ScheduleDate: scheduleDate,
	})
	upd, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("sendMessage returned %T", out)
	}
	return upd
}

func scheduledFromUpdates(t *testing.T, upd *tg.Updates) *tg.Message {
	t.Helper()
	for _, item := range upd.Updates {
		if v, ok := item.(*tg.UpdateNewScheduledMessage); ok {
			msg, ok := v.Message.(*tg.Message)
			if !ok {
				t.Fatalf("scheduled message is %T", v.Message)
			}
			return msg
		}
	}
	t.Fatalf("no updateNewScheduledMessage in %#v", upd.Updates)
	return nil
}

func scheduledRow(t *testing.T, st *database.Store, ownerID int64, id int) (string, int64, bool, bool) {
	t.Helper()
	var state string
	var sent int64
	var silent, online bool
	if err := st.DB.QueryRow(
		`SELECT state, sent_msg_id, silent, send_when_online FROM scheduled_messages WHERE owner_id=? AND scheduled_id=?`,
		ownerID, id).Scan(&state, &sent, &silent, &online); err != nil {
		t.Fatalf("read scheduled row: %v", err)
	}
	return state, sent, silent, online
}

func countMessages(t *testing.T, st *database.Store, from, to int64) int {
	t.Helper()
	var n int
	if err := st.DB.QueryRow(`SELECT COUNT(*) FROM messages WHERE from_id=? AND to_id=?`, from, to).Scan(&n); err != nil {
		t.Fatalf("count messages: %v", err)
	}
	return n
}

func TestScheduledMessageLifecycle(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")

	date := int(time.Now().Unix()) + 3600
	upd := scheduleAs(t, d, alice, bob, "later", date, 101, true)
	msg := scheduledFromUpdates(t, upd)
	if !msg.FromScheduled || !msg.Silent || msg.Date != date || msg.Message != "later" {
		t.Fatalf("scheduled message %#v", msg)
	}
	peer, ok := msg.PeerID.(*tg.PeerUser)
	if !ok || peer.UserID != bob.ID {
		t.Fatalf("scheduled peer %#v", msg.PeerID)
	}
	if state, _, silent, online := scheduledRow(t, st, alice.ID, msg.ID); state != database.ScheduledStatePending || !silent || online {
		t.Fatalf("stored row state=%s silent=%v online=%v", state, silent, online)
	}

	out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetScheduledHistoryRequest{Peer: inputPeerOf(bob)})
	hist, ok := out.(*tg.MessagesMessages)
	if !ok {
		t.Fatalf("getScheduledHistory returned %T", out)
	}
	if len(hist.Messages) != 1 {
		t.Fatalf("scheduled history %#v", hist.Messages)
	}
	if got := hist.Messages[0].(*tg.Message); !got.FromScheduled || got.ID != msg.ID {
		t.Fatalf("history message %#v", got)
	}

	out = callRPCAs(t, d, testSession(alice.ID), &tg.MessagesDeleteScheduledMessagesRequest{
		Peer: inputPeerOf(bob),
		ID:   []int{msg.ID},
	})
	del, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("deleteScheduledMessages returned %T", out)
	}
	var deleted *tg.UpdateDeleteScheduledMessages
	for _, item := range del.Updates {
		if v, ok := item.(*tg.UpdateDeleteScheduledMessages); ok {
			deleted = v
		}
	}
	if deleted == nil || len(deleted.Messages) != 1 || deleted.Messages[0] != msg.ID {
		t.Fatalf("delete update %#v", deleted)
	}
	if state, _, _, _ := scheduledRow(t, st, alice.ID, msg.ID); state != database.ScheduledStateDeleted {
		t.Fatalf("state after delete %s", state)
	}

	out = callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetScheduledHistoryRequest{Peer: inputPeerOf(bob)})
	hist = out.(*tg.MessagesMessages)
	if len(hist.Messages) != 0 {
		t.Fatalf("scheduled history after delete %#v", hist.Messages)
	}
}

func TestScheduledCrossUserDenied(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")

	date := int(time.Now().Unix()) + 3600
	msg := scheduledFromUpdates(t, scheduleAs(t, d, alice, bob, "secret", date, 102, false))

	out := callRPCAs(t, d, testSession(carol.ID), &tg.MessagesGetScheduledHistoryRequest{Peer: inputPeerOf(bob)})
	hist := out.(*tg.MessagesMessages)
	if len(hist.Messages) != 0 {
		t.Fatalf("carol sees scheduled history %#v", hist.Messages)
	}

	out = callRPCAs(t, d, testSession(carol.ID), &tg.MessagesDeleteScheduledMessagesRequest{
		Peer: inputPeerOf(bob),
		ID:   []int{msg.ID},
	})
	if del := out.(*tg.Updates); len(del.Updates) != 0 {
		t.Fatalf("carol deleted scheduled messages %#v", del.Updates)
	}

	out = callRPCAs(t, d, testSession(carol.ID), &tg.MessagesSendScheduledMessagesRequest{
		Peer: inputPeerOf(bob),
		ID:   []int{msg.ID},
	})
	if sent := out.(*tg.Updates); len(sent.Updates) != 0 {
		t.Fatalf("carol sent scheduled messages %#v", sent.Updates)
	}

	_, err := callRPCAsErr(t, d, testSession(carol.ID), &tg.MessagesEditMessageRequest{
		Peer:         inputPeerOf(bob),
		ID:           msg.ID,
		Message:      "hijack",
		ScheduleDate: date,
	})
	requireRPCError(t, err, "MESSAGE_ID_INVALID")

	if state, _, _, _ := scheduledRow(t, st, alice.ID, msg.ID); state != database.ScheduledStatePending {
		t.Fatalf("alice row changed to %s", state)
	}
	if n := countMessages(t, st, carol.ID, bob.ID); n != 0 {
		t.Fatalf("carol delivered %d messages", n)
	}
}

func TestSendScheduledMessagesNow(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")

	date := int(time.Now().Unix()) + 3600
	msg := scheduledFromUpdates(t, scheduleAs(t, d, alice, bob, "now", date, 103, true))

	out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesSendScheduledMessagesRequest{
		Peer: inputPeerOf(bob),
		ID:   []int{msg.ID},
	})
	upd, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("sendScheduledMessages returned %T", out)
	}
	var real *tg.Message
	var deleted *tg.UpdateDeleteScheduledMessages
	for _, item := range upd.Updates {
		switch v := item.(type) {
		case *tg.UpdateNewMessage:
			real = v.Message.(*tg.Message)
		case *tg.UpdateDeleteScheduledMessages:
			deleted = v
		}
	}
	if real == nil || !real.Silent || real.Message != "now" {
		t.Fatalf("delivered message %#v", real)
	}
	if deleted == nil || len(deleted.Messages) != 1 || len(deleted.SentMessages) != 1 || deleted.SentMessages[0] != int(real.ID) {
		t.Fatalf("delete-scheduled update %#v", deleted)
	}
	state, sent, _, _ := scheduledRow(t, st, alice.ID, msg.ID)
	if state != database.ScheduledStateSent || sent != int64(real.ID) {
		t.Fatalf("row state=%s sent=%d", state, sent)
	}
	if n := countMessages(t, st, alice.ID, bob.ID); n != 1 {
		t.Fatalf("stored %d messages", n)
	}
}

func TestScheduledDispatcherDue(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	ctx := context.Background()

	now := int(time.Now().Unix())
	msg, _, err := st.CreateScheduledMessage(ctx, database.CreateScheduledMessageRequest{
		OwnerID: alice.ID, PeerID: bob.ID, RandomID: 104, Text: "due",
		ScheduleDate: now - 1, Date: now - 10,
	})
	if err != nil {
		t.Fatalf("create scheduled: %v", err)
	}
	var pushed []bin.Object
	d.SetPusher(func(userID int64, obj bin.Object) int {
		pushed = append(pushed, obj)
		return 1
	})
	if !d.dispatchScheduledOnce(ctx) {
		t.Fatalf("dispatcher did not process due message")
	}
	state, sent, _, _ := scheduledRow(t, st, alice.ID, msg.ID)
	if state != database.ScheduledStateSent || sent == 0 {
		t.Fatalf("row state=%s sent=%d", state, sent)
	}
	if n := countMessages(t, st, alice.ID, bob.ID); n != 1 {
		t.Fatalf("stored %d messages", n)
	}
	found := false
	for _, obj := range pushed {
		upd, ok := obj.(*tg.Updates)
		if !ok {
			continue
		}
		for _, item := range upd.Updates {
			if del, ok := item.(*tg.UpdateDeleteScheduledMessages); ok && len(del.SentMessages) == 1 {
				found = true
			}
		}
	}
	if !found {
		t.Fatalf("owner never received delete-scheduled update: %#v", pushed)
	}
}

func TestSendWhenOnline(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	ctx := context.Background()

	msg := scheduledFromUpdates(t, scheduleAs(t, d, alice, bob, "when online", scheduleUntilOnline, 105, false))
	if state, _, _, online := scheduledRow(t, st, alice.ID, msg.ID); state != database.ScheduledStatePending || !online {
		t.Fatalf("row state=%s online=%v", state, online)
	}

	d.SetLiveConn(func(userID int64) bool { return false })
	if d.dispatchScheduledOnce(ctx) {
		t.Fatalf("dispatched while peer offline")
	}
	if state, _, _, _ := scheduledRow(t, st, alice.ID, msg.ID); state != database.ScheduledStatePending {
		t.Fatalf("state while offline %s", state)
	}

	d.SetLiveConn(func(userID int64) bool { return userID == bob.ID })
	if !d.dispatchScheduledOnce(ctx) {
		t.Fatalf("did not dispatch after peer came online")
	}
	state, sent, _, _ := scheduledRow(t, st, alice.ID, msg.ID)
	if state != database.ScheduledStateSent || sent == 0 {
		t.Fatalf("row state=%s sent=%d", state, sent)
	}
	if n := countMessages(t, st, alice.ID, bob.ID); n != 1 {
		t.Fatalf("stored %d messages", n)
	}
}

func TestSendWhenOnlineUserConnectedHook(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")

	msg := scheduledFromUpdates(t, scheduleAs(t, d, alice, bob, "hook", scheduleUntilOnline, 106, false))
	d.SetLiveConn(func(userID int64) bool { return userID == bob.ID })
	d.UserConnected(bob.ID)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if state, _, _, _ := scheduledRow(t, st, alice.ID, msg.ID); state == database.ScheduledStateSent {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	state, _, _, _ := scheduledRow(t, st, alice.ID, msg.ID)
	t.Fatalf("UserConnected did not deliver, state=%s", state)
}

func TestSilentMessageFlag(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")

	out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer:     inputPeerOf(bob),
		Message:  "quiet",
		RandomID: 107,
		Silent:   true,
	})
	upd, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("sendMessage returned %T", out)
	}
	var real *tg.Message
	for _, item := range upd.Updates {
		if v, ok := item.(*tg.UpdateNewMessage); ok {
			real = v.Message.(*tg.Message)
		}
	}
	if real == nil || !real.Silent {
		t.Fatalf("message %#v", real)
	}
	var silent int
	if err := st.DB.QueryRow(`SELECT silent FROM messages WHERE from_id=? AND to_id=? ORDER BY id DESC LIMIT 1`, alice.ID, bob.ID).Scan(&silent); err != nil {
		t.Fatalf("read silent: %v", err)
	}
	if silent != 1 {
		t.Fatalf("stored silent=%d", silent)
	}
}

func TestScheduledIdempotency(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")

	date := int(time.Now().Unix()) + 3600
	first := scheduledFromUpdates(t, scheduleAs(t, d, alice, bob, "once", date, 108, false))
	second := scheduledFromUpdates(t, scheduleAs(t, d, alice, bob, "once", date, 108, false))
	if first.ID != second.ID {
		t.Fatalf("duplicate random_id produced ids %d and %d", first.ID, second.ID)
	}
	var count int
	if err := st.DB.QueryRow(`SELECT COUNT(*) FROM scheduled_messages WHERE owner_id=? AND random_id=?`, alice.ID, 108).Scan(&count); err != nil {
		t.Fatalf("count scheduled: %v", err)
	}
	if count != 1 {
		t.Fatalf("stored %d rows for one random_id", count)
	}
}

func TestScheduledErrors(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	date := int(time.Now().Unix()) + 3600

	_, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: inputPeerOf(bob), Message: "x", RandomID: 1, ScheduleDate: date, ScheduleRepeatPeriod: 60,
	})
	requireRPCError(t, err, "SCHEDULE_DATE_INVALID")

	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: inputPeerOf(bob), Message: "x", ScheduleDate: date,
	})
	requireRPCError(t, err, "RANDOM_ID_EMPTY")

	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesEditMessageRequest{
		Peer: inputPeerOf(bob), ID: 999999, Message: "y", ScheduleDate: date,
	})
	requireRPCError(t, err, "MESSAGE_ID_INVALID")

	for i := 1; i <= 100; i++ {
		if _, err := st.DB.Exec(
			`INSERT INTO scheduled_messages (owner_id, scheduled_id, peer_id, text, schedule_date, state, created_at, updated_at)
			 VALUES (?,?,?,?,?,?,?,?)`,
			alice.ID, i, bob.ID, "full", date, database.ScheduledStatePending, 1, 1); err != nil {
			t.Fatalf("seed scheduled row: %v", err)
		}
	}
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: inputPeerOf(bob), Message: "x", RandomID: 3, ScheduleDate: date,
	})
	requireRPCError(t, err, "SCHEDULE_TOO_MUCH")
}

func TestScheduledExpiredLeaseRecovery(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	ctx := context.Background()

	now := int(time.Now().Unix())
	msg, _, err := st.CreateScheduledMessage(ctx, database.CreateScheduledMessageRequest{
		OwnerID: alice.ID, PeerID: bob.ID, RandomID: 201, Text: "recover",
		ScheduleDate: now - 1, Date: now - 10,
	})
	if err != nil {
		t.Fatalf("create scheduled: %v", err)
	}
	if _, err := st.DB.Exec(`UPDATE scheduled_messages SET state=?, lease_until=? WHERE owner_id=? AND scheduled_id=?`,
		database.ScheduledStateDispatching, now-5, alice.ID, msg.ID); err != nil {
		t.Fatalf("force dispatching: %v", err)
	}
	if !d.dispatchScheduledOnce(ctx) {
		t.Fatalf("dispatcher did not recover expired lease")
	}
	if state, sent, _, _ := scheduledRow(t, st, alice.ID, msg.ID); state != database.ScheduledStateSent || sent == 0 {
		t.Fatalf("row state=%s sent=%d", state, sent)
	}
}

func TestOnlineScheduledExpiredLeaseRecovery(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	ctx := context.Background()

	msg := scheduledFromUpdates(t, scheduleAs(t, d, alice, bob, "recover online", scheduleUntilOnline, 202, false))
	now := int(time.Now().Unix())
	if _, err := st.DB.Exec(`UPDATE scheduled_messages SET state=?, lease_until=? WHERE owner_id=? AND scheduled_id=?`,
		database.ScheduledStateDispatching, now-5, alice.ID, msg.ID); err != nil {
		t.Fatalf("force dispatching: %v", err)
	}
	d.SetLiveConn(func(userID int64) bool { return userID == bob.ID })
	if !d.dispatchScheduledOnce(ctx) {
		t.Fatalf("dispatcher did not recover online expired lease")
	}
	if state, sent, _, _ := scheduledRow(t, st, alice.ID, msg.ID); state != database.ScheduledStateSent || sent == 0 {
		t.Fatalf("row state=%s sent=%d", state, sent)
	}
}

func TestGetScheduledMessagesByIDs(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")

	date := int(time.Now().Unix()) + 3600
	first := scheduledFromUpdates(t, scheduleAs(t, d, alice, bob, "one", date, 203, false))
	scheduledFromUpdates(t, scheduleAs(t, d, alice, bob, "two", date+60, 204, false))

	out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetScheduledMessagesRequest{
		Peer: inputPeerOf(bob),
		ID:   []int{first.ID},
	})
	hist, ok := out.(*tg.MessagesMessages)
	if !ok {
		t.Fatalf("getScheduledMessages returned %T", out)
	}
	if len(hist.Messages) != 1 || hist.Messages[0].(*tg.Message).ID != first.ID {
		t.Fatalf("messages %#v", hist.Messages)
	}
}

func TestEditScheduledMessage(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")

	date := int(time.Now().Unix()) + 3600
	msg := scheduledFromUpdates(t, scheduleAs(t, d, alice, bob, "before", date, 205, false))
	newDate := date + 60
	out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesEditMessageRequest{
		Peer:         inputPeerOf(bob),
		ID:           msg.ID,
		Message:      "after",
		ScheduleDate: newDate,
	})
	upd, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("editMessage returned %T", out)
	}
	edited := scheduledFromUpdates(t, upd)
	if edited.Message != "after" || edited.Date != newDate || !edited.FromScheduled {
		t.Fatalf("edited message %#v", edited)
	}
	if len(upd.Users) == 0 {
		t.Fatalf("editMessage response has no users")
	}
	var text string
	var schedule int
	if err := st.DB.QueryRow(`SELECT text, schedule_date FROM scheduled_messages WHERE owner_id=? AND scheduled_id=?`, alice.ID, msg.ID).Scan(&text, &schedule); err != nil {
		t.Fatalf("read row: %v", err)
	}
	if text != "after" || schedule != newDate {
		t.Fatalf("stored text=%q date=%d", text, schedule)
	}
}

func TestScheduledRedeliveryIdempotent(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	ctx := context.Background()

	now := int(time.Now().Unix())
	msg, _, err := st.CreateScheduledMessage(ctx, database.CreateScheduledMessageRequest{
		OwnerID: alice.ID, PeerID: bob.ID, RandomID: 206, Text: "crash",
		ScheduleDate: now - 1, Date: now - 10,
	})
	if err != nil {
		t.Fatalf("create scheduled: %v", err)
	}
	if _, dup, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: alice.ID, ToID: bob.ID, Text: "crash", Date: now - 5, RandomID: 206,
	}); err != nil || dup {
		t.Fatalf("seed committed send dup=%v err=%v", dup, err)
	}
	if !d.dispatchScheduledOnce(ctx) {
		t.Fatalf("dispatcher did not process")
	}
	if state, _, _, _ := scheduledRow(t, st, alice.ID, msg.ID); state != database.ScheduledStateSent {
		t.Fatalf("state %s", state)
	}
	if n := countMessages(t, st, alice.ID, bob.ID); n != 1 {
		t.Fatalf("redelivery duplicated: %d messages", n)
	}
}

func TestScheduledHistoryNotModified(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	ctx := context.Background()

	date := int(time.Now().Unix()) + 3600
	scheduledFromUpdates(t, scheduleAs(t, d, alice, bob, "cached", date, 207, false))
	rows, err := st.ListScheduledMessages(ctx, alice.ID, bob.ID, nil, maxScheduledPerPeer)
	if err != nil {
		t.Fatalf("list scheduled: %v", err)
	}
	hash := scheduledListHash(rows)
	out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetScheduledHistoryRequest{
		Peer: inputPeerOf(bob),
		Hash: hash,
	})
	if _, ok := out.(*tg.MessagesMessagesNotModified); !ok {
		t.Fatalf("expected not modified, got %T", out)
	}
}

func TestRandomIDDuplicateFingerprint(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")

	send := func(peer *database.User, text string) error {
		_, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
			Peer: inputPeerOf(peer), Message: text, RandomID: 301,
		})
		return err
	}
	if err := send(bob, "hi"); err != nil {
		t.Fatalf("first send: %v", err)
	}
	if err := send(bob, "hi"); err != nil {
		t.Fatalf("identical retry should succeed: %v", err)
	}
	if n := countMessages(t, st, alice.ID, bob.ID); n != 1 {
		t.Fatalf("identical retry stored %d messages", n)
	}
	err := send(carol, "hi")
	requireRPCError(t, err, "RANDOM_ID_DUPLICATE")
	if n := countMessages(t, st, alice.ID, carol.ID); n != 0 {
		t.Fatalf("mismatched target stored %d messages", n)
	}
	err = send(bob, "different")
	requireRPCError(t, err, "RANDOM_ID_DUPLICATE")
}

func TestScheduledRandomIDCollisionKeepsPending(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")
	ctx := context.Background()

	now := int(time.Now().Unix())
	msg, _, err := st.CreateScheduledMessage(ctx, database.CreateScheduledMessageRequest{
		OwnerID: alice.ID, PeerID: bob.ID, RandomID: 302, Text: "sched",
		ScheduleDate: now - 1, Date: now - 10,
	})
	if err != nil {
		t.Fatalf("create scheduled: %v", err)
	}
	if _, _, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: alice.ID, ToID: carol.ID, Text: "sched", Date: now - 5, RandomID: 302,
	}); err != nil {
		t.Fatalf("seed colliding send: %v", err)
	}
	d.dispatchScheduledOnce(ctx)
	if state, _, _, _ := scheduledRow(t, st, alice.ID, msg.ID); state != database.ScheduledStatePending {
		t.Fatalf("state after collision %s", state)
	}
	if n := countMessages(t, st, alice.ID, bob.ID); n != 0 {
		t.Fatalf("collision delivered %d messages", n)
	}
	var lastError string
	if err := st.DB.QueryRow(
		`SELECT last_error FROM scheduled_messages WHERE owner_id=? AND scheduled_id=?`,
		alice.ID, msg.ID).Scan(&lastError); err != nil {
		t.Fatalf("read last_error: %v", err)
	}
	if lastError == "" {
		t.Fatalf("collision did not record last_error")
	}
}

func TestOnlineScheduledRetryBackoff(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	ctx := context.Background()

	msg := scheduledFromUpdates(t, scheduleAs(t, d, alice, bob, "backoff", scheduleUntilOnline, 303, false))
	now := int(time.Now().Unix())
	if _, err := st.DB.Exec(
		`UPDATE scheduled_messages SET state=?, last_error=?, updated_at=? WHERE owner_id=? AND scheduled_id=?`,
		database.ScheduledStatePending, "boom", now, alice.ID, msg.ID); err != nil {
		t.Fatalf("force failed state: %v", err)
	}
	d.SetLiveConn(func(userID int64) bool { return userID == bob.ID })
	if d.dispatchScheduledOnce(ctx) {
		t.Fatalf("online row retried before backoff floor")
	}
	if state, _, _, _ := scheduledRow(t, st, alice.ID, msg.ID); state != database.ScheduledStatePending {
		t.Fatalf("state %s", state)
	}
	if _, err := st.DB.Exec(
		`UPDATE scheduled_messages SET updated_at=? WHERE owner_id=? AND scheduled_id=?`,
		now-31, alice.ID, msg.ID); err != nil {
		t.Fatalf("age row: %v", err)
	}
	if !d.dispatchScheduledOnce(ctx) {
		t.Fatalf("online row not retried after backoff")
	}
	if state, sent, _, _ := scheduledRow(t, st, alice.ID, msg.ID); state != database.ScheduledStateSent || sent == 0 {
		t.Fatalf("row state=%s sent=%d", state, sent)
	}
}

func TestScheduledCreateRandomIDFingerprint(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")
	date := int(time.Now().Unix()) + 3600

	first := scheduledFromUpdates(t, scheduleAs(t, d, alice, bob, "x", date, 401, false))
	again := scheduledFromUpdates(t, scheduleAs(t, d, alice, bob, "x", date, 401, false))
	if first.ID != again.ID {
		t.Fatalf("identical retry produced %d and %d", first.ID, again.ID)
	}
	_, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: inputPeerOf(carol), Message: "x", RandomID: 401, ScheduleDate: date,
	})
	requireRPCError(t, err, "RANDOM_ID_DUPLICATE")
	var count int
	if err := st.DB.QueryRow(
		`SELECT COUNT(*) FROM scheduled_messages WHERE owner_id=? AND peer_id=?`, alice.ID, carol.ID).Scan(&count); err != nil {
		t.Fatalf("count carol scheduled: %v", err)
	}
	if count != 0 {
		t.Fatalf("mismatched peer created %d scheduled rows", count)
	}
}

func TestScheduledHashInvalidatedByEdit(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	ctx := context.Background()

	date := int(time.Now().Unix()) + 3600
	msg := scheduledFromUpdates(t, scheduleAs(t, d, alice, bob, "before", date, 402, false))
	rows, err := st.ListScheduledMessages(ctx, alice.ID, bob.ID, nil, maxScheduledPerPeer)
	if err != nil {
		t.Fatalf("list scheduled: %v", err)
	}
	hash := scheduledListHash(rows)

	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesEditMessageRequest{
		Peer: inputPeerOf(bob), ID: msg.ID, Message: "changed", ScheduleDate: date,
	})
	out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetScheduledHistoryRequest{
		Peer: inputPeerOf(bob), Hash: hash,
	})
	hist, ok := out.(*tg.MessagesMessages)
	if !ok {
		t.Fatalf("stale hash returned %T", out)
	}
	if len(hist.Messages) != 1 || hist.Messages[0].(*tg.Message).Message != "changed" {
		t.Fatalf("stale hash served %#v", hist.Messages)
	}
}

func TestScheduledSelfChat(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	ctx := context.Background()

	date := int(time.Now().Unix()) + 3600
	out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: &tg.InputPeerSelf{}, Message: "me", RandomID: 403, ScheduleDate: date,
	})
	upd, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("sendMessage returned %T", out)
	}
	msg := scheduledFromUpdates(t, upd)
	peer, ok := msg.PeerID.(*tg.PeerUser)
	if !ok || peer.UserID != alice.ID {
		t.Fatalf("self scheduled peer %#v", msg.PeerID)
	}
	out = callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetScheduledHistoryRequest{Peer: &tg.InputPeerSelf{}})
	hist := out.(*tg.MessagesMessages)
	if len(hist.Messages) != 1 {
		t.Fatalf("self history %#v", hist.Messages)
	}
	now := int(time.Now().Unix())
	if _, err := st.DB.Exec(
		`UPDATE scheduled_messages SET schedule_date=? WHERE owner_id=? AND scheduled_id=?`,
		now-1, alice.ID, msg.ID); err != nil {
		t.Fatalf("make due: %v", err)
	}
	if !d.dispatchScheduledOnce(ctx) {
		t.Fatalf("self scheduled message not dispatched")
	}
	if n := countMessages(t, st, alice.ID, alice.ID); n != 1 {
		t.Fatalf("self chat stored %d messages", n)
	}
}

func TestScheduledIDVectorLimit(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	ids := make([]int, maxScheduledIDsPerRequest+1)
	for i := range ids {
		ids[i] = i + 1
	}

	_, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesGetScheduledMessagesRequest{
		Peer: inputPeerOf(bob), ID: ids,
	})
	requireRPCError(t, err, "MSG_ID_INVALID")
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendScheduledMessagesRequest{
		Peer: inputPeerOf(bob), ID: ids,
	})
	requireRPCError(t, err, "MSG_ID_INVALID")
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesDeleteScheduledMessagesRequest{
		Peer: inputPeerOf(bob), ID: ids,
	})
	requireRPCError(t, err, "MSG_ID_INVALID")
}

func TestEditScheduledMessageNearDue(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	ctx := context.Background()

	now := int(time.Now().Unix())
	msg, _, err := st.CreateScheduledMessage(ctx, database.CreateScheduledMessageRequest{
		OwnerID: alice.ID, PeerID: bob.ID, RandomID: 501, Text: "before",
		ScheduleDate: now + 5, Date: now,
	})
	if err != nil {
		t.Fatalf("create scheduled: %v", err)
	}
	out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesEditMessageRequest{
		Peer: inputPeerOf(bob), ID: msg.ID, Message: "after", ScheduleDate: now + 5,
	})
	upd, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("editMessage returned %T", out)
	}
	if edited := scheduledFromUpdates(t, upd); edited.Message != "after" {
		t.Fatalf("edited text %q", edited.Message)
	}
}

func TestEditScheduledMessageWhenOnline(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")

	msg := scheduledFromUpdates(t, scheduleAs(t, d, alice, bob, "before", scheduleUntilOnline, 502, false))
	out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesEditMessageRequest{
		Peer: inputPeerOf(bob), ID: msg.ID, Message: "after", ScheduleDate: scheduleUntilOnline,
	})
	upd, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("editMessage returned %T", out)
	}
	edited := scheduledFromUpdates(t, upd)
	if edited.Message != "after" || edited.Date != scheduleUntilOnline {
		t.Fatalf("edited message %#v", edited)
	}
	if _, _, _, online := scheduledRow(t, st, alice.ID, msg.ID); !online {
		t.Fatalf("send_when_online cleared")
	}
}

func TestEditScheduledMessageWithWebPage(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")

	date := int(time.Now().Unix()) + 3600
	msg := scheduledFromUpdates(t, scheduleAs(t, d, alice, bob, "https://example.com", date, 503, false))
	out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesEditMessageRequest{
		Peer:         inputPeerOf(bob),
		ID:           msg.ID,
		Message:      "https://example.com edited",
		ScheduleDate: date,
		Media:        &tg.InputMediaWebPage{URL: "https://example.com"},
	})
	upd, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("editMessage returned %T", out)
	}
	if edited := scheduledFromUpdates(t, upd); edited.Message != "https://example.com edited" {
		t.Fatalf("edited text %q", edited.Message)
	}
}

func TestScheduledWireEncoding(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	date := int(time.Now().Unix()) + 3600

	out, wire := callRPCAsWire(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: inputPeerOf(bob), Message: "wire", RandomID: 601, ScheduleDate: date,
	})
	if len(wire) == 0 {
		t.Fatalf("sendMessage wire is empty")
	}
	msg := scheduledFromUpdates(t, out.(*tg.Updates))

	_, wire = callRPCAsWire(t, d, testSession(alice.ID), &tg.MessagesGetScheduledHistoryRequest{Peer: inputPeerOf(bob)})
	if len(wire) == 0 {
		t.Fatalf("getScheduledHistory wire is empty")
	}
	_, wire = callRPCAsWire(t, d, testSession(alice.ID), &tg.MessagesGetScheduledMessagesRequest{Peer: inputPeerOf(bob), ID: []int{msg.ID}})
	if len(wire) == 0 {
		t.Fatalf("getScheduledMessages wire is empty")
	}
	_, wire = callRPCAsWire(t, d, testSession(alice.ID), &tg.MessagesEditMessageRequest{
		Peer: inputPeerOf(bob), ID: msg.ID, Message: "wire-edit", ScheduleDate: date,
	})
	if len(wire) == 0 {
		t.Fatalf("editMessage wire is empty")
	}
	_, wire = callRPCAsWire(t, d, testSession(alice.ID), &tg.MessagesSendScheduledMessagesRequest{Peer: inputPeerOf(bob), ID: []int{msg.ID}})
	if len(wire) == 0 {
		t.Fatalf("sendScheduledMessages wire is empty")
	}
	second := scheduledFromUpdates(t, scheduleAs(t, d, alice, bob, "wire2", date, 602, false))
	_, wire = callRPCAsWire(t, d, testSession(alice.ID), &tg.MessagesDeleteScheduledMessagesRequest{Peer: inputPeerOf(bob), ID: []int{second.ID}})
	if len(wire) == 0 {
		t.Fatalf("deleteScheduledMessages wire is empty")
	}
}

func TestScheduledRequireAuth(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	anon := &mtp.Session{}
	peer := &tg.InputPeerUser{UserID: 1, AccessHash: 1}

	cases := []struct {
		name string
		req  bin.Object
	}{
		{"getScheduledHistory", &tg.MessagesGetScheduledHistoryRequest{Peer: peer}},
		{"getScheduledMessages", &tg.MessagesGetScheduledMessagesRequest{Peer: peer, ID: []int{1}}},
		{"sendScheduledMessages", &tg.MessagesSendScheduledMessagesRequest{Peer: peer, ID: []int{1}}},
		{"deleteScheduledMessages", &tg.MessagesDeleteScheduledMessagesRequest{Peer: peer, ID: []int{1}}},
		{"editMessage", &tg.MessagesEditMessageRequest{Peer: peer, ID: 1, Message: "x"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := callRPCAsErr(t, d, anon, tc.req)
			requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")
		})
	}
}
