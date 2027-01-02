package rpc

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func TestScheduledDiceRolledAtDelivery(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "DiceSchedA")
	bob := newTestUser(t, st, "DiceSchedB")
	ctx := context.Background()
	var diceIDs []int64
	t.Cleanup(func() {
		for _, id := range diceIDs {
			_, _ = st.DB.ExecContext(ctx, `DELETE FROM dice_media WHERE id=?`, id)
		}
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=? OR to_id=?`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM scheduled_messages WHERE owner_id=?`, alice.ID)
	})

	date := int(time.Now().Unix()) + 3600
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(bob), RandomID: 911, ScheduleDate: date,
		Media: &tg.InputMediaDice{Emoticon: "\U0001f3b2"},
	}); err != nil {
		t.Fatalf("schedule dice: %v", err)
	}
	var scheduledID int
	var mediaKind string
	var mediaID int64
	if err := st.DB.QueryRow(
		`SELECT scheduled_id, media_kind, media_id FROM scheduled_messages WHERE owner_id=? ORDER BY scheduled_id DESC LIMIT 1`,
		alice.ID).Scan(&scheduledID, &mediaKind, &mediaID); err != nil {
		t.Fatalf("read scheduled row: %v", err)
	}
	if mediaKind != database.MediaKindDice || mediaID == 0 {
		t.Fatalf("scheduled row kind=%q media=%d", mediaKind, mediaID)
	}
	diceIDs = append(diceIDs, mediaID)
	placeholder, err := loadDiceMedia(ctx, st, mediaID)
	if err != nil {
		t.Fatalf("load placeholder: %v", err)
	}
	if placeholder.Emoticon != "\U0001f3b2" || placeholder.Value != 0 {
		t.Fatalf("scheduled placeholder = %+v, want unrolled dice", placeholder)
	}
	out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesGetScheduledHistoryRequest{Peer: inputPeerOf(bob)})
	if err != nil {
		t.Fatalf("getScheduledHistory: %v", err)
	}
	msgs, ok := out.(*tg.MessagesMessages)
	if !ok || len(msgs.Messages) != 1 {
		t.Fatalf("getScheduledHistory = %#v", out)
	}
	msg, ok := msgs.Messages[0].(*tg.Message)
	if !ok {
		t.Fatalf("scheduled message type = %T", msgs.Messages[0])
	}
	md, ok := msg.Media.(*tg.MessageMediaDice)
	if !ok || md.Emoticon != "\U0001f3b2" || md.Value != 0 {
		t.Fatalf("scheduled media = %#v", msg.Media)
	}

	countDiceRows := func() int {
		t.Helper()
		var n int
		if err := st.DB.QueryRow(`SELECT COUNT(*) FROM dice_media`).Scan(&n); err != nil {
			t.Fatalf("count dice rows: %v", err)
		}
		return n
	}
	beforeReplay := countDiceRows()
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(bob), RandomID: 911, ScheduleDate: date,
		Media: &tg.InputMediaDice{Emoticon: "\U0001f3b2"},
	}); err != nil {
		t.Fatalf("replay before delivery: %v", err)
	}
	if after := countDiceRows(); after != beforeReplay {
		t.Fatalf("replay before delivery created dice rows: %d -> %d", beforeReplay, after)
	}
	if again, err := loadDiceMedia(ctx, st, mediaID); err != nil || again.Value != 0 {
		t.Fatalf("placeholder after replay before delivery = %#v, %v", again, err)
	}

	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendScheduledMessagesRequest{
		Peer: inputPeerOf(bob), ID: []int{scheduledID},
	}); err != nil {
		t.Fatalf("sendScheduledMessages: %v", err)
	}
	var deliveredID int64
	var deliveredMediaID int64
	if err := st.DB.QueryRow(
		`SELECT id, media_id FROM messages WHERE from_id=? AND to_id=? ORDER BY id DESC LIMIT 1`,
		alice.ID, bob.ID).Scan(&deliveredID, &deliveredMediaID); err != nil {
		t.Fatalf("read delivered message: %v", err)
	}
	if deliveredMediaID == mediaID || deliveredMediaID == 0 {
		t.Fatalf("delivered media id = %d, must be a fresh rolled row (placeholder %d)", deliveredMediaID, mediaID)
	}
	diceIDs = append(diceIDs, deliveredMediaID)
	rolled, err := loadDiceMedia(ctx, st, deliveredMediaID)
	if err != nil {
		t.Fatalf("load delivered dice: %v", err)
	}
	if rolled.Emoticon != "\U0001f3b2" || rolled.Value < 1 || rolled.Value > 6 {
		t.Fatalf("delivered dice = %+v, want value 1..6", rolled)
	}
	// The placeholder exposed through scheduled history stays unrolled.
	kept, err := loadDiceMedia(ctx, st, mediaID)
	if err != nil || kept.Value != 0 {
		t.Fatalf("placeholder after delivery = %#v, %v; want value 0", kept, err)
	}
	var state string
	if err := st.DB.QueryRow(`SELECT state FROM scheduled_messages WHERE owner_id=? AND scheduled_id=?`, alice.ID, scheduledID).Scan(&state); err != nil {
		t.Fatalf("read scheduled state: %v", err)
	}
	if state != database.ScheduledStateSent {
		t.Fatalf("scheduled state = %s", state)
	}
	// Retrying the original schedule request replays the delivered message
	// without creating another dice roll.
	replayOut, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(bob), RandomID: 911, ScheduleDate: date,
		Media: &tg.InputMediaDice{Emoticon: "\U0001f3b2"},
	})
	if err != nil {
		t.Fatalf("replay after delivery: %v", err)
	}
	if msgs := updatesMessages(t, replayOut); len(msgs) != 1 || int64(msgs[0].ID) != deliveredID {
		t.Fatalf("replay after delivery = %+v, want message %d", msgs, deliveredID)
	}
	if after := countDiceRows(); after != beforeReplay+1 {
		t.Fatalf("dice rows after delivery/replay = %d, want %d", after, beforeReplay+1)
	}

	// Simulate a post-commit failure: the message is committed but the
	// scheduled row is released back to pending. Retrying the delivery must
	// reuse the committed roll instead of rolling a new media id (which would
	// be rejected as RANDOM_ID_DUPLICATE forever).
	if _, err := st.DB.ExecContext(ctx, `UPDATE scheduled_messages SET state=?, lease_until=0 WHERE owner_id=? AND scheduled_id=?`,
		database.ScheduledStatePending, alice.ID, scheduledID); err != nil {
		t.Fatalf("reset scheduled row: %v", err)
	}
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendScheduledMessagesRequest{
		Peer: inputPeerOf(bob), ID: []int{scheduledID},
	}); err != nil {
		t.Fatalf("retry after post-commit failure: %v", err)
	}
	if after := countDiceRows(); after != beforeReplay+1 {
		t.Fatalf("retry after post-commit failure created dice rows: %d, want %d", after, beforeReplay+1)
	}
	var retryMediaID int64
	if err := st.DB.QueryRow(`SELECT media_id FROM messages WHERE id=?`, deliveredID).Scan(&retryMediaID); err != nil {
		t.Fatalf("read committed message: %v", err)
	}
	if retryMediaID != deliveredMediaID {
		t.Fatalf("committed message media changed: %d -> %d", deliveredMediaID, retryMediaID)
	}
	if err := st.DB.QueryRow(`SELECT state FROM scheduled_messages WHERE owner_id=? AND scheduled_id=?`, alice.ID, scheduledID).Scan(&state); err != nil {
		t.Fatalf("read scheduled state after retry: %v", err)
	}
	if state != database.ScheduledStateSent {
		t.Fatalf("scheduled state after retry = %s", state)
	}
}

func TestScheduledDiceBackgroundDelivery(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "DiceBgA")
	bob := newTestUser(t, st, "DiceBgB")
	ctx := context.Background()
	var diceIDs []int64
	t.Cleanup(func() {
		for _, id := range diceIDs {
			_, _ = st.DB.ExecContext(ctx, `DELETE FROM dice_media WHERE id=?`, id)
		}
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=? OR to_id=?`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM scheduled_messages WHERE owner_id=?`, alice.ID)
	})

	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(bob), RandomID: 921, ScheduleDate: int(time.Now().Unix()) + 3600,
		Media: &tg.InputMediaDice{Emoticon: "\U0001f3b3"},
	}); err != nil {
		t.Fatalf("schedule dice: %v", err)
	}
	items, err := st.ListScheduledMessages(ctx, alice.ID, bob.ID, nil, 10)
	if err != nil || len(items) != 1 {
		t.Fatalf("pending scheduled = %d, %v", len(items), err)
	}
	item := items[0]
	diceIDs = append(diceIDs, item.MediaID)
	d.deliverScheduled(ctx, st, item, int(time.Now().Unix()))

	var deliveredMediaID int64
	if err := st.DB.QueryRow(`SELECT media_id FROM messages WHERE from_id=? AND to_id=? AND media_kind=? ORDER BY id DESC LIMIT 1`,
		alice.ID, bob.ID, database.MediaKindDice).Scan(&deliveredMediaID); err != nil {
		t.Fatalf("read delivered message: %v", err)
	}
	if deliveredMediaID == item.MediaID || deliveredMediaID == 0 {
		t.Fatalf("delivered media id = %d, want fresh row (placeholder %d)", deliveredMediaID, item.MediaID)
	}
	diceIDs = append(diceIDs, deliveredMediaID)
	rolled, err := loadDiceMedia(ctx, st, deliveredMediaID)
	if err != nil {
		t.Fatalf("load delivered dice: %v", err)
	}
	if rolled.Emoticon != "\U0001f3b3" || rolled.Value < 1 || rolled.Value > 6 {
		t.Fatalf("background delivered dice = %+v, want value 1..6", rolled)
	}
	if placeholder, err := loadDiceMedia(ctx, st, item.MediaID); err != nil || placeholder.Value != 0 {
		t.Fatalf("placeholder after background delivery = %#v, %v", placeholder, err)
	}
}

func TestScheduledDiceDeleteReclaimsPlaceholder(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "DiceDelA")
	bob := newTestUser(t, st, "DiceDelB")
	ctx := context.Background()
	var diceIDs []int64
	t.Cleanup(func() {
		for _, id := range diceIDs {
			_, _ = st.DB.ExecContext(ctx, `DELETE FROM dice_media WHERE id=?`, id)
		}
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=? OR to_id=?`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM scheduled_messages WHERE owner_id=?`, alice.ID)
	})

	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(bob), RandomID: 941, ScheduleDate: int(time.Now().Unix()) + 3600,
		Media: &tg.InputMediaDice{Emoticon: "\U0001f3af"},
	}); err != nil {
		t.Fatalf("schedule dice: %v", err)
	}
	var scheduledID int
	var mediaID int64
	if err := st.DB.QueryRow(
		`SELECT scheduled_id, media_id FROM scheduled_messages WHERE owner_id=? ORDER BY scheduled_id DESC LIMIT 1`,
		alice.ID).Scan(&scheduledID, &mediaID); err != nil {
		t.Fatalf("read scheduled row: %v", err)
	}
	diceIDs = append(diceIDs, mediaID)

	// The pending placeholder is protected from orphan cleanup.
	if _, err := st.DeleteOrphanDiceMedia(ctx, time.Now().Add(time.Minute), 100); err != nil {
		t.Fatalf("orphan cleanup while pending: %v", err)
	}
	if _, err := loadDiceMedia(ctx, st, mediaID); err != nil {
		t.Fatalf("pending placeholder removed: %v", err)
	}
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesDeleteScheduledMessagesRequest{
		Peer: inputPeerOf(bob), ID: []int{scheduledID},
	}); err != nil {
		t.Fatalf("delete scheduled dice: %v", err)
	}
	if _, err := st.DeleteOrphanDiceMedia(ctx, time.Now().Add(time.Minute), 100); err != nil {
		t.Fatalf("orphan cleanup after delete: %v", err)
	}
	if _, err := loadDiceMedia(ctx, st, mediaID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("deleted scheduled dice placeholder not reclaimed: %v", err)
	}
}

func TestScheduledForwardDice(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "DiceFwdA")
	bob := newTestUser(t, st, "DiceFwdB")
	carol := newTestUser(t, st, "DiceFwdC")
	ctx := context.Background()
	users := []int64{alice.ID, bob.ID, carol.ID}
	var diceIDs []int64
	t.Cleanup(func() {
		for _, id := range diceIDs {
			_, _ = st.DB.ExecContext(ctx, `DELETE FROM dice_media WHERE id=?`, id)
		}
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id IN (?,?,?) OR to_id IN (?,?,?)`,
			users[0], users[1], users[2], users[0], users[1], users[2])
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM scheduled_messages WHERE owner_id=?`, alice.ID)
	})

	out, err := callRPCAsErr(t, d, testSession(bob.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(alice), RandomID: 931,
		Media: &tg.InputMediaDice{Emoticon: "\U0001f3b0"},
	})
	if err != nil {
		t.Fatalf("send dice: %v", err)
	}
	orig := updatesMessages(t, out)[0]
	origDice := orig.Media.(*tg.MessageMediaDice)
	var origMediaID int64
	if err := st.DB.QueryRow(`SELECT media_id FROM messages WHERE id=?`, orig.ID).Scan(&origMediaID); err != nil {
		t.Fatalf("read source dice: %v", err)
	}
	diceIDs = append(diceIDs, origMediaID)

	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer: inputPeerOf(bob), ToPeer: inputPeerOf(carol),
		ID: []int{orig.ID}, RandomID: []int64{932},
		ScheduleDate: int(time.Now().Unix()) + 3600,
	}); err != nil {
		t.Fatalf("schedule forward dice: %v", err)
	}
	var scheduledID int
	var kind string
	var mediaID int64
	if err := st.DB.QueryRow(
		`SELECT scheduled_id, media_kind, media_id FROM scheduled_messages WHERE owner_id=? AND peer_id=? ORDER BY scheduled_id DESC LIMIT 1`,
		alice.ID, carol.ID).Scan(&scheduledID, &kind, &mediaID); err != nil {
		t.Fatalf("read scheduled forward: %v", err)
	}
	if kind != database.MediaKindDice || mediaID != origMediaID {
		t.Fatalf("scheduled forward kind=%q media=%d, want dice %d", kind, mediaID, origMediaID)
	}
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendScheduledMessagesRequest{
		Peer: inputPeerOf(carol), ID: []int{scheduledID},
	}); err != nil {
		t.Fatalf("send scheduled forward dice: %v", err)
	}
	var deliveredMediaID int64
	if err := st.DB.QueryRow(`SELECT media_id FROM messages WHERE from_id=? AND to_id=? ORDER BY id DESC LIMIT 1`,
		alice.ID, carol.ID).Scan(&deliveredMediaID); err != nil {
		t.Fatalf("read delivered forward: %v", err)
	}
	delivered, err := loadDiceMedia(ctx, st, deliveredMediaID)
	if err != nil || delivered.Emoticon != "\U0001f3b0" || delivered.Value != origDice.Value {
		t.Fatalf("delivered forward dice = %+v, %v; want value %d", delivered, err, origDice.Value)
	}
}

func TestScheduledGroupDice(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()
	var diceIDs []int64
	t.Cleanup(func() {
		for _, id := range diceIDs {
			_, _ = f.st.DB.ExecContext(ctx, `DELETE FROM dice_media WHERE id=?`, id)
		}
		_, _ = f.st.DB.ExecContext(ctx, `DELETE FROM scheduled_messages WHERE owner_id IN (?,?,?)`, f.alice.ID, f.bob.ID, f.carol.ID)
	})

	if _, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSendMediaRequest{
		Peer: f.peer(), RandomID: 951, ScheduleDate: int(time.Now().Unix()) + 3600,
		Media: &tg.InputMediaDice{Emoticon: "\U0001f3b2"},
	}); err != nil {
		t.Fatalf("schedule group dice: %v", err)
	}
	var scheduledID int
	var mediaID int64
	if err := f.st.DB.QueryRow(
		`SELECT scheduled_id, media_id FROM scheduled_messages WHERE owner_id=? ORDER BY scheduled_id DESC LIMIT 1`,
		f.alice.ID).Scan(&scheduledID, &mediaID); err != nil {
		t.Fatalf("read scheduled group row: %v", err)
	}
	diceIDs = append(diceIDs, mediaID)
	if placeholder, err := loadDiceMedia(ctx, f.st, mediaID); err != nil || placeholder.Value != 0 {
		t.Fatalf("group placeholder = %#v, %v", placeholder, err)
	}
	if _, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSendScheduledMessagesRequest{
		Peer: f.peer(), ID: []int{scheduledID},
	}); err != nil {
		t.Fatalf("send group scheduled dice: %v", err)
	}
	var deliveredMediaID int64
	if err := f.st.DB.QueryRow(`SELECT media_id FROM messages WHERE to_id=? AND media_kind=? ORDER BY id DESC LIMIT 1`,
		f.groupID, database.MediaKindDice).Scan(&deliveredMediaID); err != nil {
		t.Fatalf("read delivered group message: %v", err)
	}
	if deliveredMediaID == mediaID || deliveredMediaID == 0 {
		t.Fatalf("group delivered media id = %d, want fresh row (placeholder %d)", deliveredMediaID, mediaID)
	}
	diceIDs = append(diceIDs, deliveredMediaID)
	rolled, err := loadDiceMedia(ctx, f.st, deliveredMediaID)
	if err != nil {
		t.Fatalf("load group delivered dice: %v", err)
	}
	if rolled.Emoticon != "\U0001f3b2" || rolled.Value < 1 || rolled.Value > 6 {
		t.Fatalf("group delivered dice = %+v, want value 1..6", rolled)
	}
}
