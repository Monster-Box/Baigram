package rpc

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func TestPushCarriesMessageIDMapping(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	ctx := context.Background()
	alice := newTestUser(t, st, "PushA")
	time.Sleep(time.Millisecond)
	bob := newTestUser(t, st, "PushB")

	msg, _, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: alice.ID, ToID: bob.ID, Text: "push-test", Date: int(time.Now().Unix()),
		RandomID: 987654321,
	})
	if err != nil {
		t.Fatalf("send message: %v", err)
	}
	var pushed []bin.Object
	d.SetPusher(func(userID int64, obj bin.Object) int {
		pushed = append(pushed, obj)
		return 1
	})
	d.pushMessageNow(ctx, st, msg, alice.ID, int(msg.ID))
	if len(pushed) == 0 {
		t.Fatal("no push emitted")
	}
	updates, ok := pushed[0].(*tg.Updates)
	if !ok {
		t.Fatalf("push type %T", pushed[0])
	}
	found := false
	for _, update := range updates.Updates {
		if mapping, ok := update.(*tg.UpdateMessageID); ok {
			if mapping.ID == int(msg.ID) && mapping.RandomID == 987654321 {
				found = true
			}
		}
	}
	if !found {
		t.Fatalf("push missing updateMessageID: %#v", updates.Updates)
	}
}

func TestSendMediaInvertFlag(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "InvA")
	time.Sleep(time.Millisecond)
	bob := newTestUser(t, st, "InvB")
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM photos WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
	})

	fileID, parts := seedPhotoUpload(t, d, alice)
	out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(bob), RandomID: 9101, Message: "cap", InvertMedia: true,
		Media: &tg.InputMediaUploadedPhoto{File: &tg.InputFile{ID: fileID, Parts: parts}},
	})
	if err != nil {
		t.Fatalf("sendMedia: %v", err)
	}
	msgs := updatesMessages(t, out)
	if len(msgs) != 1 || !msgs[0].InvertMedia {
		t.Fatalf("echo invert flag: %#v", msgs)
	}
	var flags int
	if err := st.DB.QueryRow(`SELECT media_flags FROM messages WHERE from_id=? AND to_id=? ORDER BY id DESC LIMIT 1`,
		alice.ID, bob.ID).Scan(&flags); err != nil {
		t.Fatalf("read flags: %v", err)
	}
	if flags&database.MediaFlagInvert == 0 {
		t.Fatalf("stored invert flag missing: %d", flags)
	}
}

func TestEditRegularMessage(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "EditA")
	time.Sleep(time.Millisecond)
	bob := newTestUser(t, st, "EditB")
	ctx := context.Background()

	msg, _, _, err := d.sendPrivateMessage(ctx, st, alice.ID, bob, privateSend{
		text: "original", date: int(time.Now().Unix()),
	})
	if err != nil {
		t.Fatalf("send message: %v", err)
	}

	out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesEditMessageRequest{
		Peer: inputPeerOf(bob), ID: int(msg.ID), Message: "edited", InvertMedia: true,
	})
	if err != nil {
		t.Fatalf("edit message: %v", err)
	}
	updates, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("edit returned %T", out)
	}
	var edited *tg.Message
	for _, update := range updates.Updates {
		if v, ok := update.(*tg.UpdateEditMessage); ok {
			if m, ok := v.Message.(*tg.Message); ok {
				edited = m
			}
		}
	}
	if edited == nil || edited.Message != "edited" || !edited.InvertMedia {
		t.Fatalf("edited message: %#v", edited)
	}

	var text string
	var flags int
	if err := st.DB.QueryRow(`SELECT text, media_flags FROM messages WHERE id=?`, msg.ID).Scan(&text, &flags); err != nil {
		t.Fatalf("read edited row: %v", err)
	}
	if text != "edited" || flags&database.MediaFlagInvert == 0 {
		t.Fatalf("stored edit: text=%q flags=%d", text, flags)
	}

	hist, err := callRPCAsErr(t, d, testSession(bob.ID), &tg.MessagesGetHistoryRequest{
		Peer: inputPeerOf(alice), Limit: 10,
	})
	if err != nil {
		t.Fatalf("history: %v", err)
	}
	history := searchMessages(t, hist)
	if len(history) != 1 {
		t.Fatalf("history: %#v", hist)
	}
	if received, ok := history[0].(*tg.Message); !ok || received.Message != "edited" || !received.InvertMedia {
		t.Fatalf("history message: %#v", history[0])
	}

	if _, err := callRPCAsErr(t, d, testSession(bob.ID), &tg.MessagesEditMessageRequest{
		Peer: inputPeerOf(alice), ID: int(msg.ID), Message: "hijack",
	}); err == nil {
		t.Fatal("non-author edit must fail")
	} else {
		requireRPCError(t, err, "MESSAGE_AUTHOR_REQUIRED")
	}

	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesEditMessageRequest{
		Peer: inputPeerOf(bob), ID: 999999999, Message: "missing",
	}); err == nil {
		t.Fatal("missing message edit must fail")
	} else {
		requireRPCError(t, err, "MESSAGE_ID_INVALID")
	}
}

func TestEditWrongPeerDoesNotMutate(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "EditC")
	time.Sleep(time.Millisecond)
	bob := newTestUser(t, st, "EditD")
	time.Sleep(time.Millisecond)
	carol := newTestUser(t, st, "EditE")
	ctx := context.Background()

	msg, _, _, err := d.sendPrivateMessage(ctx, st, alice.ID, bob, privateSend{
		text: "keep", date: int(time.Now().Unix()),
	})
	if err != nil {
		t.Fatalf("send message: %v", err)
	}
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesEditMessageRequest{
		Peer: inputPeerOf(carol), ID: int(msg.ID), Message: "hacked", InvertMedia: true,
	}); err == nil {
		t.Fatal("wrong-peer edit must fail")
	} else {
		requireRPCError(t, err, "MESSAGE_ID_INVALID")
	}
	var text string
	var flags int
	if err := st.DB.QueryRow(`SELECT text, media_flags FROM messages WHERE id=?`, msg.ID).Scan(&text, &flags); err != nil {
		t.Fatalf("read row: %v", err)
	}
	if text != "keep" || flags&database.MediaFlagInvert != 0 {
		t.Fatalf("wrong-peer edit mutated the row: text=%q flags=%d", text, flags)
	}
}

func TestEditServiceMessageRejected(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "EditSvcA")
	time.Sleep(time.Millisecond)
	bob := newTestUser(t, st, "EditSvcB")
	ctx := context.Background()

	if _, err := st.SendMessage(ctx, alice.ID, bob.ID, "hello", int(time.Now().Unix())); err != nil {
		t.Fatalf("seed dialog: %v", err)
	}
	svc, _, _, err := st.AddServiceMessageEx(ctx, database.ServiceMessageRequest{
		FromID: alice.ID, ToID: bob.ID, Text: "🐱", Action: 0x123456, Date: int(time.Now().Unix()),
	})
	if err != nil {
		t.Fatalf("add service message: %v", err)
	}
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesEditMessageRequest{
		Peer: inputPeerOf(bob), ID: int(svc.ID), Message: "hacked",
	})
	requireRPCError(t, err, "MESSAGE_ID_INVALID")
	var text string
	if err := st.DB.QueryRowContext(ctx, `SELECT text FROM messages WHERE id=?`, svc.ID).Scan(&text); err != nil {
		t.Fatalf("read service message: %v", err)
	}
	if text != "🐱" {
		t.Fatalf("service message text mutated to %q", text)
	}
	// The store-level guard must reject service messages as well.
	if _, _, _, err := st.EditMessage(ctx, svc.ID, alice.ID, "hacked-db", true, nil, int(time.Now().Unix()), database.MessageEditFlags{}); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("EditMessage service error = %v, want sql.ErrNoRows", err)
	}
}
