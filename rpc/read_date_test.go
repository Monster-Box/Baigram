package rpc

import (
	"context"
	"testing"
	"time"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func TestGetOutboxReadDate(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "ReadA")
	bob := newTestUser(t, st, "ReadB")
	carol := newTestUser(t, st, "ReadC")
	ctx := context.Background()

	msg, _, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: alice.ID, ToID: bob.ID, Text: "hello", Date: int(time.Now().Unix()),
	})
	if err != nil {
		t.Fatalf("send message: %v", err)
	}

	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesGetOutboxReadDateRequest{
		Peer: inputPeerOf(bob), MsgID: int(msg.ID),
	})
	requireRPCError(t, err, "MESSAGE_NOT_READ_YET")

	if _, err := callRPCAsErr(t, d, testSession(bob.ID), &tg.MessagesReadHistoryRequest{Peer: inputPeerOf(alice)}); err != nil {
		t.Fatalf("readHistory: %v", err)
	}

	out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesGetOutboxReadDateRequest{
		Peer: inputPeerOf(bob), MsgID: int(msg.ID),
	})
	if err != nil {
		t.Fatalf("getOutboxReadDate: %v", err)
	}
	read, ok := out.(*tg.OutboxReadDate)
	if !ok {
		t.Fatalf("result type %T", out)
	}
	if read.Date <= 0 {
		t.Fatalf("read date %d", read.Date)
	}

	_, err = callRPCAsErr(t, d, testSession(carol.ID), &tg.MessagesGetOutboxReadDateRequest{
		Peer: inputPeerOf(bob), MsgID: int(msg.ID),
	})
	requireRPCError(t, err, "MESSAGE_ID_INVALID")

	_, err = callRPCAsErr(t, d, testSession(bob.ID), &tg.MessagesGetOutboxReadDateRequest{
		Peer: inputPeerOf(alice), MsgID: int(msg.ID),
	})
	requireRPCError(t, err, "MESSAGE_ID_INVALID")

	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesGetOutboxReadDateRequest{
		Peer: inputPeerOf(bob), MsgID: 0,
	})
	requireRPCError(t, err, "MESSAGE_ID_INVALID")
}

func TestReadHistoryClampsMaxID(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "ReadD")
	bob := newTestUser(t, st, "ReadE")
	ctx := context.Background()

	msg, _, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: alice.ID, ToID: bob.ID, Text: "hello", Date: int(time.Now().Unix()),
	})
	if err != nil {
		t.Fatalf("send message: %v", err)
	}
	if _, err := callRPCAsErr(t, d, testSession(bob.ID), &tg.MessagesReadHistoryRequest{
		Peer: inputPeerOf(alice), MaxID: int(msg.ID) + 1000,
	}); err != nil {
		t.Fatalf("readHistory: %v", err)
	}
	inbox, _, err := st.ReadState(ctx, bob.ID, alice.ID)
	if err != nil {
		t.Fatalf("read state: %v", err)
	}
	if inbox != msg.ID {
		t.Fatalf("inbox watermark=%d, want %d", inbox, msg.ID)
	}
	_, outbox, err := st.ReadState(ctx, alice.ID, bob.ID)
	if err != nil {
		t.Fatalf("read state: %v", err)
	}
	if outbox != msg.ID {
		t.Fatalf("outbox watermark=%d, want %d", outbox, msg.ID)
	}
	date, found, err := st.OutboxReadDate(ctx, alice.ID, bob.ID, msg.ID)
	if err != nil {
		t.Fatalf("outbox read date: %v", err)
	}
	if !found || date == 0 {
		t.Fatalf("read date missing: found=%v date=%d", found, date)
	}
}
