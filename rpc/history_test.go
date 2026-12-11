package rpc

import (
	"context"
	"testing"
	"time"

	"github.com/gotd/td/tg"
)

func dialogByPeer(t *testing.T, out interface{}, peerID int64) *tg.Dialog {
	t.Helper()
	dlgs, ok := out.(*tg.MessagesDialogs)
	if !ok {
		t.Fatalf("getDialogs returned %T", out)
	}
	for _, dc := range dlgs.Dialogs {
		dlg, ok := dc.(*tg.Dialog)
		if !ok {
			continue
		}
		if p, ok := dlg.Peer.(*tg.PeerUser); ok && p.UserID == peerID {
			return dlg
		}
	}
	t.Fatalf("no dialog for peer %d in %#v", peerID, dlgs.Dialogs)
	return nil
}

func TestGetHistorySliceAndPagination(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "HistA")
	bob := newTestUser(t, st, "HistB")
	ctx := context.Background()

	one, _, _, err := d.sendPrivateMessage(ctx, st, alice.ID, bob, privateSend{text: "one", date: 1000, randomID: 8601})
	if err != nil {
		t.Fatalf("send one: %v", err)
	}
	two, _, _, err := d.sendPrivateMessage(ctx, st, alice.ID, bob, privateSend{text: "two", date: 2000, randomID: 8602})
	if err != nil {
		t.Fatalf("send two: %v", err)
	}
	three, _, _, err := d.sendPrivateMessage(ctx, st, alice.ID, bob, privateSend{text: "three", date: 3000, randomID: 8603})
	if err != nil {
		t.Fatalf("send three: %v", err)
	}

	slice, ok := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetHistoryRequest{Peer: inputPeerOf(bob), Limit: 10}).(*tg.MessagesMessagesSlice)
	if !ok {
		t.Fatalf("getHistory returned %T", slice)
	}
	if slice.Count != 3 || len(slice.Messages) != 3 {
		t.Fatalf("history count=%d len=%d", slice.Count, len(slice.Messages))
	}

	newer := searchMessages(t, callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetHistoryRequest{Peer: inputPeerOf(bob), MinID: int(one.ID), Limit: 10}))
	if len(newer) != 2 || newer[0].(*tg.Message).ID != int(two.ID) || newer[1].(*tg.Message).ID != int(three.ID) {
		t.Fatalf("min_id page %#v", newer)
	}

	offset := searchMessages(t, callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetHistoryRequest{Peer: inputPeerOf(bob), OffsetID: int(three.ID), Limit: 10}))
	if len(offset) != 2 || offset[0].(*tg.Message).ID != int(two.ID) {
		t.Fatalf("offset_id page %#v", offset)
	}

	byDate := searchMessages(t, callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetHistoryRequest{Peer: inputPeerOf(bob), OffsetDate: 2000, Limit: 10}))
	if len(byDate) != 1 || byDate[0].(*tg.Message).ID != int(one.ID) {
		t.Fatalf("offset_date page %#v", byDate)
	}

	dbMsgs, err := st.GetHistoryPage(ctx, alice.ID, bob.ID, 0, 0, 0, 10)
	if err != nil {
		t.Fatalf("history page: %v", err)
	}
	notMod, ok := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetHistoryRequest{Peer: inputPeerOf(bob), Limit: 10, Hash: historyHash(dbMsgs)}).(*tg.MessagesMessagesNotModified)
	if !ok || notMod.Count != 3 {
		t.Fatalf("hash should be not modified: %#v", notMod)
	}
}

func TestGetDialogsUnreadCounts(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "DlgA")
	bob := newTestUser(t, st, "DlgB")
	ctx := context.Background()

	if _, _, _, err := d.sendPrivateMessage(ctx, st, alice.ID, bob, privateSend{text: "a", date: int(time.Now().Unix()), randomID: 8701}); err != nil {
		t.Fatalf("send a: %v", err)
	}
	if _, _, _, err := d.sendPrivateMessage(ctx, st, alice.ID, bob, privateSend{text: "b", date: int(time.Now().Unix()), randomID: 8702}); err != nil {
		t.Fatalf("send b: %v", err)
	}

	bobDlg := dialogByPeer(t, callRPCAs(t, d, testSession(bob.ID), &tg.MessagesGetDialogsRequest{OffsetPeer: &tg.InputPeerEmpty{}, Limit: 10}), alice.ID)
	if bobDlg.UnreadCount != 2 {
		t.Fatalf("bob unread=%d, want 2", bobDlg.UnreadCount)
	}
	aliceDlg := dialogByPeer(t, callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetDialogsRequest{OffsetPeer: &tg.InputPeerEmpty{}, Limit: 10}), bob.ID)
	if aliceDlg.UnreadCount != 0 {
		t.Fatalf("alice unread=%d, want 0", aliceDlg.UnreadCount)
	}

	if _, err := callRPCAsErr(t, d, testSession(bob.ID), &tg.MessagesReadHistoryRequest{Peer: inputPeerOf(alice)}); err != nil {
		t.Fatalf("readHistory: %v", err)
	}
	bobDlg = dialogByPeer(t, callRPCAs(t, d, testSession(bob.ID), &tg.MessagesGetDialogsRequest{OffsetPeer: &tg.InputPeerEmpty{}, Limit: 10}), alice.ID)
	if bobDlg.UnreadCount != 0 {
		t.Fatalf("bob unread after read=%d, want 0", bobDlg.UnreadCount)
	}
}

func TestGetMessagesFillsEmpty(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "MsgA")
	bob := newTestUser(t, st, "MsgB")
	ctx := context.Background()

	msg, _, _, err := d.sendPrivateMessage(ctx, st, alice.ID, bob, privateSend{text: "hi", date: int(time.Now().Unix()), randomID: 8801})
	if err != nil {
		t.Fatalf("send: %v", err)
	}

	out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetMessagesRequest{
		ID: []tg.InputMessageClass{
			&tg.InputMessageID{ID: 999999999},
			&tg.InputMessageID{ID: int(msg.ID)},
		},
	})
	msgs, ok := out.(*tg.MessagesMessages)
	if !ok {
		t.Fatalf("getMessages returned %T", out)
	}
	if len(msgs.Messages) != 2 {
		t.Fatalf("messages=%d, want 2", len(msgs.Messages))
	}
	empty, ok := msgs.Messages[0].(*tg.MessageEmpty)
	if !ok || empty.ID != 999999999 {
		t.Fatalf("first should be messageEmpty: %#v", msgs.Messages[0])
	}
	real, ok := msgs.Messages[1].(*tg.Message)
	if !ok || real.ID != int(msg.ID) {
		t.Fatalf("second should be the message: %#v", msgs.Messages[1])
	}
}

func TestPeerIdInvalid(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "PeerA")
	bob := newTestUser(t, st, "PeerB")

	_, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: &tg.InputPeerUser{UserID: 0, AccessHash: 1}, Message: "x", RandomID: 8901,
	})
	requireRPCError(t, err, "PEER_ID_INVALID")

	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash + 1}, Message: "x", RandomID: 8902,
	})
	requireRPCError(t, err, "PEER_ID_INVALID")

	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: &tg.InputPeerChannel{ChannelID: 1, AccessHash: 1}, Message: "x", RandomID: 8903,
	})
	requireRPCError(t, err, "PEER_ID_INVALID")
}
