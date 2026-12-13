package rpc

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

func TestGetPeerDialogsSelf(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	carol := newTestUser(t, st, "C")
	ctx := context.Background()

	if _, err := st.SendMessage(ctx, alice.ID, alice.ID, "note to self", int(time.Now().Unix())); err != nil {
		t.Fatalf("send self message: %v", err)
	}

	out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetPeerDialogsRequest{
		Peers: []tg.InputDialogPeerClass{
			&tg.InputDialogPeer{Peer: &tg.InputPeerSelf{}},
		},
	})
	pd, ok := out.(*tg.MessagesPeerDialogs)
	if !ok {
		t.Fatalf("getPeerDialogs returned %T", out)
	}
	if len(pd.Dialogs) != 1 || len(pd.Messages) != 1 {
		t.Fatalf("dialogs=%d messages=%d", len(pd.Dialogs), len(pd.Messages))
	}
	dialog, ok := pd.Dialogs[0].(*tg.Dialog)
	if !ok {
		t.Fatalf("dialog is %T", pd.Dialogs[0])
	}
	peer, ok := dialog.Peer.(*tg.PeerUser)
	if !ok || peer.UserID != alice.ID {
		t.Fatalf("dialog peer %#v", dialog.Peer)
	}
	userInUsers(t, pd.Users, alice.ID)

	out = callRPCAs(t, d, testSession(carol.ID), &tg.MessagesGetPeerDialogsRequest{
		Peers: []tg.InputDialogPeerClass{
			&tg.InputDialogPeer{Peer: &tg.InputPeerUser{UserID: alice.ID, AccessHash: alice.AccessHash}},
		},
	})
	foreign, ok := out.(*tg.MessagesPeerDialogs)
	if !ok {
		t.Fatalf("getPeerDialogs returned %T", out)
	}
	if len(foreign.Dialogs) != 0 || len(foreign.Messages) != 0 {
		t.Fatalf("carol saw alice dialog %#v", foreign)
	}
}

func TestEmptyDialogsStartupRPCs(t *testing.T) {
	st, err := database.Open(database.Config{
		MySQLHost: "127.0.0.1", MySQLPort: 3306, MySQLUser: "root",
		MySQLDatabase: "baigram_test",
		RedisHost:     "127.0.0.1", RedisPort: 6380, RedisDB: 9,
	})
	if err != nil {
		t.Skipf("local mysql/redis not available: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	ctx := context.Background()

	u, err := st.CreateUser(ctx, fmt.Sprintf("+86135%08d", randomPhoneSuffix(t)), "Empty", "Dialogs")
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	defer st.DB.ExecContext(ctx, `DELETE FROM user_state WHERE user_id=?`, u.ID)
	defer st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, u.ID)

	d := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.SetStore(st)
	sess := &mtp.Session{}
	sess.SetUserID(u.ID)

	dialogs, ok := callRPCAs(t, d, sess, &tg.MessagesGetDialogsRequest{
		OffsetPeer: &tg.InputPeerEmpty{}, Limit: 20,
	}).(*tg.MessagesDialogs)
	if !ok {
		t.Fatalf("getDialogs returned %T", callRPCAs(t, d, sess, &tg.MessagesGetDialogsRequest{
			OffsetPeer: &tg.InputPeerEmpty{}, Limit: 20,
		}))
	}
	if len(dialogs.Dialogs) != 0 || len(dialogs.Messages) != 0 || len(dialogs.Chats) != 0 {
		t.Fatalf("getDialogs should be empty: %#v", dialogs)
	}

	state, ok := callRPCAs(t, d, sess, &tg.UpdatesGetStateRequest{}).(*tg.UpdatesState)
	if !ok {
		t.Fatalf("getState returned %T", callRPCAs(t, d, sess, &tg.UpdatesGetStateRequest{}))
	}
	if state.Pts != 0 || state.Qts != 0 || state.Seq != 0 || state.UnreadCount != 0 {
		t.Fatalf("getState should be an empty state: %#v", state)
	}

	diff, ok := callRPCAs(t, d, sess, &tg.UpdatesGetDifferenceRequest{Pts: 0, Date: 0, Qts: 0}).(*tg.UpdatesDifferenceEmpty)
	if !ok {
		t.Fatalf("getDifference returned %T", callRPCAs(t, d, sess, &tg.UpdatesGetDifferenceRequest{}))
	}
	if diff.Seq != 0 {
		t.Fatalf("getDifference should be empty: %#v", diff)
	}
}
