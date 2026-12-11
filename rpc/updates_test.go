package rpc

import (
	"context"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
)

type pushedUpdate struct {
	uid int64
	upd *tg.Updates
}

func TestPtsMonotonicForBothUsers(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "PtsA")
	bob := newTestUser(t, st, "PtsB")
	ctx := context.Background()

	if _, _, _, err := d.sendPrivateMessage(ctx, st, alice.ID, bob, privateSend{text: "one", date: int(time.Now().Unix()), randomID: 8101}); err != nil {
		t.Fatalf("send one: %v", err)
	}
	if _, _, _, err := d.sendPrivateMessage(ctx, st, alice.ID, bob, privateSend{text: "two", date: int(time.Now().Unix()), randomID: 8102}); err != nil {
		t.Fatalf("send two: %v", err)
	}

	var aPts, bPts, aSeq int
	if err := st.DB.QueryRow(`SELECT pts FROM user_state WHERE user_id=?`, alice.ID).Scan(&aPts); err != nil {
		t.Fatalf("read alice pts: %v", err)
	}
	if err := st.DB.QueryRow(`SELECT pts FROM user_state WHERE user_id=?`, bob.ID).Scan(&bPts); err != nil {
		t.Fatalf("read bob pts: %v", err)
	}
	if err := st.DB.QueryRow(`SELECT seq FROM user_state WHERE user_id=?`, alice.ID).Scan(&aSeq); err != nil {
		t.Fatalf("read alice seq: %v", err)
	}
	if aPts != 2 || bPts != 2 {
		t.Fatalf("pts alice=%d bob=%d, want 2/2", aPts, bPts)
	}
	if aSeq != 0 {
		t.Fatalf("seq=%d, want 0", aSeq)
	}
	out := callRPCAs(t, d, testSession(alice.ID), &tg.UpdatesGetStateRequest{})
	state, ok := out.(*tg.UpdatesState)
	if !ok {
		t.Fatalf("getState returned %T", out)
	}
	if state.Seq != 0 {
		t.Fatalf("getState seq=%d, want 0", state.Seq)
	}
}

func TestReadHistoryPersistsAndPushes(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "ReadA")
	bob := newTestUser(t, st, "ReadB")
	ctx := context.Background()

	msg, _, _, err := d.sendPrivateMessage(ctx, st, alice.ID, bob, privateSend{text: "hello", date: int(time.Now().Unix()), randomID: 8201})
	if err != nil {
		t.Fatalf("send: %v", err)
	}

	var pushes []pushedUpdate
	d.SetPusher(func(userID int64, obj bin.Object) int {
		pushes = append(pushes, pushedUpdate{uid: userID, upd: obj.(*tg.Updates)})
		return 1
	})

	out, err := callRPCAsErr(t, d, testSession(bob.ID), &tg.MessagesReadHistoryRequest{Peer: inputPeerOf(alice)})
	if err != nil {
		t.Fatalf("readHistory: %v", err)
	}
	aff, ok := out.(*tg.MessagesAffectedMessages)
	if !ok || aff.PtsCount != 1 {
		t.Fatalf("readHistory returned %#v", out)
	}

	inbox, _, err := st.ReadState(ctx, bob.ID, alice.ID)
	if err != nil {
		t.Fatalf("read state: %v", err)
	}
	if inbox != msg.ID {
		t.Fatalf("read_inbox_max_id=%d, want %d", inbox, msg.ID)
	}
	unread, err := st.UnreadCount(ctx, bob.ID, alice.ID, inbox)
	if err != nil {
		t.Fatalf("unread: %v", err)
	}
	if unread != 0 {
		t.Fatalf("unread=%d, want 0", unread)
	}

	var outbox *tg.UpdateReadHistoryOutbox
	var inboxUpdate *tg.UpdateReadHistoryInbox
	for _, p := range pushes {
		for _, u := range p.upd.Updates {
			switch v := u.(type) {
			case *tg.UpdateReadHistoryOutbox:
				if p.uid == alice.ID {
					outbox = v
				}
			case *tg.UpdateReadHistoryInbox:
				if p.uid == bob.ID {
					inboxUpdate = v
				}
			}
		}
	}
	if outbox == nil || outbox.MaxID != int(msg.ID) {
		t.Fatalf("alice outbox update missing: %#v", pushes)
	}
	if inboxUpdate == nil || inboxUpdate.MaxID != int(msg.ID) {
		t.Fatalf("bob inbox update missing: %#v", pushes)
	}

	var bobPts int
	if err := st.DB.QueryRow(`SELECT pts FROM user_state WHERE user_id=?`, bob.ID).Scan(&bobPts); err != nil {
		t.Fatalf("read bob pts: %v", err)
	}
	if bobPts != 2 {
		t.Fatalf("bob pts=%d, want 2", bobPts)
	}
}

func TestDeleteMessagesOneWay(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "Del1A")
	bob := newTestUser(t, st, "Del1B")
	ctx := context.Background()

	msg, _, _, err := d.sendPrivateMessage(ctx, st, alice.ID, bob, privateSend{text: "secret", date: int(time.Now().Unix()), randomID: 8301})
	if err != nil {
		t.Fatalf("send: %v", err)
	}

	var pushes []pushedUpdate
	d.SetPusher(func(userID int64, obj bin.Object) int {
		pushes = append(pushes, pushedUpdate{uid: userID, upd: obj.(*tg.Updates)})
		return 1
	})

	out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesDeleteMessagesRequest{ID: []int{int(msg.ID)}})
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	aff, ok := out.(*tg.MessagesAffectedMessages)
	if !ok || aff.PtsCount != 1 {
		t.Fatalf("delete returned %#v", out)
	}

	if got := searchMessages(t, callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetHistoryRequest{Peer: inputPeerOf(bob), Limit: 10})); len(got) != 0 {
		t.Fatalf("alice still sees %d messages", len(got))
	}
	if got := searchMessages(t, callRPCAs(t, d, testSession(bob.ID), &tg.MessagesGetHistoryRequest{Peer: inputPeerOf(alice), Limit: 10})); len(got) != 1 {
		t.Fatalf("bob sees %d messages", len(got))
	}
	for _, p := range pushes {
		if p.uid == bob.ID {
			t.Fatalf("one-way delete pushed to peer: %#v", p.upd.Updates)
		}
	}
	var sawDelete bool
	for _, p := range pushes {
		if p.uid != alice.ID {
			continue
		}
		for _, u := range p.upd.Updates {
			if _, ok := u.(*tg.UpdateDeleteMessages); ok {
				sawDelete = true
			}
		}
	}
	if !sawDelete {
		t.Fatalf("viewer received no delete update: %#v", pushes)
	}
}

func TestDeleteMessagesTwoWay(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "Del2A")
	bob := newTestUser(t, st, "Del2B")
	ctx := context.Background()

	msg, _, _, err := d.sendPrivateMessage(ctx, st, alice.ID, bob, privateSend{text: "burn", date: int(time.Now().Unix()), randomID: 8401})
	if err != nil {
		t.Fatalf("send: %v", err)
	}

	var pushes []pushedUpdate
	d.SetPusher(func(userID int64, obj bin.Object) int {
		pushes = append(pushes, pushedUpdate{uid: userID, upd: obj.(*tg.Updates)})
		return 1
	})

	out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesDeleteMessagesRequest{ID: []int{int(msg.ID)}, Revoke: true})
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	aff, ok := out.(*tg.MessagesAffectedMessages)
	if !ok || aff.PtsCount != 1 {
		t.Fatalf("delete returned %#v", out)
	}

	if _, err := st.GetVisibleMessage(ctx, alice.ID, msg.ID); err == nil {
		t.Fatal("message row still visible to alice")
	}
	if _, err := st.GetVisibleMessage(ctx, bob.ID, msg.ID); err == nil {
		t.Fatal("message row still visible to bob")
	}

	var peerPushed, viewerPushed bool
	for _, p := range pushes {
		for _, u := range p.upd.Updates {
			if _, ok := u.(*tg.UpdateDeleteMessages); ok {
				if p.uid == bob.ID {
					peerPushed = true
				}
				if p.uid == alice.ID {
					viewerPushed = true
				}
			}
		}
	}
	if !peerPushed || !viewerPushed {
		t.Fatalf("two-way delete push missing: peer=%v viewer=%v %#v", peerPushed, viewerPushed, pushes)
	}
}

func TestDeleteMessagesCrossUserDenied(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "Del3A")
	bob := newTestUser(t, st, "Del3B")
	carol := newTestUser(t, st, "Del3C")
	ctx := context.Background()

	msg, _, _, err := d.sendPrivateMessage(ctx, st, alice.ID, bob, privateSend{text: "private", date: int(time.Now().Unix()), randomID: 8501})
	if err != nil {
		t.Fatalf("send: %v", err)
	}

	var pushes []pushedUpdate
	d.SetPusher(func(userID int64, obj bin.Object) int {
		pushes = append(pushes, pushedUpdate{uid: userID, upd: obj.(*tg.Updates)})
		return 1
	})

	out, err := callRPCAsErr(t, d, testSession(carol.ID), &tg.MessagesDeleteMessagesRequest{ID: []int{int(msg.ID)}, Revoke: true})
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	aff, ok := out.(*tg.MessagesAffectedMessages)
	if !ok || aff.PtsCount != 0 {
		t.Fatalf("cross-user delete returned %#v", out)
	}

	if _, err := st.GetVisibleMessage(ctx, alice.ID, msg.ID); err != nil {
		t.Fatalf("message was deleted for alice: %v", err)
	}
	if _, err := st.GetVisibleMessage(ctx, bob.ID, msg.ID); err != nil {
		t.Fatalf("message was deleted for bob: %v", err)
	}
	var carolPts int
	if err := st.DB.QueryRow(`SELECT COALESCE((SELECT pts FROM user_state WHERE user_id=?),0)`, carol.ID).Scan(&carolPts); err != nil {
		t.Fatalf("read carol pts: %v", err)
	}
	if carolPts != 0 {
		t.Fatalf("carol pts=%d, want 0", carolPts)
	}
	if len(pushes) != 0 {
		t.Fatalf("cross-user delete pushed updates: %#v", pushes)
	}
}
