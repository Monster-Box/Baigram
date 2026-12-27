package rpc

import (
	"context"
	"testing"
	"time"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/mtp"

	"github.com/Monster-Box/Baigram/database"
)

func TestGetDifferenceDoesNotRevealHiddenEditsOrDeletes(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	ctx := context.Background()

	u := newTestUser(t, st, "DiffU")
	sender := newTestUser(t, st, "DiffS")

	visibleSess := newAuthTestSession(t)
	visibleSess.SetUserID(u.ID)
	visibleKey := normalizeKeyHex(visibleSess.AuthKey.AuthKeyIDHex())
	hiddenSess := newAuthTestSession(t)
	hiddenSess.SetUserID(u.ID)

	basePts, _, _, err := st.GetUserState(ctx, u.ID)
	if err != nil {
		t.Fatalf("user state: %v", err)
	}
	now := int(time.Now().Unix())
	sent, err := st.SendMessageExPts(ctx, database.SendMessageRequest{
		FromID: sender.ID, ToID: u.ID, Text: "restricted", Date: now,
		VisibleForAuthKeys: []string{visibleKey},
	})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	msgID := sent.Message.ID
	t.Cleanup(func() {
		c := context.Background()
		_, _ = st.DB.ExecContext(c, `DELETE FROM message_auth_key_visible WHERE message_id=?`, msgID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM message_auth_key_hidden WHERE message_id=?`, msgID)
	})

	assertNoLeak := func(label string) {
		t.Helper()
		out, ok := callRPCAs(t, d, hiddenSess, &tg.UpdatesGetDifferenceRequest{Pts: basePts}).(*tg.UpdatesDifference)
		if !ok {
			t.Fatalf("%s: difference type = %T", label, out)
		}
		if len(out.NewMessages) != 0 {
			t.Fatalf("%s: NewMessages = %d, want 0", label, len(out.NewMessages))
		}
		hasHidden := false
		for _, u := range out.Users {
			if tu, ok := u.(*tg.User); ok && tu.ID == sender.ID {
				hasHidden = true
			}
		}
		if hasHidden {
			t.Fatalf("%s: Users leaked peer %d of hidden message", label, sender.ID)
		}
		for _, upd := range out.OtherUpdates {
			switch v := upd.(type) {
			case *tg.UpdateDeleteMessages:
				for _, id := range v.Messages {
					if int64(id) == msgID {
						t.Fatalf("%s: leaked UpdateDeleteMessages for hidden id %d", label, id)
					}
				}
			case *tg.UpdateEditMessage:
				t.Fatalf("%s: leaked UpdateEditMessage for hidden message", label)
			case *tg.UpdateReadHistoryInbox:
				if v.Peer != nil && v.Peer.(*tg.PeerUser).UserID == sender.ID && v.MaxID == int(msgID) {
					t.Fatalf("%s: leaked UpdateReadHistoryInbox MaxID %d of hidden message", label, v.MaxID)
				}
			}
		}
	}
	assertNoLeak("after send")

	if _, _, err := st.MarkReadTx(ctx, u.ID, sender.ID, msgID, now+1); err != nil {
		t.Fatalf("mark read: %v", err)
	}
	assertNoLeak("after read")

	if _, _, _, err := st.EditMessage(ctx, msgID, sender.ID, "edited", true, nil, now+1, database.MessageEditFlags{}); err != nil {
		t.Fatalf("edit: %v", err)
	}
	assertNoLeak("after edit")

	if _, err := st.DeleteMessagesTx(database.WithMessageAuthKey(ctx, visibleKey), sender.ID, []int64{msgID}, true, now+2); err != nil {
		t.Fatalf("delete: %v", err)
	}
	assertNoLeak("after delete")
}

func TestGetDifferenceReadBoundaryClampsAtVisibleIDBelowBoundary(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	ctx := context.Background()

	u := newTestUser(t, st, "BoundU")
	sender := newTestUser(t, st, "BoundS")

	uVisSess := newAuthTestSession(t)
	uVisSess.SetUserID(u.ID)
	uVisKey := normalizeKeyHex(uVisSess.AuthKey.AuthKeyIDHex())
	uHiddenSess := newAuthTestSession(t)
	uHiddenSess.SetUserID(u.ID)
	senderHiddenSess := newAuthTestSession(t)
	senderHiddenSess.SetUserID(sender.ID)

	now := int(time.Now().Unix())
	send := func(text string, keys []string) int64 {
		t.Helper()
		res, err := st.SendMessageExPts(ctx, database.SendMessageRequest{
			FromID: sender.ID, ToID: u.ID, Text: text, Date: now,
			VisibleForAuthKeys: keys,
		})
		if err != nil {
			t.Fatalf("send %s: %v", text, err)
		}
		return res.Message.ID
	}
	mA := send("before hidden", nil)
	mB := send("hidden boundary", []string{uVisKey})
	mC := send("after hidden", nil)
	t.Cleanup(func() {
		c := context.Background()
		_, _ = st.DB.ExecContext(c, `DELETE FROM message_auth_key_visible WHERE message_id IN (?,?,?)`, mA, mB, mC)
		_, _ = st.DB.ExecContext(c, `DELETE FROM message_auth_key_hidden WHERE message_id IN (?,?,?)`, mA, mB, mC)
		_, _ = st.DB.ExecContext(c, `DELETE FROM messages WHERE id IN (?,?,?)`, mA, mB, mC)
		_, _ = st.DB.ExecContext(c, `DELETE FROM dialog_read WHERE owner_id IN (?,?)`, u.ID, sender.ID)
	})

	uBasePts, _, _, err := st.GetUserState(ctx, u.ID)
	if err != nil {
		t.Fatalf("u state: %v", err)
	}
	sBasePts, _, _, err := st.GetUserState(ctx, sender.ID)
	if err != nil {
		t.Fatalf("sender state: %v", err)
	}
	if _, _, err := st.MarkReadTx(ctx, u.ID, sender.ID, mB, now+1); err != nil {
		t.Fatalf("mark read: %v", err)
	}

	check := func(label string, sess *mtp.Session, basePts int, wantInbound *tg.UpdateReadHistoryInbox, wantOutbound bool) {
		t.Helper()
		out, ok := callRPCAs(t, d, sess, &tg.UpdatesGetDifferenceRequest{Pts: basePts}).(*tg.UpdatesDifference)
		if !ok {
			t.Fatalf("%s: difference type = %T", label, out)
		}
		var inbox *tg.UpdateReadHistoryInbox
		var outbox *tg.UpdateReadHistoryOutbox
		for _, upd := range out.OtherUpdates {
			switch v := upd.(type) {
			case *tg.UpdateReadHistoryInbox:
				inbox = v
			case *tg.UpdateReadHistoryOutbox:
				outbox = v
			}
		}
		if wantInbound != nil {
			if inbox == nil {
				t.Fatalf("%s: missing UpdateReadHistoryInbox", label)
			}
			if int64(inbox.MaxID) != mA {
				t.Fatalf("%s: UpdateReadHistoryInbox MaxID = %d, want %d (clamped at or below boundary %d, not later %d)", label, inbox.MaxID, mA, mB, mC)
			}
		}
		if wantOutbound {
			if outbox == nil {
				t.Fatalf("%s: missing UpdateReadHistoryOutbox", label)
			}
			if int64(outbox.MaxID) != mA {
				t.Fatalf("%s: UpdateReadHistoryOutbox MaxID = %d, want %d (clamped at or below boundary %d, not later %d)", label, outbox.MaxID, mA, mB, mC)
			}
		}
	}
	check("u hidden device inbox", uHiddenSess, uBasePts, &tg.UpdateReadHistoryInbox{}, false)
	check("sender hidden device outbox", senderHiddenSess, sBasePts, nil, true)
}
