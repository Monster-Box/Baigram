package rpc

import (
	"context"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func hasUpdateDeleteForUser(pushes []capturedPush, userID int64, msgID int) bool {
	for _, p := range pushes {
		if p.userID != userID {
			continue
		}
		upd, ok := p.obj.(*tg.Updates)
		if !ok {
			continue
		}
		for _, item := range upd.Updates {
			if del, ok := item.(*tg.UpdateDeleteMessages); ok {
				for _, id := range del.Messages {
					if id == msgID {
						return true
					}
				}
			}
		}
	}
	return false
}

func groupPushPeerTTL(pushes []capturedPush, userID, chatID int64) (int, bool) {
	for _, p := range pushes {
		if p.userID != userID {
			continue
		}
		upd, ok := p.obj.(*tg.Updates)
		if !ok {
			continue
		}
		for _, item := range upd.Updates {
			if u, ok := item.(*tg.UpdatePeerHistoryTTL); ok {
				if pc, ok := u.Peer.(*tg.PeerChat); ok && pc.ChatID == chatID {
					return u.GetTTLPeriod()
				}
			}
		}
	}
	return 0, false
}

func TestBasicGroupSetHistoryTTL(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = f.st.DB.ExecContext(ctx, `DELETE FROM scheduled_messages WHERE peer_id=?`, f.groupID)
	})

	groupDialogTTL := func(viewerID int64) (int, bool) {
		out := callRPCAs(t, f.d, testSession(viewerID), &tg.MessagesGetDialogsRequest{
			OffsetPeer: &tg.InputPeerEmpty{}, Limit: 20,
		})
		var dialogs []tg.DialogClass
		switch v := out.(type) {
		case *tg.MessagesDialogs:
			dialogs = v.Dialogs
		case *tg.MessagesDialogsSlice:
			dialogs = v.Dialogs
		default:
			t.Fatalf("getDialogs returned %T", out)
		}
		for _, dc := range dialogs {
			dlg, ok := dc.(*tg.Dialog)
			if !ok {
				continue
			}
			if pc, ok := dlg.Peer.(*tg.PeerChat); ok && pc.ChatID == f.chatID {
				return dlg.GetTTLPeriod()
			}
		}
		t.Fatalf("group dialog %d missing from getDialogs", f.chatID)
		return 0, false
	}
	// Warm the dialog snapshot cache before changing the TTL.
	if ttl, ok := groupDialogTTL(f.bob.ID); ok || ttl != 0 {
		t.Fatalf("initial group dialog ttl=%d ok=%v, want unset", ttl, ok)
	}

	var pushes []capturedPush
	f.d.SetPusher(func(userID int64, obj bin.Object) int {
		pushes = append(pushes, capturedPush{userID: userID, obj: obj})
		return 1
	})

	out, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSetHistoryTTLRequest{
		Peer: f.peer(), Period: 86400,
	})
	if err != nil {
		t.Fatalf("setHistoryTTL group: %v", err)
	}
	updates, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("setHistoryTTL returned %T", out)
	}
	peerUpd := ttlPeerUpdate(t, updates.Updates)
	if peerUpd == nil {
		t.Fatalf("missing updatePeerHistoryTTL: %+v", updates.Updates)
	}
	if pc, ok := peerUpd.Peer.(*tg.PeerChat); !ok || pc.ChatID != f.chatID {
		t.Fatalf("updatePeerHistoryTTL peer=%#v, want chat %d", peerUpd.Peer, f.chatID)
	}
	if period, ok := peerUpd.GetTTLPeriod(); !ok || period != 86400 {
		t.Fatalf("updatePeerHistoryTTL period=%d ok=%v", period, ok)
	}
	action := ttlServiceAction(t, updates.Updates)
	if action == nil || action.Period != 86400 {
		t.Fatalf("missing messageActionSetMessagesTTL period=86400: %+v", updates.Updates)
	}
	if !hasChat(out, f.chatID) {
		t.Fatal("setHistoryTTL response missing group chat")
	}

	var stored int
	if err := f.st.DB.QueryRow(`SELECT ttl_period FROM basic_groups WHERE id=?`, f.groupID).Scan(&stored); err != nil {
		t.Fatalf("read group ttl: %v", err)
	}
	if stored != 86400 {
		t.Fatalf("stored group ttl_period=%d, want 86400", stored)
	}
	if period, ok := groupPushPeerTTL(pushes, f.bob.ID, f.chatID); !ok || period != 86400 {
		t.Fatalf("bob push ttl=%d ok=%v, want 86400", period, ok)
	}

	// Dialog exposes the group TTL to members, and the cached dialog snapshot
	// was invalidated for every member.
	if ttl, ok := dialogTTLFor(t, f.d, f.bob.ID, f.peer()); !ok || ttl != 86400 {
		t.Fatalf("bob dialog ttl=%d ok=%v, want 86400", ttl, ok)
	}
	if ttl, ok := groupDialogTTL(f.bob.ID); !ok || ttl != 86400 {
		t.Fatalf("bob getDialogs group ttl=%d ok=%v, want 86400", ttl, ok)
	}
	fullOut, err := callRPCAsErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetFullChatRequest{ChatID: f.chatID})
	if err != nil {
		t.Fatalf("bob getFullChat: %v", err)
	}
	messagesFull, ok := fullOut.(*tg.MessagesChatFull)
	if !ok {
		t.Fatalf("getFullChat returned %T", fullOut)
	}
	chatFull, ok := messagesFull.FullChat.(*tg.ChatFull)
	if !ok {
		t.Fatalf("fullChat is %T", messagesFull.FullChat)
	}
	if period, ok := chatFull.GetTTLPeriod(); !ok || period != 86400 {
		t.Fatalf("chatFull ttl=%d ok=%v, want 86400", period, ok)
	}

	// New group messages inherit the shared TTL and expire.
	before := int(time.Now().Unix())
	msg := f.sendText(t, f.bob, "auto delete me")
	if got, ok := msg.GetTTLPeriod(); !ok || got != 86400 {
		t.Fatalf("sent message ttl=%d ok=%v, want 86400", got, ok)
	}
	var ttlPeriod int
	var expiresAt int
	if err := f.st.DB.QueryRow(`SELECT ttl_period, expires_at FROM messages WHERE id=?`, msg.ID).Scan(&ttlPeriod, &expiresAt); err != nil {
		t.Fatalf("read message ttl: %v", err)
	}
	if ttlPeriod != 86400 {
		t.Fatalf("message ttl_period=%d, want 86400", ttlPeriod)
	}
	if expiresAt < before+86400 || expiresAt > int(time.Now().Unix())+86400 {
		t.Fatalf("message expires_at=%d, want about now+86400", expiresAt)
	}

	// Repeating the same period is a no-op.
	_, err = callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSetHistoryTTLRequest{
		Peer: f.peer(), Period: 86400,
	})
	requireRPCError(t, err, "CHAT_NOT_MODIFIED")

	// Non-members cannot read or change the group's TTL.
	_, err = callRPCAsErr(t, f.d, testSession(f.carol.ID), &tg.MessagesSetHistoryTTLRequest{
		Peer: f.peer(), Period: 172800,
	})
	requireRPCError(t, err, "CHAT_ID_INVALID")

	// Invalid periods are rejected with the official error.
	_, err = callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSetHistoryTTLRequest{
		Peer: f.peer(), Period: 60,
	})
	requireRPCError(t, err, "TTL_PERIOD_INVALID")

	// A regular member without ChangeInfo permission is rejected.
	if _, err := f.st.DB.Exec(`UPDATE basic_groups SET default_banned_rights=default_banned_rights|?, default_rights_until=0 WHERE id=?`,
		database.BasicGroupBanChangeInfo, f.groupID); err != nil {
		t.Fatalf("ban change info: %v", err)
	}
	_, err = callRPCAsErr(t, f.d, testSession(f.bob.ID), &tg.MessagesSetHistoryTTLRequest{
		Peer: f.peer(), Period: 172800,
	})
	requireRPCError(t, err, "CHAT_ADMIN_REQUIRED")

	// The owner keeps the right to change it.
	if _, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSetHistoryTTLRequest{
		Peer: f.peer(), Period: 172800,
	}); err != nil {
		t.Fatalf("owner setHistoryTTL after ban: %v", err)
	}

	// Disabling the timer clears it for subsequent messages.
	out, err = callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSetHistoryTTLRequest{
		Peer: f.peer(), Period: 0,
	})
	if err != nil {
		t.Fatalf("clear group ttl: %v", err)
	}
	clearUpdates, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("clear ttl returned %T", out)
	}
	if action := ttlServiceAction(t, clearUpdates.Updates); action == nil || action.Period != 0 {
		t.Fatalf("missing period=0 service action: %+v", clearUpdates.Updates)
	}
	msg2 := f.sendText(t, f.bob, "kept forever")
	if _, ok := msg2.GetTTLPeriod(); ok {
		t.Fatalf("message after clearing ttl still has ttl: %+v", msg2)
	}
	var ttl2, exp2 int
	if err := f.st.DB.QueryRow(`SELECT ttl_period, expires_at FROM messages WHERE id=?`, msg2.ID).Scan(&ttl2, &exp2); err != nil {
		t.Fatalf("read message ttl: %v", err)
	}
	if ttl2 != 0 || exp2 != 0 {
		t.Fatalf("message after clearing ttl ttl_period=%d expires_at=%d", ttl2, exp2)
	}
	if ttl, ok := dialogTTLFor(t, f.d, f.bob.ID, f.peer()); ok || ttl != 0 {
		t.Fatalf("dialog ttl after clear=%d ok=%v, want unset", ttl, ok)
	}
	fullOut, err = callRPCAsErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetFullChatRequest{ChatID: f.chatID})
	if err != nil {
		t.Fatalf("bob getFullChat after clear: %v", err)
	}
	clearedFull := fullOut.(*tg.MessagesChatFull).FullChat.(*tg.ChatFull)
	if period, ok := clearedFull.GetTTLPeriod(); ok || period != 0 {
		t.Fatalf("chatFull ttl after clear=%d ok=%v, want unset", period, ok)
	}
}

func TestBasicGroupExpiredMessageSweep(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = f.st.DB.ExecContext(ctx, `DELETE FROM scheduled_messages WHERE peer_id=?`, f.groupID)
	})

	if _, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSetHistoryTTLRequest{
		Peer: f.peer(), Period: 86400,
	}); err != nil {
		t.Fatalf("setHistoryTTL group: %v", err)
	}
	msg := f.sendText(t, f.alice, "expires soon")
	now := int(time.Now().Unix())
	if _, err := f.st.DB.Exec(`UPDATE messages SET expires_at=? WHERE id=?`, now-1, msg.ID); err != nil {
		t.Fatalf("force expire: %v", err)
	}

	alicePtsBefore, _, _, _ := f.st.GetUserState(ctx, f.alice.ID)
	bobPtsBefore, _, _, _ := f.st.GetUserState(ctx, f.bob.ID)

	var pushes []capturedPush
	f.d.SetPusher(func(userID int64, obj bin.Object) int {
		pushes = append(pushes, capturedPush{userID: userID, obj: obj})
		return 1
	})
	if _, err := f.d.SweepExpiredMessages(ctx); err != nil {
		t.Fatalf("SweepExpiredMessages: %v", err)
	}

	var n int
	if err := f.st.DB.QueryRow(`SELECT COUNT(*) FROM messages WHERE id=?`, msg.ID).Scan(&n); err != nil {
		t.Fatalf("count message: %v", err)
	}
	if n != 0 {
		t.Fatalf("expired group message still present")
	}
	if !hasUpdateDeleteForUser(pushes, f.alice.ID, msg.ID) {
		t.Fatalf("owner did not receive delete update: %#v", pushes)
	}
	if !hasUpdateDeleteForUser(pushes, f.bob.ID, msg.ID) {
		t.Fatalf("member did not receive delete update: %#v", pushes)
	}
	if hasUpdateDeleteForUser(pushes, f.carol.ID, msg.ID) {
		t.Fatalf("non-member received group delete update")
	}
	alicePtsAfter, _, _, _ := f.st.GetUserState(ctx, f.alice.ID)
	bobPtsAfter, _, _, _ := f.st.GetUserState(ctx, f.bob.ID)
	if alicePtsAfter <= alicePtsBefore {
		t.Fatalf("owner pts did not advance: before=%d after=%d", alicePtsBefore, alicePtsAfter)
	}
	if bobPtsAfter <= bobPtsBefore {
		t.Fatalf("member pts did not advance: before=%d after=%d", bobPtsBefore, bobPtsAfter)
	}
}

func TestBasicGroupTTLAppliesToScheduledMessage(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = f.st.DB.ExecContext(ctx, `DELETE FROM scheduled_messages WHERE peer_id=?`, f.groupID)
	})
	if _, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSetHistoryTTLRequest{
		Peer: f.peer(), Period: 86400,
	}); err != nil {
		t.Fatalf("setHistoryTTL group: %v", err)
	}
	now := int(time.Now().Unix())
	due, _, err := f.st.CreateScheduledMessage(ctx, database.CreateScheduledMessageRequest{
		OwnerID: f.alice.ID, PeerID: f.groupID, RandomID: nextReplyRandom(), Text: "ttl scheduled",
		ScheduleDate: now - 1, Date: now - 10,
	})
	if err != nil {
		t.Fatalf("create scheduled: %v", err)
	}
	if !f.d.dispatchScheduledOnce(ctx) {
		t.Fatal("dispatcher did not process due message")
	}
	state, sentID, _, _ := scheduledRow(t, f.st, f.alice.ID, due.ID)
	if state != database.ScheduledStateSent || sentID == 0 {
		t.Fatalf("row state=%s sent=%d", state, sentID)
	}
	var ttlPeriod, expiresAt int
	if err := f.st.DB.QueryRow(`SELECT ttl_period, expires_at FROM messages WHERE id=?`, sentID).Scan(&ttlPeriod, &expiresAt); err != nil {
		t.Fatalf("read scheduled message ttl: %v", err)
	}
	if ttlPeriod != 86400 || expiresAt <= now {
		t.Fatalf("scheduled group message ttl_period=%d expires_at=%d, want 86400 and future", ttlPeriod, expiresAt)
	}
}
