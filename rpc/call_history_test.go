package rpc

import (
	"context"
	"testing"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
	"github.com/Monster-Box/Baigram/phone"
)

func addCallHistoryMessage(t *testing.T, st *database.Store, from, to *database.User, callID int64, reason phone.DiscardReason, duration int, video bool, date int) int64 {
	t.Helper()
	msg, _, _, err := st.AddServiceMessageEx(context.Background(), database.ServiceMessageRequest{
		FromID:     from.ID,
		ToID:       to.ID,
		Action:     database.ServiceActionPhoneCall,
		ActionInt:  encodePhoneCallServiceAction(phone.Call{DiscardReason: reason, Duration: duration, Video: video}),
		ActionLong: callID,
		Date:       date,
	})
	if err != nil {
		t.Fatalf("add call history message: %v", err)
	}
	return msg.ID
}

func searchCallHistoryMessages(t *testing.T, d *Dispatcher, sess *mtp.Session, req *tg.MessagesSearchRequest) ([]tg.MessageClass, int) {
	t.Helper()
	out := replyRPC(t, d, sess, req)
	switch v := out.(type) {
	case *tg.MessagesMessages:
		return v.Messages, len(v.Messages)
	case *tg.MessagesMessagesSlice:
		return v.Messages, v.Count
	default:
		t.Fatalf("messages.search result = %T", out)
		return nil, 0
	}
}

func callHistoryCallIDs(t *testing.T, msgs []tg.MessageClass) []int64 {
	t.Helper()
	ids := make([]int64, 0, len(msgs))
	for _, raw := range msgs {
		svc, ok := raw.(*tg.MessageService)
		if !ok {
			t.Fatalf("call history message = %T, want MessageService", raw)
		}
		action, ok := svc.Action.(*tg.MessageActionPhoneCall)
		if !ok {
			t.Fatalf("call history action = %T, want MessageActionPhoneCall", svc.Action)
		}
		ids = append(ids, action.CallID)
	}
	return ids
}

func TestPhoneCallHistorySearch(t *testing.T) {
	env := newPhoneTestEnv(t)
	ctx := context.Background()
	alice, bob, carol := env.caller, env.callee, env.other
	if _, err := env.st.SendMessage(ctx, alice.ID, bob.ID, "hello", 1700002000); err != nil {
		t.Fatalf("send text: %v", err)
	}
	addCallHistoryMessage(t, env.st, alice, bob, 9001, phone.DiscardReasonMissed, 0, false, 1700002001)
	addCallHistoryMessage(t, env.st, bob, alice, 9002, phone.DiscardReasonHangup, 30, true, 1700002002)
	addCallHistoryMessage(t, env.st, carol, alice, 9003, phone.DiscardReasonBusy, 0, false, 1700002003)

	// Global Calls tab: every private call visible to the viewer.
	msgs, count := searchCallHistoryMessages(t, env.d, env.callerSess, &tg.MessagesSearchRequest{
		Peer: &tg.InputPeerEmpty{}, Filter: &tg.InputMessagesFilterPhoneCalls{}, Limit: 50,
	})
	if count != 3 || len(msgs) != 3 {
		t.Fatalf("alice global call history count=%d len=%d, want 3", count, len(msgs))
	}
	if ids := callHistoryCallIDs(t, msgs); ids[0] != 9003 || ids[1] != 9002 || ids[2] != 9001 {
		t.Fatalf("alice call history ids = %v, want newest first [9003 9002 9001]", ids)
	}
	msgs, count = searchCallHistoryMessages(t, env.d, env.calleeSess, &tg.MessagesSearchRequest{
		Peer: &tg.InputPeerEmpty{}, Filter: &tg.InputMessagesFilterPhoneCalls{}, Limit: 50,
	})
	if count != 2 || len(msgs) != 2 {
		t.Fatalf("bob global call history count=%d len=%d, want 2", count, len(msgs))
	}
	// Missed tab: incoming calls with reason missed only.
	msgs, count = searchCallHistoryMessages(t, env.d, env.calleeSess, &tg.MessagesSearchRequest{
		Peer: &tg.InputPeerEmpty{}, Filter: &tg.InputMessagesFilterPhoneCalls{Missed: true}, Limit: 50,
	})
	if count != 1 || len(msgs) != 1 {
		t.Fatalf("bob missed call history count=%d len=%d, want 1", count, len(msgs))
	}
	if ids := callHistoryCallIDs(t, msgs); ids[0] != 9001 {
		t.Fatalf("bob missed ids = %v, want [9001]", ids)
	}
	msgs, count = searchCallHistoryMessages(t, env.d, env.callerSess, &tg.MessagesSearchRequest{
		Peer: &tg.InputPeerEmpty{}, Filter: &tg.InputMessagesFilterPhoneCalls{Missed: true}, Limit: 50,
	})
	if count != 0 || len(msgs) != 0 {
		t.Fatalf("alice missed call history count=%d len=%d, want 0 (outgoing missed is not a missed tab entry)", count, len(msgs))
	}

	// Peer-scoped call history (opening a dialog's Calls section).
	msgs, count = searchCallHistoryMessages(t, env.d, env.calleeSess, &tg.MessagesSearchRequest{
		Peer:   &tg.InputPeerUser{UserID: alice.ID, AccessHash: alice.AccessHash},
		Filter: &tg.InputMessagesFilterPhoneCalls{}, Limit: 50,
	})
	if count != 2 || len(msgs) != 2 {
		t.Fatalf("bob calls with alice count=%d len=%d, want 2", count, len(msgs))
	}
	msgs, count = searchCallHistoryMessages(t, env.d, env.calleeSess, &tg.MessagesSearchRequest{
		Peer:   &tg.InputPeerUser{UserID: carol.ID, AccessHash: carol.AccessHash},
		Filter: &tg.InputMessagesFilterPhoneCalls{}, Limit: 50,
	})
	if count != 0 || len(msgs) != 0 {
		t.Fatalf("bob calls with carol count=%d len=%d, want 0", count, len(msgs))
	}

	// Cross-user isolation: carol only sees calls she participated in.
	msgs, count = searchCallHistoryMessages(t, env.d, env.otherSess, &tg.MessagesSearchRequest{
		Peer: &tg.InputPeerEmpty{}, Filter: &tg.InputMessagesFilterPhoneCalls{}, Limit: 50,
	})
	if count != 1 || len(msgs) != 1 {
		t.Fatalf("carol global call history count=%d len=%d, want 1", count, len(msgs))
	}
	if ids := callHistoryCallIDs(t, msgs); ids[0] != 9003 {
		t.Fatalf("carol call history ids = %v, want [9003]", ids)
	}

	// Pagination.
	msgs, count = searchCallHistoryMessages(t, env.d, env.callerSess, &tg.MessagesSearchRequest{
		Peer: &tg.InputPeerEmpty{}, Filter: &tg.InputMessagesFilterPhoneCalls{}, Limit: 1,
	})
	if count != 3 || len(msgs) != 1 {
		t.Fatalf("alice page 1 count=%d len=%d, want count 3 len 1", count, len(msgs))
	}
	firstID := int(msgs[0].(*tg.MessageService).ID)
	msgs, count = searchCallHistoryMessages(t, env.d, env.callerSess, &tg.MessagesSearchRequest{
		Peer: &tg.InputPeerEmpty{}, Filter: &tg.InputMessagesFilterPhoneCalls{}, Limit: 2, OffsetID: firstID,
	})
	if count != 3 || len(msgs) != 2 {
		t.Fatalf("alice page 2 count=%d len=%d, want count 3 len 2", count, len(msgs))
	}

	// Unauthenticated caller is rejected.
	if _, err := replyRPCErr(t, env.d, testSession(0), &tg.MessagesSearchRequest{
		Peer: &tg.InputPeerEmpty{}, Filter: &tg.InputMessagesFilterPhoneCalls{}, Limit: 50,
	}); !isRPCError(err, 401, "AUTH_KEY_UNREGISTERED") {
		t.Fatalf("unauthenticated search err = %v, want AUTH_KEY_UNREGISTERED", err)
	}
}

func TestPhoneCallHistoryDelete(t *testing.T) {
	env := newPhoneTestEnv(t)
	ctx := context.Background()
	alice, bob := env.caller, env.callee
	if _, err := env.st.SendMessage(ctx, alice.ID, bob.ID, "keep me", 1700002000); err != nil {
		t.Fatalf("send text: %v", err)
	}
	addCallHistoryMessage(t, env.st, alice, bob, 9101, phone.DiscardReasonMissed, 0, false, 1700002001)
	addCallHistoryMessage(t, env.st, bob, alice, 9102, phone.DiscardReasonHangup, 15, false, 1700002002)

	firstOut, err := replyRPCErr(t, env.d, env.calleeSess, &tg.MessagesDeletePhoneCallHistoryRequest{})
	if err != nil {
		t.Fatalf("deletePhoneCallHistory: %v", err)
	}
	first := firstOut.(*tg.MessagesAffectedFoundMessages)
	if len(first.Messages) != 2 || first.Pts == 0 || first.Offset != 0 {
		t.Fatalf("delete result = %+v, want 2 messages, pts>0, offset 0", first)
	}
	msgs, count := searchCallHistoryMessages(t, env.d, env.calleeSess, &tg.MessagesSearchRequest{
		Peer: &tg.InputPeerEmpty{}, Filter: &tg.InputMessagesFilterPhoneCalls{}, Limit: 50,
	})
	if count != 0 || len(msgs) != 0 {
		t.Fatalf("bob call history after delete count=%d len=%d, want 0", count, len(msgs))
	}
	// Non-revoke delete leaves the peer's copy intact.
	_, count = searchCallHistoryMessages(t, env.d, env.callerSess, &tg.MessagesSearchRequest{
		Peer: &tg.InputPeerEmpty{}, Filter: &tg.InputMessagesFilterPhoneCalls{}, Limit: 50,
	})
	if count != 2 {
		t.Fatalf("alice call history after bob delete = %d, want 2", count)
	}
	// Normal text remains in bob's dialog with alice.
	histOut, err := replyRPCErr(t, env.d, env.calleeSess, &tg.MessagesGetHistoryRequest{
		Peer: &tg.InputPeerUser{UserID: alice.ID, AccessHash: alice.AccessHash}, Limit: 10,
	})
	if err != nil {
		t.Fatalf("getHistory: %v", err)
	}
	hist := histOut.(*tg.MessagesMessagesSlice)
	if len(hist.Messages) != 1 {
		t.Fatalf("bob history len=%d, want only the text message", len(hist.Messages))
	}
	if m, ok := hist.Messages[0].(*tg.Message); !ok || m.Message != "keep me" {
		t.Fatalf("bob remaining message = %#v", hist.Messages[0])
	}

	// Empty delete is a no-op.
	emptyOut, err := replyRPCErr(t, env.d, env.calleeSess, &tg.MessagesDeletePhoneCallHistoryRequest{})
	if err != nil {
		t.Fatalf("empty delete: %v", err)
	}
	empty := emptyOut.(*tg.MessagesAffectedFoundMessages)
	if len(empty.Messages) != 0 || empty.Offset != 0 {
		t.Fatalf("empty delete = %+v, want no messages", empty)
	}

	// Revoke deletes the message for both sides.
	addCallHistoryMessage(t, env.st, alice, bob, 9103, phone.DiscardReasonBusy, 0, false, 1700002003)
	revoke := &tg.MessagesDeletePhoneCallHistoryRequest{}
	revoke.SetRevoke(true)
	secondOut, err := replyRPCErr(t, env.d, env.calleeSess, revoke)
	if err != nil {
		t.Fatalf("revoke delete: %v", err)
	}
	second := secondOut.(*tg.MessagesAffectedFoundMessages)
	if len(second.Messages) != 1 || second.Pts == 0 {
		t.Fatalf("revoke delete = %+v, want 1 message and pts>0", second)
	}
	msgs, count = searchCallHistoryMessages(t, env.d, env.callerSess, &tg.MessagesSearchRequest{
		Peer: &tg.InputPeerEmpty{}, Filter: &tg.InputMessagesFilterPhoneCalls{}, Limit: 50,
	})
	if count != 2 || len(msgs) != 2 {
		t.Fatalf("alice call history after revoke count=%d len=%d, want 2", count, len(msgs))
	}
	if ids := callHistoryCallIDs(t, msgs); ids[0] == 9103 || ids[1] == 9103 {
		t.Fatalf("revoked call 9103 still visible: %v", ids)
	}
	if _, err := replyRPCErr(t, env.d, testSession(0), &tg.MessagesDeletePhoneCallHistoryRequest{}); !isRPCError(err, 401, "AUTH_KEY_UNREGISTERED") {
		t.Fatalf("unauthenticated delete err = %v, want AUTH_KEY_UNREGISTERED", err)
	}
}
