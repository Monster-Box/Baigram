package rpc

import (
	"context"
	"testing"
	"time"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func TestBasicGroupReadParticipantsAndReceipts(t *testing.T) {
	f := newBasicGroupFixture(t)
	// Add carol so the group has three members (alice, bob, carol).
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesAddChatUserRequest{
		ChatID: f.chatID, UserID: &tg.InputUser{UserID: f.carol.ID, AccessHash: f.carol.AccessHash},
	}); err != nil {
		t.Fatalf("addChatUser: %v", err)
	}
	ctx := context.Background()
	msg := f.sendText(t, f.bob, "read me")

	// No one has read the message yet.
	out, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetMessageReadParticipantsRequest{
		Peer: f.peer(), MsgID: msg.ID,
	})
	if err != nil {
		t.Fatalf("getMessageReadParticipants: %v", err)
	}
	vec, ok := out.(*tg.ReadParticipantDateVector)
	if !ok || len(vec.Elems) != 0 {
		t.Fatalf("participants = %#v", out)
	}

	// Alice reads; bob's outbox advances immediately (any other member reading
	// marks the message as read in a basic group), even though carol has not.
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesReadHistoryRequest{
		Peer: f.peer(), MaxID: msg.ID,
	}); err != nil {
		t.Fatalf("alice readHistory: %v", err)
	}
	_, outbox, err := f.st.ReadState(ctx, f.bob.ID, f.groupID)
	if err != nil {
		t.Fatalf("ReadState: %v", err)
	}
	if outbox != int64(msg.ID) {
		t.Fatalf("bob outbox after first reader = %d, want %d", outbox, msg.ID)
	}
	diffOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.UpdatesGetDifferenceRequest{Pts: 0})
	if err != nil {
		t.Fatalf("getDifference: %v", err)
	}
	foundOutbox := false
	for _, u := range diffOut.(*tg.UpdatesDifference).OtherUpdates {
		if o, ok := u.(*tg.UpdateReadHistoryOutbox); ok && o.MaxID >= msg.ID {
			foundOutbox = true
		}
	}
	if !foundOutbox {
		t.Fatal("getDifference missing UpdateReadHistoryOutbox after first reader")
	}
	out, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetMessageReadParticipantsRequest{
		Peer: f.peer(), MsgID: msg.ID,
	})
	if err != nil {
		t.Fatalf("getMessageReadParticipants: %v", err)
	}
	vec, ok = out.(*tg.ReadParticipantDateVector)
	if !ok {
		t.Fatalf("participants type = %T", out)
	}
	if len(vec.Elems) != 1 || vec.Elems[0].UserID != f.alice.ID {
		t.Fatalf("participants after alice read = %+v, want only alice", vec.Elems)
	}

	// Carol reads; bob's outbox stays at msg.ID and both readers are listed.
	if _, err := replyRPCErr(t, f.d, testSession(f.carol.ID), &tg.MessagesReadHistoryRequest{
		Peer: f.peer(), MaxID: msg.ID,
	}); err != nil {
		t.Fatalf("carol readHistory: %v", err)
	}
	_, outbox, err = f.st.ReadState(ctx, f.bob.ID, f.groupID)
	if err != nil {
		t.Fatalf("ReadState: %v", err)
	}
	if outbox != int64(msg.ID) {
		t.Fatalf("bob outbox after all readers = %d, want %d", outbox, msg.ID)
	}
	out, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetMessageReadParticipantsRequest{
		Peer: f.peer(), MsgID: msg.ID,
	})
	if err != nil {
		t.Fatalf("getMessageReadParticipants: %v", err)
	}
	vec, ok = out.(*tg.ReadParticipantDateVector)
	if !ok {
		t.Fatalf("participants type = %T", out)
	}
	if len(vec.Elems) != 2 {
		t.Fatalf("participants = %+v, want alice and carol", vec.Elems)
	}
	got := map[int64]bool{}
	for _, p := range vec.Elems {
		got[p.UserID] = true
		if p.Date <= 0 {
			t.Fatalf("participant %d date = %d", p.UserID, p.Date)
		}
		if p.UserID == f.bob.ID {
			t.Fatalf("sender must not be listed as a reader: %+v", vec.Elems)
		}
	}
	if !got[f.alice.ID] || !got[f.carol.ID] {
		t.Fatalf("participants = %+v, want alice and carol", vec.Elems)
	}

	// Non-members are rejected without leaking the group.
	_, err = replyRPCErr(t, f.d, testSession(newTestUser(t, f.st, "ReadOutsider").ID), &tg.MessagesGetMessageReadParticipantsRequest{
		Peer: f.peer(), MsgID: msg.ID,
	})
	requireRPCError(t, err, "PEER_ID_INVALID")

	// Private peers are not supported by this method.
	_, err = replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesGetMessageReadParticipantsRequest{
		Peer: peerOf(f.bob), MsgID: msg.ID,
	})
	requireRPCError(t, err, "PEER_ID_INVALID")

	// Invalid and foreign message IDs are rejected.
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetMessageReadParticipantsRequest{
		Peer: f.peer(), MsgID: 0,
	})
	requireRPCError(t, err, "MSG_ID_INVALID")
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetMessageReadParticipantsRequest{
		Peer: f.peer(), MsgID: 999999999,
	})
	requireRPCError(t, err, "MSG_ID_INVALID")

	// Messages older than chat_read_mark_expire_period are rejected.
	if _, err := f.st.DB.ExecContext(ctx, `UPDATE messages SET date=? WHERE id=?`, int(time.Now().Unix())-readMarkExpirePeriod-1, msg.ID); err != nil {
		t.Fatalf("backdate message: %v", err)
	}
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetMessageReadParticipantsRequest{
		Peer: f.peer(), MsgID: msg.ID,
	})
	requireRPCError(t, err, "MSG_TOO_OLD")

	// Cleanup read marks created by this test.
	_, _ = f.st.DB.ExecContext(ctx, `DELETE FROM basic_group_read_events WHERE group_id=?`, f.groupID)
}

func TestBasicGroupReadHistoryLeavesCleanupToSweeper(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := t.Context()
	first := f.sendText(t, f.bob, "first")
	last := f.sendText(t, f.bob, "last")
	// Both advancing reads and retries must leave this expired event alone.
	stale := int(time.Now().Unix()) - readMarkExpirePeriod - 1
	if _, err := f.st.DB.ExecContext(ctx,
		`INSERT INTO basic_group_read_events (group_id,user_id,max_id,read_at) VALUES (?,?,0,?)`,
		f.groupID, f.alice.ID, stale); err != nil {
		t.Fatal(err)
	}
	var pts int
	for _, id := range []int{first.ID, first.ID, last.ID, last.ID, first.ID, last.ID, 0} {
		out, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesReadHistoryRequest{
			Peer: f.peer(), MaxID: id,
		})
		if err != nil {
			t.Fatalf("readHistory(%d): %v", id, err)
		}
		affected := out.(*tg.MessagesAffectedMessages)
		if affected.PtsCount != 1 || affected.Pts <= pts {
			t.Fatalf("readHistory(%d) = %+v, previous pts %d", id, affected, pts)
		}
		pts = affected.Pts
	}
	var count, earliest int
	if err := f.st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*), MIN(read_at) FROM basic_group_read_events WHERE group_id=? AND user_id=?`,
		f.groupID, f.alice.ID).Scan(&count, &earliest); err != nil {
		t.Fatal(err)
	}
	if count != 3 || earliest != stale {
		t.Fatalf("want stale event and two advances, got %d events, earliest %d", count, earliest)
	}
	inbox, _, err := f.st.ReadState(ctx, f.alice.ID, f.groupID)
	if err != nil || inbox != int64(last.ID) {
		t.Fatalf("inbox = %d, %v, want %d", inbox, err, last.ID)
	}
}

func TestBasicGroupReadParticipantsChatTooBig(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()
	msg := f.sendText(t, f.bob, "too many")
	// Fill the group past chat_read_mark_size_threshold with synthetic members.
	for i := 0; i < readMarkSizeThreshold; i++ {
		if _, err := f.st.DB.ExecContext(ctx,
			`INSERT INTO basic_group_members (chat_id,user_id,inviter_id,role,joined_at) VALUES (?,?,?,'member',?)`,
			f.groupID, 900000000+i, f.alice.ID, int(time.Now().Unix())); err != nil {
			t.Fatalf("insert synthetic member: %v", err)
		}
	}
	t.Cleanup(func() {
		_, _ = f.st.DB.ExecContext(ctx, `DELETE FROM basic_group_members WHERE chat_id=? AND user_id>=?`, f.groupID, 900000000)
	})
	_, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetMessageReadParticipantsRequest{
		Peer: f.peer(), MsgID: msg.ID,
	})
	requireRPCError(t, err, "CHAT_TOO_BIG")
	_ = database.BasicGroupReadMarkExpireSeconds
}
