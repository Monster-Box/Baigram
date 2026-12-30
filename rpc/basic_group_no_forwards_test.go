package rpc

import (
	"context"
	"testing"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func TestBasicGroupNoForwards(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "NFA")
	bob := newTestUser(t, st, "NFB")
	carol := newTestUser(t, st, "NFC")

	created, err := replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesCreateChatRequest{
		Title: "protected", Users: []tg.InputUserClass{&tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash}},
	})
	if err != nil {
		t.Fatalf("createChat: %v", err)
	}
	invited := created.(*tg.MessagesInvitedUsers)
	updates := invited.Updates.(*tg.Updates)
	var chat *tg.Chat
	for _, c := range updates.Chats {
		if c, ok := c.(*tg.Chat); ok {
			chat = c
			break
		}
	}
	if chat == nil {
		t.Fatal("createChat returned no chat")
	}
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM basic_group_invites WHERE chat_id=?`, -chat.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM basic_group_members WHERE chat_id=?`, -chat.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE to_id=?`, -chat.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM basic_groups WHERE id=?`, -chat.ID)
	})

	sendGroup := func(from *database.User, text string) *tg.Message {
		t.Helper()
		out, err := replyRPCErr(t, d, testSession(from.ID), &tg.MessagesSendMessageRequest{
			Peer: &tg.InputPeerChat{ChatID: chat.ID}, Message: text, RandomID: nextReplyRandom(),
		})
		if err != nil {
			t.Fatalf("sendMessage: %v", err)
		}
		msgs := updatesMessages(t, out)
		if len(msgs) != 1 {
			t.Fatalf("sendMessage returned %d messages", len(msgs))
		}
		return msgs[0]
	}
	before := sendGroup(bob, "before protection")
	if before.GetNoforwards() {
		t.Fatal("message before protection should be forwardable")
	}

	// Non-admin member cannot toggle content protection.
	_, err = replyRPCErr(t, d, testSession(bob.ID), &tg.MessagesToggleNoForwardsRequest{
		Peer: &tg.InputPeerChat{ChatID: chat.ID}, Enabled: true,
	})
	requireRPCError(t, err, "CHAT_ADMIN_REQUIRED")
	// Non-member cannot reach the group.
	_, err = replyRPCErr(t, d, testSession(carol.ID), &tg.MessagesToggleNoForwardsRequest{
		Peer: &tg.InputPeerChat{ChatID: chat.ID}, Enabled: true,
	})
	requireRPCError(t, err, "CHAT_ID_INVALID")

	toggle := func(from *database.User, enabled bool) {
		t.Helper()
		out, err := replyRPCErr(t, d, testSession(from.ID), &tg.MessagesToggleNoForwardsRequest{
			Peer: &tg.InputPeerChat{ChatID: chat.ID}, Enabled: enabled,
		})
		if err != nil {
			t.Fatalf("toggleNoForwards(%v): %v", enabled, err)
		}
		if _, ok := out.(*tg.Updates); !ok {
			t.Fatalf("toggleNoForwards returned %T", out)
		}
	}
	toggle(alice, true)

	fullOut, err := replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesGetFullChatRequest{ChatID: chat.ID})
	if err != nil {
		t.Fatalf("getFullChat: %v", err)
	}
	chatFromFull := func(out layerx.Out) *tg.Chat {
		t.Helper()
		for _, c := range out.(*tg.MessagesChatFull).Chats {
			if c, ok := c.(*tg.Chat); ok {
				return c
			}
		}
		t.Fatal("getFullChat returned no chat")
		return nil
	}
	fullChat := chatFromFull(fullOut)
	if !fullChat.GetNoforwards() {
		t.Fatal("chat.noforwards not set after enabling protection")
	}
	if fullChat.Version <= chat.Version {
		t.Fatalf("chat version did not bump: %d <= %d", fullChat.Version, chat.Version)
	}

	historyOut, err := replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesGetHistoryRequest{
		Peer: &tg.InputPeerChat{ChatID: chat.ID}, Limit: 10,
	})
	if err != nil {
		t.Fatalf("getHistory: %v", err)
	}
	history := historyOut.(*tg.MessagesMessagesSlice)
	found := false
	for _, m := range history.Messages {
		msg, ok := m.(*tg.Message)
		if !ok || msg.ID != int(before.ID) {
			continue
		}
		found = true
		if !msg.GetNoforwards() {
			t.Fatal("existing message was not retroactively marked noforwards")
		}
	}
	if !found {
		t.Fatal("message before protection missing from history")
	}

	after := sendGroup(bob, "during protection")
	if !after.GetNoforwards() {
		t.Fatal("message sent while protected is missing noforwards flag")
	}

	// Server-side forward restriction for both retroactive and live protected messages.
	for _, id := range []int{int(before.ID), int(after.ID)} {
		_, err := replyRPCErr(t, d, testSession(bob.ID), &tg.MessagesForwardMessagesRequest{
			FromPeer: &tg.InputPeerEmpty{}, ID: []int{id}, RandomID: []int64{nextReplyRandom()},
			ToPeer: peerOf(carol),
		})
		requireRPCError(t, err, "CHAT_FORWARDS_RESTRICTED")
	}

	toggle(alice, false)
	fullOut, err = replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesGetFullChatRequest{ChatID: chat.ID})
	if err != nil {
		t.Fatalf("getFullChat after disable: %v", err)
	}
	if fullChat = chatFromFull(fullOut); fullChat.GetNoforwards() {
		t.Fatal("chat.noforwards still set after disabling protection")
	}
	// Old messages remain protected, new ones are forwardable again.
	_, err = replyRPCErr(t, d, testSession(bob.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer: &tg.InputPeerEmpty{}, ID: []int{int(before.ID)}, RandomID: []int64{nextReplyRandom()},
		ToPeer: peerOf(carol),
	})
	requireRPCError(t, err, "CHAT_FORWARDS_RESTRICTED")
	reopened := sendGroup(bob, "after protection")
	if reopened.GetNoforwards() {
		t.Fatal("new message after disabling protection should be forwardable")
	}
	out, err := replyRPCErr(t, d, testSession(bob.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer: &tg.InputPeerEmpty{}, ID: []int{int(reopened.ID)}, RandomID: []int64{nextReplyRandom()},
		ToPeer: peerOf(carol),
	})
	if err != nil {
		t.Fatalf("forward after disable: %v", err)
	}
	if len(updatesMessages(t, out)) != 1 {
		t.Fatal("forward after disable did not deliver a message")
	}
}
