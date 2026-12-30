package rpc

import (
	"testing"

	"github.com/gotd/td/tg"
)

func userIDSet(users []tg.UserClass) map[int64]bool {
	out := make(map[int64]bool, len(users))
	for _, u := range users {
		if id, ok := tlUserID(u); ok {
			out[id] = true
		}
	}
	return out
}

// addCarol adds the fixture's third user so the group has a member that is
// not the sender or the viewer.
func (f *basicGroupFixture) addCarol(t *testing.T) {
	t.Helper()
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesAddChatUserRequest{
		ChatID: f.chatID,
		UserID: &tg.InputUser{UserID: f.carol.ID, AccessHash: f.carol.AccessHash},
	}); err != nil {
		t.Fatalf("addChatUser: %v", err)
	}
}

func TestBasicGroupUpdatesOnlyCarryReferencedUsers(t *testing.T) {
	f := newBasicGroupFixture(t)
	f.addCarol(t)

	// Bob sends a message; Alice (viewer) and Bob (sender) are referenced,
	// Carol is an unrelated member and must not be included.
	out := replyRPC(t, f.d, testSession(f.bob.ID), &tg.MessagesSendMessageRequest{
		Peer: f.peer(), Message: "hello group", RandomID: nextReplyRandom(),
	})
	updates, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("sendMessage result = %T", out)
	}
	users := userIDSet(updates.Users)
	if !users[f.bob.ID] {
		t.Fatalf("sendMessage users = %v, want sender/viewer bob", users)
	}
	if users[f.carol.ID] || users[f.alice.ID] {
		t.Fatalf("sendMessage users include unreferenced members: %v", users)
	}

	// History for Alice references only the message sender and viewer.
	histOut, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesGetHistoryRequest{
		Peer: f.peer(), Limit: 10,
	})
	if err != nil {
		t.Fatalf("getHistory: %v", err)
	}
	hist, ok := histOut.(*tg.MessagesMessagesSlice)
	if !ok {
		t.Fatalf("getHistory result = %T", histOut)
	}
	histUsers := userIDSet(hist.Users)
	if !histUsers[f.alice.ID] || !histUsers[f.bob.ID] {
		t.Fatalf("getHistory users = %v, want viewer and sender", histUsers)
	}
	if histUsers[f.carol.ID] {
		t.Fatalf("getHistory users include unrelated member carol: %v", histUsers)
	}

	// getPeerDialogs likewise only carries the viewer and top-message sender.
	peerOut, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesGetPeerDialogsRequest{
		Peers: []tg.InputDialogPeerClass{&tg.InputDialogPeer{Peer: f.peer()}},
	})
	if err != nil {
		t.Fatalf("getPeerDialogs: %v", err)
	}
	peerDialogs, ok := peerOut.(*tg.MessagesPeerDialogs)
	if !ok {
		t.Fatalf("getPeerDialogs result = %T", peerOut)
	}
	peerUsers := userIDSet(peerDialogs.Users)
	if !peerUsers[f.alice.ID] || !peerUsers[f.bob.ID] {
		t.Fatalf("getPeerDialogs users = %v, want viewer and sender", peerUsers)
	}
	if peerUsers[f.carol.ID] {
		t.Fatalf("getPeerDialogs users include unrelated member carol: %v", peerUsers)
	}
}

func TestMessagesGetPeerDialogsRejectsTooManyPeers(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	viewer := newTestUser(t, st, "GPD")

	peers := make([]tg.InputDialogPeerClass, maxPageSize+1)
	for i := range peers {
		peers[i] = &tg.InputDialogPeer{Peer: &tg.InputPeerChat{ChatID: 1}}
	}
	_, err := replyRPCErr(t, d, testSession(viewer.ID), &tg.MessagesGetPeerDialogsRequest{Peers: peers})
	requireRPCError(t, err, "LIMIT_INVALID")
}

func TestMessagesGetDialogsRespectsLimitWithBasicGroups(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	viewer := newTestUser(t, st, "GDL")
	other := newTestUser(t, st, "GDM")

	var chatIDs []int64
	for i := 0; i < 3; i++ {
		created, err := replyRPCErr(t, d, testSession(viewer.ID), &tg.MessagesCreateChatRequest{
			Title: "limit group",
			Users: []tg.InputUserClass{&tg.InputUser{UserID: other.ID, AccessHash: other.AccessHash}},
		})
		if err != nil {
			t.Fatalf("createChat: %v", err)
		}
		updates := created.(*tg.MessagesInvitedUsers).Updates.(*tg.Updates)
		for _, c := range updates.Chats {
			if c, ok := c.(*tg.Chat); ok {
				chatIDs = append(chatIDs, c.ID)
			}
		}
	}
	t.Cleanup(func() {
		for _, chatID := range chatIDs {
			_, _ = st.DB.Exec(`DELETE FROM basic_group_invites WHERE chat_id=?`, -chatID)
			_, _ = st.DB.Exec(`DELETE FROM basic_group_members WHERE chat_id=?`, -chatID)
			_, _ = st.DB.Exec(`DELETE FROM messages WHERE to_id=?`, -chatID)
			_, _ = st.DB.Exec(`DELETE FROM basic_groups WHERE id=?`, -chatID)
		}
	})
	if len(chatIDs) != 3 {
		t.Fatalf("created %d groups, want 3", len(chatIDs))
	}

	out, err := replyRPCErr(t, d, testSession(viewer.ID), &tg.MessagesGetDialogsRequest{OffsetPeer: &tg.InputPeerEmpty{}, Limit: 2})
	if err != nil {
		t.Fatalf("getDialogs: %v", err)
	}
	dialogs, ok := out.(*tg.MessagesDialogs)
	if !ok {
		t.Fatalf("getDialogs result = %T", out)
	}
	if len(dialogs.Dialogs) > 2 {
		t.Fatalf("getDialogs returned %d dialogs with limit 2", len(dialogs.Dialogs))
	}
	if len(dialogs.Dialogs) != 2 {
		t.Fatalf("getDialogs returned %d dialogs with limit 2 and 3 groups", len(dialogs.Dialogs))
	}
}
