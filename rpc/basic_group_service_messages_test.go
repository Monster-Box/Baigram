package rpc

import (
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
)

func findServiceMessage(t *testing.T, out interface{}) *tg.MessageService {
	t.Helper()
	var updates []tg.UpdateClass
	switch v := out.(type) {
	case *tg.Updates:
		updates = v.Updates
	case *tg.MessagesInvitedUsers:
		updates = v.Updates.(*tg.Updates).Updates
	case *tg.MessagesChatInviteJoinResultOk:
		updates = v.Updates.(*tg.Updates).Updates
	case *tg.MessagesMessagesSlice:
		for _, m := range v.Messages {
			if svc, ok := m.(*tg.MessageService); ok {
				return svc
			}
		}
		return nil
	default:
		t.Fatalf("unexpected updates type %T", out)
	}
	for _, u := range updates {
		if nm, ok := u.(*tg.UpdateNewMessage); ok {
			if svc, ok := nm.Message.(*tg.MessageService); ok {
				return svc
			}
		}
	}
	return nil
}

func TestBasicGroupAddChatUserServiceMessage(t *testing.T) {
	f := newBasicGroupFixture(t)

	out, _ := callRPCAsWire(t, f.d, testSession(f.alice.ID), &tg.MessagesAddChatUserRequest{
		ChatID: f.chatID,
		UserID: &tg.InputUser{UserID: f.carol.ID, AccessHash: f.carol.AccessHash},
	})
	svc := findServiceMessage(t, out)
	if svc == nil {
		t.Fatal("addChatUser missing service message")
	}
	fromUser, ok := svc.FromID.(*tg.PeerUser)
	if !ok || fromUser.UserID != f.alice.ID {
		t.Fatalf("addChatUser service message = %+v, want from alice", svc)
	}
	action, ok := svc.Action.(*tg.MessageActionChatAddUser)
	if !ok || len(action.Users) != 1 || action.Users[0] != f.carol.ID {
		t.Fatalf("addChatUser action = %+v, want users=[carol]", svc.Action)
	}

	history := replyRPC(t, f.d, testSession(f.bob.ID), &tg.MessagesGetHistoryRequest{
		Peer: f.peer(), Limit: 10,
	})
	stored := findServiceMessage(t, history)
	if stored == nil || stored.ID != svc.ID {
		t.Fatalf("history missing invite service message %d: %+v", svc.ID, stored)
	}
}

func TestBasicGroupJoinByLinkServiceMessage(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := t.Context()

	invite, err := f.st.GetBasicGroupDefaultInvite(ctx, f.groupID)
	if err != nil || invite == nil {
		t.Fatalf("default invite: %v, %+v", err, invite)
	}
	out, _ := callRPCAsWire(t, f.d, testSession(f.carol.ID), &tg.MessagesImportChatInviteRequest{
		Hash: invite.Key,
	})
	svc := findServiceMessage(t, out)
	if svc == nil {
		t.Fatal("join-by-link missing service message")
	}
	fromUser, ok := svc.FromID.(*tg.PeerUser)
	if !ok || fromUser.UserID != f.carol.ID {
		t.Fatalf("join-by-link service message = %+v, want from carol", svc)
	}
	action, ok := svc.Action.(*tg.MessageActionChatJoinedByLink)
	if !ok || action.InviterID != f.alice.ID {
		t.Fatalf("join-by-link action = %+v, want inviter=alice", svc.Action)
	}

	history := replyRPC(t, f.d, testSession(f.bob.ID), &tg.MessagesGetHistoryRequest{
		Peer: f.peer(), Limit: 10,
	})
	stored := findServiceMessage(t, history)
	if stored == nil || stored.ID != svc.ID {
		t.Fatalf("history missing join service message %d: %+v", svc.ID, stored)
	}
}

func TestBasicGroupLeaveServiceMessage(t *testing.T) {
	f := newBasicGroupFixture(t)
	var pushed, kickedPushed *tg.Updates
	f.d.SetPusher(func(uid int64, obj bin.Object) int {
		if uid == f.alice.ID {
			pushed, _ = obj.(*tg.Updates)
		}
		if uid == f.bob.ID {
			kickedPushed, _ = obj.(*tg.Updates)
		}
		return 1
	})

	callRPCAsWire(t, f.d, testSession(f.bob.ID), &tg.MessagesDeleteChatUserRequest{
		ChatID: f.chatID, UserID: &tg.InputUser{UserID: f.bob.ID, AccessHash: f.bob.AccessHash},
	})
	if pushed == nil || kickedPushed == nil {
		t.Fatalf("missing leave updates: alice=%v bob=%v", pushed != nil, kickedPushed != nil)
	}
	svc := findServiceMessage(t, pushed)
	if svc == nil {
		t.Fatal("leave missing service message")
	}
	if kickedSvc := findServiceMessage(t, kickedPushed); kickedSvc == nil || kickedSvc.ID != svc.ID {
		t.Fatalf("leaver did not receive service message: %+v", kickedPushed)
	}
	var participantDelete bool
	for _, u := range kickedPushed.Updates {
		if _, ok := u.(*tg.UpdateChatParticipantDelete); ok {
			participantDelete = true
		}
	}
	if !participantDelete {
		t.Fatal("leaver did not receive UpdateChatParticipantDelete")
	}
	fromUser, ok := svc.FromID.(*tg.PeerUser)
	if !ok || fromUser.UserID != f.bob.ID {
		t.Fatalf("leave service message = %+v, want from bob", svc)
	}
	action, ok := svc.Action.(*tg.MessageActionChatDeleteUser)
	if !ok || action.UserID != f.bob.ID {
		t.Fatalf("leave action = %+v, want user_id=bob", svc.Action)
	}
	if _, _, err := f.st.GetBasicGroup(t.Context(), f.bob.ID, f.groupID); err == nil {
		t.Fatal("bob still a member after leaving")
	}
	history := replyRPC(t, f.d, testSession(f.alice.ID), &tg.MessagesGetHistoryRequest{
		Peer: f.peer(), Limit: 10,
	})
	stored := findServiceMessage(t, history)
	if stored == nil || stored.ID != svc.ID {
		t.Fatalf("history missing leave service message %d: %+v", svc.ID, stored)
	}
}

func TestBasicGroupKickServiceMessage(t *testing.T) {
	f := newBasicGroupFixture(t)
	var kickedPushed *tg.Updates
	f.d.SetPusher(func(uid int64, obj bin.Object) int {
		if uid == f.bob.ID {
			kickedPushed, _ = obj.(*tg.Updates)
		}
		return 1
	})

	out, _ := callRPCAsWire(t, f.d, testSession(f.alice.ID), &tg.MessagesDeleteChatUserRequest{
		ChatID: f.chatID, UserID: &tg.InputUser{UserID: f.bob.ID, AccessHash: f.bob.AccessHash},
	})
	svc := findServiceMessage(t, out)
	if svc == nil {
		t.Fatal("kick missing service message")
	}
	fromUser, ok := svc.FromID.(*tg.PeerUser)
	if !ok || fromUser.UserID != f.alice.ID {
		t.Fatalf("kick service message = %+v, want from alice", svc)
	}
	action, ok := svc.Action.(*tg.MessageActionChatDeleteUser)
	if !ok || action.UserID != f.bob.ID {
		t.Fatalf("kick action = %+v, want user_id=bob", svc.Action)
	}
	if kickedPushed == nil {
		t.Fatal("kicked user did not receive removal update")
	}
	kickedSvc := findServiceMessage(t, kickedPushed)
	if kickedSvc == nil || kickedSvc.ID != svc.ID {
		t.Fatalf("kicked user missing service message: %+v", kickedPushed)
	}
	if kickedAction, ok := kickedSvc.Action.(*tg.MessageActionChatDeleteUser); !ok || kickedAction.UserID != f.bob.ID {
		t.Fatalf("kicked user service action = %+v, want user_id=bob", kickedSvc.Action)
	}
	if len(kickedPushed.Chats) != 1 || !kickedPushed.Chats[0].(*tg.Chat).Left {
		t.Fatalf("kicked user chat projection must carry left=true: %+v", kickedPushed.Chats)
	}
}
