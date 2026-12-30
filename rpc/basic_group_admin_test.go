package rpc

import (
	"context"
	"encoding/binary"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func editChatAdmin(t *testing.T, f *basicGroupFixture, actor *database.User, target *database.User, isAdmin bool) error {
	t.Helper()
	_, err := replyRPCErr(t, f.d, testSession(actor.ID), &tg.MessagesEditChatAdminRequest{
		ChatID:  f.chatID,
		UserID:  &tg.InputUser{UserID: target.ID, AccessHash: target.AccessHash},
		IsAdmin: isAdmin,
	})
	return err
}

func TestBasicGroupOwnerPromotesAndDemotesAdmin(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()
	var pushed map[int64]*tg.Updates
	f.d.SetPusher(func(uid int64, obj bin.Object) int {
		if u, ok := obj.(*tg.Updates); ok {
			pushed[uid] = u
		}
		return 1
	})
	pushed = map[int64]*tg.Updates{}

	out, wire := callRPCAsWire(t, f.d, testSession(f.alice.ID), &tg.MessagesEditChatAdminRequest{
		ChatID:  f.chatID,
		UserID:  &tg.InputUser{UserID: f.bob.ID, AccessHash: f.bob.AccessHash},
		IsAdmin: true,
	})
	if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("promote result = %T, want *tg.BoolTrue", out)
	}
	if len(wire) < 4 || binary.LittleEndian.Uint32(wire[:4]) != tg.BoolTrueTypeID {
		t.Fatalf("promote wire result = %x, want BoolTrue", wire)
	}
	group, members, err := f.st.GetBasicGroup(ctx, f.bob.ID, f.groupID)
	if err != nil {
		t.Fatalf("GetBasicGroup: %v", err)
	}
	if role := basicGroupMemberRole(members, f.bob.ID); role != "admin" {
		t.Fatalf("bob role = %q, want admin", role)
	}
	if group.Version < 2 {
		t.Fatalf("group version = %d, want bumped", group.Version)
	}

	for _, uid := range []int64{f.alice.ID, f.bob.ID} {
		upd := pushed[uid]
		if upd == nil {
			t.Fatalf("no promote update pushed to %d", uid)
		}
		var participantAdmin *tg.UpdateChatParticipantAdmin
		for _, u := range upd.Updates {
			if pa, ok := u.(*tg.UpdateChatParticipantAdmin); ok {
				participantAdmin = pa
			}
		}
		if participantAdmin == nil {
			t.Fatalf("user %d push missing UpdateChatParticipantAdmin: %#v", uid, upd.Updates)
		}
		if participantAdmin.ChatID != f.chatID || participantAdmin.UserID != f.bob.ID || !participantAdmin.IsAdmin || participantAdmin.Version != group.Version {
			t.Fatalf("user %d participant admin update = %+v", uid, participantAdmin)
		}
	}

	fullOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetFullChatRequest{ChatID: f.chatID})
	if err != nil {
		t.Fatalf("getFullChat as promoted admin: %v", err)
	}
	full := fullOut.(*tg.MessagesChatFull)
	chat := full.Chats[0].(*tg.Chat)
	rights, ok := chat.GetAdminRights()
	if !ok || !rights.DeleteMessages || rights.AddAdmins {
		t.Fatalf("promoted admin chat rights = %+v (ok=%v)", rights, ok)
	}
	participants := full.FullChat.(*tg.ChatFull).Participants.(*tg.ChatParticipants)
	adminFound := false
	for _, p := range participants.Participants {
		if _, ok := p.(*tg.ChatParticipantAdmin); ok {
			adminFound = true
		}
	}
	if !adminFound {
		t.Fatalf("getFullChat participants missing admin: %#v", participants.Participants)
	}

	pushed = map[int64]*tg.Updates{}
	out, err = replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesEditChatAdminRequest{
		ChatID:  f.chatID,
		UserID:  &tg.InputUser{UserID: f.bob.ID, AccessHash: f.bob.AccessHash},
		IsAdmin: false,
	})
	if err != nil {
		t.Fatalf("demote: %v", err)
	}
	if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("demote result = %T, want *tg.BoolTrue", out)
	}
	_, members, err = f.st.GetBasicGroup(ctx, f.alice.ID, f.groupID)
	if err != nil {
		t.Fatalf("GetBasicGroup: %v", err)
	}
	if role := basicGroupMemberRole(members, f.bob.ID); role != "member" {
		t.Fatalf("bob role after demote = %q, want member", role)
	}
	if pushed[f.bob.ID] == nil {
		t.Fatal("demote update not pushed to bob")
	}
}

func TestBasicGroupChatAdminRightsManageStoriesAndRanks(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()
	if err := f.st.SetBasicGroupAdmin(ctx, f.alice.ID, f.groupID, f.bob.ID, true); err != nil {
		t.Fatalf("SetBasicGroupAdmin: %v", err)
	}
	chatFor := func(userID int64) *tg.Chat {
		t.Helper()
		out, err := replyRPCErr(t, f.d, testSession(userID), &tg.MessagesGetFullChatRequest{ChatID: f.chatID})
		if err != nil {
			t.Fatalf("getFullChat as %d: %v", userID, err)
		}
		return out.(*tg.MessagesChatFull).Chats[0].(*tg.Chat)
	}

	ownerRights, ok := chatFor(f.alice.ID).GetAdminRights()
	if !ok {
		t.Fatal("owner chat has no admin rights")
	}
	adminRights, ok := chatFor(f.bob.ID).GetAdminRights()
	if !ok {
		t.Fatal("admin chat has no admin rights")
	}
	for name, rights := range map[string]tg.ChatAdminRights{"owner": ownerRights, "admin": adminRights} {
		if !rights.ManageRanks || !rights.PostStories || !rights.EditStories || !rights.DeleteStories || !rights.ManageCall {
			t.Fatalf("%s admin rights = %+v, want manage_ranks/stories/manage_call", name, rights)
		}
	}
	if !ownerRights.AddAdmins {
		t.Fatal("owner admin rights missing add_admins")
	}
	if adminRights.AddAdmins {
		t.Fatal("promoted admin must not have add_admins")
	}
	// A regular member must not receive admin rights.
	// f.carol is not a member, so demote bob and check bob as a regular member.
	if err := f.st.SetBasicGroupAdmin(ctx, f.alice.ID, f.groupID, f.bob.ID, false); err != nil {
		t.Fatalf("SetBasicGroupAdmin demote: %v", err)
	}
	if rights, ok := chatFor(f.bob.ID).GetAdminRights(); ok {
		t.Fatalf("regular member chat admin rights = %+v, want none", rights)
	}
}

func TestBasicGroupAdminPromotionAuthorization(t *testing.T) {
	f := newBasicGroupFixture(t)

	// Regular member cannot promote or demote anyone.
	requireRPCError(t, editChatAdmin(t, f, f.bob, f.bob, true), "CHAT_ADMIN_REQUIRED")
	requireRPCError(t, editChatAdmin(t, f, f.bob, f.alice, false), "CHAT_ADMIN_REQUIRED")
	// Non-member cannot touch the group.
	requireRPCError(t, editChatAdmin(t, f, f.carol, f.bob, true), "USER_NOT_PARTICIPANT")
	// Owner cannot promote a non-member or demote themselves.
	requireRPCError(t, editChatAdmin(t, f, f.alice, f.carol, true), "USER_NOT_PARTICIPANT")
	requireRPCError(t, editChatAdmin(t, f, f.alice, f.alice, false), "CHAT_ADMIN_REQUIRED")

	// After promotion, an admin still cannot promote or demote (only the creator can).
	if err := f.st.SetBasicGroupAdmin(context.Background(), f.alice.ID, f.groupID, f.bob.ID, true); err != nil {
		t.Fatalf("SetBasicGroupAdmin: %v", err)
	}
	requireRPCError(t, editChatAdmin(t, f, f.bob, f.alice, false), "CHAT_ADMIN_REQUIRED")
	requireRPCError(t, editChatAdmin(t, f, f.bob, f.bob, false), "CHAT_ADMIN_REQUIRED")
}

func editParticipantRank(t *testing.T, f *basicGroupFixture, actor, target *database.User, rank string) (layerx.Out, error) {
	t.Helper()
	return replyRPCErr(t, f.d, testSession(actor.ID), &tg.MessagesEditChatParticipantRankRequest{
		Peer:        f.peer(),
		Participant: &tg.InputPeerUser{UserID: target.ID, AccessHash: target.AccessHash},
		Rank:        rank,
	})
}

func TestBasicGroupEditParticipantRank(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()
	if err := f.st.SetBasicGroupAdmin(ctx, f.alice.ID, f.groupID, f.bob.ID, true); err != nil {
		t.Fatalf("promote: %v", err)
	}
	pushed := map[int64]*tg.Updates{}
	f.d.SetPusher(func(uid int64, obj bin.Object) int {
		if u, ok := obj.(*tg.Updates); ok {
			pushed[uid] = u
		}
		return 1
	})

	out, wire := callRPCAsWire(t, f.d, testSession(f.alice.ID), &tg.MessagesEditChatParticipantRankRequest{
		Peer:        f.peer(),
		Participant: &tg.InputPeerUser{UserID: f.bob.ID, AccessHash: f.bob.AccessHash},
		Rank:        "  Co-Owner  ",
	})
	if len(wire) == 0 {
		t.Fatal("editChatParticipantRank wire result is empty")
	}
	updates, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("result = %T, want *tg.Updates", out)
	}
	var rankUpdate *tg.UpdateChatParticipantRank
	for _, u := range updates.Updates {
		if ru, ok := u.(*tg.UpdateChatParticipantRank); ok {
			rankUpdate = ru
		}
	}
	if rankUpdate == nil {
		t.Fatalf("result missing UpdateChatParticipantRank: %#v", updates.Updates)
	}
	if rankUpdate.ChatID != f.chatID || rankUpdate.UserID != f.bob.ID || rankUpdate.Rank != "Co-Owner" || rankUpdate.Version == 0 {
		t.Fatalf("rank update = %+v", rankUpdate)
	}
	if pushed[f.bob.ID] == nil {
		t.Fatal("rank update not pushed to bob")
	}

	// Messages sent by a ranked member carry from_rank, both in updates and history.
	sent := f.sendText(t, f.bob, "with rank")
	if rank, ok := sent.GetFromRank(); !ok || rank != "Co-Owner" {
		t.Fatalf("sent message from_rank = %q (ok=%v), want Co-Owner", rank, ok)
	}
	histOut, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesGetHistoryRequest{Peer: f.peer(), Limit: 10})
	if err != nil {
		t.Fatalf("getHistory: %v", err)
	}
	var histMsgs []tg.MessageClass
	switch h := histOut.(type) {
	case *tg.MessagesMessages:
		histMsgs = h.Messages
	case *tg.MessagesMessagesSlice:
		histMsgs = h.Messages
	default:
		t.Fatalf("getHistory result = %T", histOut)
	}
	found := false
	for _, mc := range histMsgs {
		m, ok := mc.(*tg.Message)
		if !ok || m.ID != sent.ID {
			continue
		}
		found = true
		if rank, ok := m.GetFromRank(); !ok || rank != "Co-Owner" {
			t.Fatalf("history message from_rank = %q (ok=%v), want Co-Owner", rank, ok)
		}
	}
	if !found {
		t.Fatal("sent message missing from history")
	}

	fullOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetFullChatRequest{ChatID: f.chatID})
	if err != nil {
		t.Fatalf("getFullChat: %v", err)
	}
	participants := fullOut.(*tg.MessagesChatFull).FullChat.(*tg.ChatFull).Participants.(*tg.ChatParticipants)
	var gotRank string
	for _, p := range participants.Participants {
		if admin, ok := p.(*tg.ChatParticipantAdmin); ok && admin.UserID == f.bob.ID {
			gotRank, _ = admin.GetRank()
		}
	}
	if gotRank != "Co-Owner" {
		t.Fatalf("getFullChat admin rank = %q, want Co-Owner", gotRank)
	}

	// The owner can set their own rank; it is exposed on ChatParticipantCreator.
	if _, err := editParticipantRank(t, f, f.alice, f.alice, "Founder"); err != nil {
		t.Fatalf("owner self rank: %v", err)
	}
	fullOut, err = replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesGetFullChatRequest{ChatID: f.chatID})
	if err != nil {
		t.Fatalf("getFullChat owner: %v", err)
	}
	participants = fullOut.(*tg.MessagesChatFull).FullChat.(*tg.ChatFull).Participants.(*tg.ChatParticipants)
	creatorRank := ""
	for _, p := range participants.Participants {
		if creator, ok := p.(*tg.ChatParticipantCreator); ok && creator.UserID == f.alice.ID {
			creatorRank, _ = creator.GetRank()
		}
	}
	if creatorRank != "Founder" {
		t.Fatalf("getFullChat creator rank = %q, want Founder", creatorRank)
	}

	// Clearing the rank removes the optional field.
	if _, err := editParticipantRank(t, f, f.alice, f.bob, ""); err != nil {
		t.Fatalf("clear rank: %v", err)
	}
	fullOut, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetFullChatRequest{ChatID: f.chatID})
	if err != nil {
		t.Fatalf("getFullChat cleared: %v", err)
	}
	participants = fullOut.(*tg.MessagesChatFull).FullChat.(*tg.ChatFull).Participants.(*tg.ChatParticipants)
	for _, p := range participants.Participants {
		if admin, ok := p.(*tg.ChatParticipantAdmin); ok && admin.UserID == f.bob.ID {
			if rank, ok := admin.GetRank(); ok {
				t.Fatalf("cleared rank still present: %q", rank)
			}
		}
	}

	cleared := f.sendText(t, f.bob, "after clear")
	if rank, ok := cleared.GetFromRank(); ok || rank != "" {
		t.Fatalf("cleared-rank message from_rank = %q (ok=%v), want absent", rank, ok)
	}

	// Validation: length limit and emojis.
	_, err = editParticipantRank(t, f, f.alice, f.bob, "12345678901234567")
	requireRPCError(t, err, "ADMIN_RANK_INVALID")
	_, err = editParticipantRank(t, f, f.alice, f.bob, "VIP 😎")
	requireRPCError(t, err, "ADMIN_RANK_EMOJI_NOT_ALLOWED")
}

func TestBasicGroupEditParticipantRankAuthorization(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()

	// A regular member may set their own rank by default.
	if _, err := editParticipantRank(t, f, f.bob, f.bob, "Student"); err != nil {
		t.Fatalf("self rank: %v", err)
	}
	// But cannot change someone else's rank.
	_, err := editParticipantRank(t, f, f.bob, f.alice, "Boss")
	requireRPCError(t, err, "CHAT_ADMIN_REQUIRED")
	_, err = editParticipantRank(t, f, f.bob, f.carol, "Guest")
	requireRPCError(t, err, "USER_NOT_PARTICIPANT")
	// Non-members cannot touch the group.
	_, err = editParticipantRank(t, f, f.carol, f.bob, "X")
	requireRPCError(t, err, "CHAT_ID_INVALID")
	// The owner cannot set a rank for a non-member.
	_, err = editParticipantRank(t, f, f.alice, f.carol, "X")
	requireRPCError(t, err, "USER_NOT_PARTICIPANT")

	// Editing own rank is blocked when the group forbids edit_rank.
	if err := f.st.SetBasicGroupDefaultBannedRights(ctx, f.alice.ID, f.groupID, database.BasicGroupBanEditRank, 0); err != nil {
		t.Fatalf("ban edit_rank: %v", err)
	}
	_, err = editParticipantRank(t, f, f.bob, f.bob, "Student")
	requireRPCError(t, err, "CHAT_WRITE_FORBIDDEN")
	if err := f.st.SetBasicGroupDefaultBannedRights(ctx, f.alice.ID, f.groupID, 0, 0); err != nil {
		t.Fatalf("lift edit_rank ban: %v", err)
	}

	// Admins may edit regular members and themselves, but not the owner or other admins.
	callRPCAsWire(t, f.d, testSession(f.alice.ID), &tg.MessagesAddChatUserRequest{
		ChatID: f.chatID, UserID: &tg.InputUser{UserID: f.carol.ID, AccessHash: f.carol.AccessHash},
	})
	if err := f.st.SetBasicGroupAdmin(ctx, f.alice.ID, f.groupID, f.bob.ID, true); err != nil {
		t.Fatalf("promote bob: %v", err)
	}
	if err := f.st.SetBasicGroupAdmin(ctx, f.alice.ID, f.groupID, f.carol.ID, true); err != nil {
		t.Fatalf("promote carol: %v", err)
	}
	if _, err := editParticipantRank(t, f, f.bob, f.bob, "Mod"); err != nil {
		t.Fatalf("admin self rank: %v", err)
	}
	_, err = editParticipantRank(t, f, f.bob, f.alice, "Boss")
	requireRPCError(t, err, "CHAT_ADMIN_REQUIRED")
	_, err = editParticipantRank(t, f, f.bob, f.carol, "Other")
	requireRPCError(t, err, "CHAT_ADMIN_REQUIRED")
}
