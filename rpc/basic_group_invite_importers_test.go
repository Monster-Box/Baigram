package rpc

import (
	"testing"

	"github.com/gotd/td/tg"
)

func TestBasicGroupGetChatInviteImporters(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := t.Context()

	invite, err := f.st.GetBasicGroupDefaultInvite(ctx, f.groupID)
	if err != nil || invite == nil {
		t.Fatalf("default invite: %v, %+v", err, invite)
	}
	callRPCAsWire(t, f.d, testSession(f.carol.ID), &tg.MessagesImportChatInviteRequest{Hash: invite.Key})

	check := func(link string, wantCount int, wantUser int64) {
		t.Helper()
		out, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesGetChatInviteImportersRequest{
			Peer: f.peer(), Link: link, Limit: 100, OffsetUser: &tg.InputUserEmpty{},
		})
		if err != nil {
			t.Fatalf("getChatInviteImporters(%q): %v", link, err)
		}
		res, ok := out.(*tg.MessagesChatInviteImporters)
		if !ok {
			t.Fatalf("getChatInviteImporters(%q) = %T", link, out)
		}
		if res.Count != wantCount || len(res.Importers) != wantCount {
			t.Fatalf("getChatInviteImporters(%q) count=%d importers=%d, want %d", link, res.Count, len(res.Importers), wantCount)
		}
		if wantCount > 0 {
			if res.Importers[0].UserID != wantUser || res.Importers[0].Date == 0 {
				t.Fatalf("importer = %+v, want user %d with join date", res.Importers[0], wantUser)
			}
			found := false
			for _, u := range res.Users {
				if user, ok := u.(*tg.User); ok && user.ID == wantUser {
					found = true
				}
			}
			if !found {
				t.Fatalf("importer %d missing from users", wantUser)
			}
		}
	}
	check(inviteLink(invite.Key), 1, f.carol.ID)
	check("", 1, f.carol.ID)

	// A member added directly by admin is not a link importer.
	dave := newTestUser(t, f.st, "GMD")
	callRPCAsWire(t, f.d, testSession(f.alice.ID), &tg.MessagesAddChatUserRequest{
		ChatID: f.chatID, UserID: &tg.InputUser{UserID: dave.ID, AccessHash: dave.AccessHash},
	})
	check("", 1, f.carol.ID)

	// Authorization: non-member and regular member without invite rights are denied.
	eve := newTestUser(t, f.st, "GME")
	_, err = callRPCAsErr(t, f.d, testSession(eve.ID), &tg.MessagesGetChatInviteImportersRequest{Peer: f.peer(), OffsetUser: &tg.InputUserEmpty{}})
	requireRPCError(t, err, "USER_NOT_PARTICIPANT")
	_, err = callRPCAsErr(t, f.d, testSession(dave.ID), &tg.MessagesGetChatInviteImportersRequest{
		Peer: f.peer(), Link: inviteLink(invite.Key), OffsetUser: &tg.InputUserEmpty{},
	})
	requireRPCError(t, err, "CHAT_ADMIN_REQUIRED")

	_, err = callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesGetChatInviteImportersRequest{
		Peer: f.peer(), Link: "invalid_invite_hash_123456", OffsetUser: &tg.InputUserEmpty{},
	})
	requireRPCError(t, err, "INVITE_HASH_INVALID")
}
