package rpc

import (
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/tg"
)

func TestBasicGroupCallInviteLinkRevoke(t *testing.T) {
	f := newBasicGroupFixture(t)
	cleanupGroupCallFixture(t, f.st, f.groupID)

	call, _ := createBasicGroupCall(t, f, f.alice, &tg.PhoneCreateGroupCallRequest{
		Peer: f.peer(), RandomID: int(nextReplyRandom()),
	})
	input := &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash}

	exportOut, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneExportGroupCallInviteRequest{Call: input})
	if err != nil {
		t.Fatalf("exportGroupCallInvite: %v", err)
	}
	link := exportOut.(*tg.PhoneExportedGroupCallInvite).Link
	if link == "" {
		t.Fatal("exportGroupCallInvite returned empty link")
	}

	// Non-members and regular members cannot revoke the owner's primary link.
	_, err = replyRPCErr(t, f.d, testSession(f.carol.ID), &tg.MessagesEditExportedChatInviteRequest{
		Peer: f.peer(), Link: link, Revoked: true,
	})
	requireRPCError(t, err, "USER_NOT_PARTICIPANT")
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesEditExportedChatInviteRequest{
		Peer: f.peer(), Link: link, Revoked: true,
	})
	requireRPCError(t, err, "CHAT_ADMIN_REQUIRED")

	// Revoking the default invite replaces it with a fresh permanent invite.
	revokedOut, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesEditExportedChatInviteRequest{
		Peer: f.peer(), Link: link, Revoked: true,
	})
	if err != nil {
		t.Fatalf("editExportedChatInvite(revoked): %v", err)
	}
	replaced, ok := revokedOut.(*tg.MessagesExportedChatInviteReplaced)
	if !ok {
		t.Fatalf("revoke result = %T, want *tg.MessagesExportedChatInviteReplaced", revokedOut)
	}
	oldInvite, ok := replaced.Invite.(*tg.ChatInviteExported)
	if !ok || !oldInvite.Revoked || oldInvite.Link != link {
		t.Fatalf("replaced.invite = %T %+v", replaced.Invite, replaced.Invite)
	}
	newInvite, ok := replaced.NewInvite.(*tg.ChatInviteExported)
	if !ok || newInvite.Revoked || newInvite.Link == "" || newInvite.Link == link || !newInvite.Permanent {
		t.Fatalf("replaced.new_invite = %T %+v", replaced.NewInvite, replaced.NewInvite)
	}

	// The old link is dead; the replacement works and is exported for the call.
	_, err = replyRPCErr(t, f.d, testSession(f.carol.ID), &tg.MessagesCheckChatInviteRequest{Hash: link})
	requireRPCError(t, err, "INVITE_HASH_INVALID")
	preview, err := replyRPCErr(t, f.d, testSession(f.carol.ID), &tg.MessagesCheckChatInviteRequest{Hash: newInvite.Link})
	if err != nil {
		t.Fatalf("checkChatInvite(new): %v", err)
	}
	if _, ok := preview.(*tg.ChatInvite); !ok {
		t.Fatalf("checkChatInvite(new) = %T, want *tg.ChatInvite", preview)
	}
	reExport, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneExportGroupCallInviteRequest{Call: input})
	if err != nil {
		t.Fatalf("re-exportGroupCallInvite: %v", err)
	}
	if got := reExport.(*tg.PhoneExportedGroupCallInvite).Link; got != newInvite.Link {
		t.Fatalf("re-exported link = %q, want %q", got, newInvite.Link)
	}

	// Revoking an already revoked link is rejected.
	_, err = replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesEditExportedChatInviteRequest{
		Peer: f.peer(), Link: link, Revoked: true,
	})
	requireRPCError(t, err, "INVITE_HASH_INVALID")

	// A member may revoke a secondary link they created themselves.
	ownOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesExportChatInviteRequest{
		Peer: f.peer(), UsageLimit: 3,
	})
	if err != nil {
		t.Fatalf("bob exportChatInvite: %v", err)
	}
	ownLink := ownOut.(*tg.ChatInviteExported).Link
	_, err = replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesEditExportedChatInviteRequest{
		Peer: f.peer(), Link: ownLink, Revoked: true,
	})
	// Admins may revoke any link; use a second bob link to check self-revoke.
	if err != nil {
		t.Fatalf("alice revoke bob link: %v", err)
	}
	ownOut2, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesExportChatInviteRequest{
		Peer: f.peer(), UsageLimit: 3,
	})
	if err != nil {
		t.Fatalf("bob exportChatInvite 2: %v", err)
	}
	ownLink2 := ownOut2.(*tg.ChatInviteExported).Link
	selfOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesEditExportedChatInviteRequest{
		Peer: f.peer(), Link: ownLink2, Revoked: true,
	})
	if err != nil {
		t.Fatalf("bob revoke own link: %v", err)
	}
	single, ok := selfOut.(*tg.MessagesExportedChatInvite)
	if !ok {
		t.Fatalf("secondary revoke result = %T, want *tg.MessagesExportedChatInvite", selfOut)
	}
	if inv, ok := single.Invite.(*tg.ChatInviteExported); !ok || !inv.Revoked || inv.Link != ownLink2 {
		t.Fatalf("secondary revoked invite = %T %+v", single.Invite, single.Invite)
	}
}

func TestBasicGroupEditExportedChatInviteFields(t *testing.T) {
	f := newBasicGroupFixture(t)
	now := int(time.Now().Unix())

	exported, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesExportChatInviteRequest{
		Peer: f.peer(), ExpireDate: now + 3600, UsageLimit: 5, Title: "old",
	})
	if err != nil {
		t.Fatalf("exportChatInvite: %v", err)
	}
	link := exported.(*tg.ChatInviteExported).Link

	editedOut, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesEditExportedChatInviteRequest{
		Peer: f.peer(), Link: link, ExpireDate: now + 7200, UsageLimit: 10, Title: "new", RequestNeeded: true,
	})
	if err != nil {
		t.Fatalf("editExportedChatInvite: %v", err)
	}
	edited, ok := editedOut.(*tg.MessagesExportedChatInvite)
	if !ok {
		t.Fatalf("edit result = %T, want *tg.MessagesExportedChatInvite", editedOut)
	}
	inv, ok := edited.Invite.(*tg.ChatInviteExported)
	if !ok {
		t.Fatalf("edited invite = %T", edited.Invite)
	}
	if got, _ := inv.GetExpireDate(); got != now+7200 {
		t.Fatalf("expire_date = %d, want %d", got, now+7200)
	}
	if got, _ := inv.GetUsageLimit(); got != 10 {
		t.Fatalf("usage_limit = %d, want 10", got)
	}
	if inv.Title != "new" || !inv.RequestNeeded || inv.Revoked {
		t.Fatalf("edited invite = %+v", inv)
	}

	// Regular members cannot edit another user's link; non-members are denied.
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesEditExportedChatInviteRequest{
		Peer: f.peer(), Link: link, Title: "hijack",
	})
	requireRPCError(t, err, "CHAT_ADMIN_REQUIRED")
	_, err = replyRPCErr(t, f.d, testSession(f.carol.ID), &tg.MessagesEditExportedChatInviteRequest{
		Peer: f.peer(), Link: link, Title: "hijack",
	})
	requireRPCError(t, err, "USER_NOT_PARTICIPANT")

	// The default permanent invite cannot receive an expiry date or usage limit.
	defaultInvite, err := f.st.GetBasicGroupDefaultInvite(t.Context(), f.groupID)
	if err != nil || defaultInvite == nil {
		t.Fatalf("default invite: %+v err=%v", defaultInvite, err)
	}
	defaultLink := inviteLink(defaultInvite.Key)
	_, err = replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesEditExportedChatInviteRequest{
		Peer: f.peer(), Link: defaultLink, ExpireDate: now + 3600,
	})
	requireRPCError(t, err, "CHAT_INVITE_PERMANENT")

	// Validation uses official error names.
	_, err = replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesEditExportedChatInviteRequest{
		Peer: f.peer(), Link: link, UsageLimit: 100000,
	})
	requireRPCError(t, err, "USAGE_LIMIT_INVALID")
	_, err = replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesEditExportedChatInviteRequest{
		Peer: f.peer(), Link: link, Title: strings.Repeat("x", 129),
	})
	requireRPCError(t, err, "TITLE_INVALID")
	_, err = replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesEditExportedChatInviteRequest{
		Peer: f.peer(), Link: "not_a_real_invite_hash_123", Revoked: true,
	})
	requireRPCError(t, err, "INVITE_HASH_INVALID")
}
