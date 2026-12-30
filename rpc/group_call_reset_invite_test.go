package rpc

import (
	"testing"

	"github.com/gotd/td/tg"
)

func TestConferenceCallResetInviteLink(t *testing.T) {
	env := newPhoneTestEnv(t)
	cleanupConferenceFixture(t, env.st, env.caller, env.callee, env.other)
	call, _ := createConferenceForTest(t, env.d, env.callerSess, 101, false)
	oldLink := call.InviteLink
	oldSlug := conferenceSlugFromLink(t, oldLink)
	input := &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash}

	// Outsiders cannot reset the link.
	_, err := replyRPCErr(t, env.d, env.otherSess, &tg.PhoneToggleGroupCallSettingsRequest{
		Call: input, ResetInviteHash: true,
	})
	requireRPCError(t, err, "GROUPCALL_FORBIDDEN")

	resetOut, err := replyRPCErr(t, env.d, env.callerSess, &tg.PhoneToggleGroupCallSettingsRequest{
		Call: input, ResetInviteHash: true,
	})
	if err != nil {
		t.Fatalf("toggleGroupCallSettings(reset_invite_hash): %v", err)
	}
	updates, ok := resetOut.(*tg.Updates)
	if !ok {
		t.Fatalf("reset result = %T, want *tg.Updates", resetOut)
	}
	gc := findCallUpdateOrFail[*tg.UpdateGroupCall](t, updates).Call.(*tg.GroupCall)
	if !gc.Conference || gc.InviteLink == "" || gc.InviteLink == oldLink {
		t.Fatalf("reset call invite_link = %q, want different from %q", gc.InviteLink, oldLink)
	}
	newSlug := conferenceSlugFromLink(t, gc.InviteLink)
	if newSlug == oldSlug {
		t.Fatalf("reset kept slug %q", newSlug)
	}

	// Old link is invalid, new link resolves the call.
	_, err = replyRPCErr(t, env.d, env.callerSess, &tg.PhoneGetGroupCallRequest{
		Call: &tg.InputGroupCallSlug{Slug: oldSlug}, Limit: 10,
	})
	requireRPCError(t, err, "GROUPCALL_INVALID")
	getOut, err := replyRPCErr(t, env.d, env.otherSess, &tg.PhoneGetGroupCallRequest{
		Call: &tg.InputGroupCallSlug{Slug: newSlug}, Limit: 10,
	})
	if err != nil {
		t.Fatalf("getGroupCall(new slug): %v", err)
	}
	if got, ok := getOut.(*tg.PhoneGroupCall).Call.(*tg.GroupCall); !ok || got.ID != call.ID {
		t.Fatalf("getGroupCall(new slug) call = %#v", getOut)
	}

	// Export returns the rotated link.
	exportOut, err := replyRPCErr(t, env.d, env.callerSess, &tg.PhoneExportGroupCallInviteRequest{Call: input})
	if err != nil {
		t.Fatalf("exportGroupCallInvite: %v", err)
	}
	if got := exportOut.(*tg.PhoneExportedGroupCallInvite).Link; got != gc.InviteLink {
		t.Fatalf("exported link = %q, want %q", got, gc.InviteLink)
	}
}

func TestBasicGroupCallResetInviteLink(t *testing.T) {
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
	oldLink := exportOut.(*tg.PhoneExportedGroupCallInvite).Link
	if oldLink == "" {
		t.Fatal("exportGroupCallInvite returned empty link")
	}

	// Regular members cannot reset the link.
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneToggleGroupCallSettingsRequest{
		Call: input, ResetInviteHash: true,
	})
	requireRPCError(t, err, "CHAT_ADMIN_REQUIRED")

	resetOut, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneToggleGroupCallSettingsRequest{
		Call: input, ResetInviteHash: true,
	})
	if err != nil {
		t.Fatalf("toggleGroupCallSettings(reset_invite_hash): %v", err)
	}
	if _, ok := findCallUpdate[*tg.UpdateGroupCall](resetOut.(*tg.Updates)); !ok {
		t.Fatalf("reset result missing UpdateGroupCall: %#v", resetOut)
	}

	// Old link is revoked; export returns a working replacement.
	_, err = replyRPCErr(t, f.d, testSession(f.carol.ID), &tg.MessagesCheckChatInviteRequest{Hash: oldLink})
	requireRPCError(t, err, "INVITE_HASH_INVALID")
	reExport, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneExportGroupCallInviteRequest{Call: input})
	if err != nil {
		t.Fatalf("re-exportGroupCallInvite: %v", err)
	}
	newLink := reExport.(*tg.PhoneExportedGroupCallInvite).Link
	if newLink == "" || newLink == oldLink {
		t.Fatalf("re-exported link = %q, want different from %q", newLink, oldLink)
	}
	preview, err := replyRPCErr(t, f.d, testSession(f.carol.ID), &tg.MessagesCheckChatInviteRequest{Hash: newLink})
	if err != nil {
		t.Fatalf("checkChatInvite(new): %v", err)
	}
	if _, ok := preview.(*tg.ChatInvite); !ok {
		t.Fatalf("checkChatInvite(new) = %T, want *tg.ChatInvite", preview)
	}
}

func TestGroupCallToggleSettingsResetAndJoinMuted(t *testing.T) {
	f := newBasicGroupFixture(t)
	cleanupGroupCallFixture(t, f.st, f.groupID)
	call, _ := createBasicGroupCall(t, f, f.alice, &tg.PhoneCreateGroupCallRequest{
		Peer: f.peer(), RandomID: int(nextReplyRandom()),
	})
	input := &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash}

	// Both settings can be applied in one request.
	req := &tg.PhoneToggleGroupCallSettingsRequest{Call: input}
	req.SetJoinMuted(true)
	req.SetResetInviteHash(true)
	out, err := replyRPCErr(t, f.d, testSession(f.alice.ID), req)
	if err != nil {
		t.Fatalf("toggle settings: %v", err)
	}
	gc := findCallUpdateOrFail[*tg.UpdateGroupCall](t, out.(*tg.Updates)).Call.(*tg.GroupCall)
	if !gc.JoinMuted {
		t.Fatalf("join_muted not applied: %+v", gc)
	}

	// Repeating join_muted alone is not a modification.
	again := &tg.PhoneToggleGroupCallSettingsRequest{Call: input}
	again.SetJoinMuted(true)
	_, err = replyRPCErr(t, f.d, testSession(f.alice.ID), again)
	requireRPCError(t, err, "GROUPCALL_NOT_MODIFIED")

	// Empty request is rejected.
	_, err = replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneToggleGroupCallSettingsRequest{Call: input})
	requireRPCError(t, err, "GROUPCALL_NOT_MODIFIED")
}
