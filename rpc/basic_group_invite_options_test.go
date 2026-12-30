package rpc

import (
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/tg"
)

func TestBasicGroupExportInviteOptions(t *testing.T) {
	f := newBasicGroupFixture(t)
	now := int(time.Now().Unix())
	expire := now + 3600

	exported, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesExportChatInviteRequest{
		Peer: f.peer(), ExpireDate: expire, UsageLimit: 5, Title: "family link", RequestNeeded: true,
	})
	if err != nil {
		t.Fatalf("exportChatInvite: %v", err)
	}
	link, ok := exported.(*tg.ChatInviteExported)
	if !ok {
		t.Fatalf("exportChatInvite = %T, want *tg.ChatInviteExported", exported)
	}
	if link.Permanent || link.RequestNeeded != true || link.Title != "family link" {
		t.Fatalf("exported invite = %+v", link)
	}
	if got, _ := link.GetExpireDate(); got != expire {
		t.Fatalf("expire_date = %d, want %d", got, expire)
	}
	if got, _ := link.GetUsageLimit(); got != 5 {
		t.Fatalf("usage_limit = %d, want 5", got)
	}
	if got := inviteToken(link.Link); len(got) != 16 {
		t.Fatalf("invite hash = %q (len %d), want 16 characters", got, len(got))
	}
	if !strings.HasSuffix(link.Link, inviteToken(link.Link)) {
		t.Fatalf("link = %q", link.Link)
	}

	listOut, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesGetExportedChatInvitesRequest{
		Peer: f.peer(), AdminID: &tg.InputUserEmpty{},
	})
	if err != nil {
		t.Fatalf("getExportedChatInvites: %v", err)
	}
	list := listOut.(*tg.MessagesExportedChatInvites)
	var found *tg.ChatInviteExported
	for _, item := range list.Invites {
		if inv, ok := item.(*tg.ChatInviteExported); ok && inv.Link == link.Link {
			found = inv
		}
	}
	if found == nil || !found.RequestNeeded || found.Title != "family link" {
		t.Fatalf("listed invite = %+v", found)
	}
	if got, _ := found.GetExpireDate(); got != expire {
		t.Fatalf("listed expire_date = %d, want %d", got, expire)
	}
	if got, _ := found.GetUsageLimit(); got != 5 {
		t.Fatalf("listed usage_limit = %d, want 5", got)
	}

	previewOut, err := callRPCAsErr(t, f.d, testSession(f.carol.ID), &tg.MessagesCheckChatInviteRequest{Hash: link.Link})
	if err != nil {
		t.Fatalf("checkChatInvite: %v", err)
	}
	preview, ok := previewOut.(*tg.ChatInvite)
	if !ok || !preview.RequestNeeded {
		t.Fatalf("preview = %T %+v, want request_needed", previewOut, preview)
	}

	// Validation uses official error names.
	_, err = callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesExportChatInviteRequest{Peer: f.peer(), ExpireDate: now - 1})
	requireRPCError(t, err, "EXPIRE_DATE_INVALID")
	_, err = callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesExportChatInviteRequest{Peer: f.peer(), UsageLimit: -1})
	requireRPCError(t, err, "USAGE_LIMIT_INVALID")
	_, err = callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesExportChatInviteRequest{Peer: f.peer(), UsageLimit: 100000})
	requireRPCError(t, err, "USAGE_LIMIT_INVALID")
	_, err = callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesExportChatInviteRequest{Peer: f.peer(), Title: strings.Repeat("x", 129)})
	requireRPCError(t, err, "TITLE_INVALID")
}

func TestBasicGroupInviteRequestApprovalFlow(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := t.Context()
	exported, _ := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesExportChatInviteRequest{
		Peer: f.peer(), UsageLimit: 2, RequestNeeded: true, Title: "approval link",
	})
	link := exported.(*tg.ChatInviteExported)

	// Joining requires admin approval.
	_, err := callRPCAsErr(t, f.d, testSession(f.carol.ID), &tg.MessagesImportChatInviteRequest{Hash: link.Link})
	requireRPCError(t, err, "INVITE_REQUEST_SENT")
	if _, members, err := f.st.GetBasicGroup(ctx, f.carol.ID, f.groupID); err == nil || len(members) != 0 {
		t.Fatalf("carol joined without approval: members=%d err=%v", len(members), err)
	}

	// Owner sees the pending request.
	pendingOut, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesGetChatInviteImportersRequest{
		Peer: f.peer(), Link: link.Link, Requested: true, OffsetUser: &tg.InputUserEmpty{},
	})
	if err != nil {
		t.Fatalf("getChatInviteImporters(requested): %v", err)
	}
	pending := pendingOut.(*tg.MessagesChatInviteImporters)
	if pending.Count != 1 || len(pending.Importers) != 1 || pending.Importers[0].UserID != f.carol.ID || !pending.Importers[0].Requested {
		t.Fatalf("pending join requests = %+v", pending)
	}

	// Regular member cannot see or decide another admin's join requests.
	_, err = callRPCAsErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetChatInviteImportersRequest{
		Peer: f.peer(), Link: link.Link, Requested: true, OffsetUser: &tg.InputUserEmpty{},
	})
	requireRPCError(t, err, "CHAT_ADMIN_REQUIRED")
	_, err = callRPCAsErr(t, f.d, testSession(f.bob.ID), &tg.MessagesHideChatJoinRequestRequest{
		Peer: f.peer(), UserID: &tg.InputUser{UserID: f.carol.ID, AccessHash: f.carol.AccessHash}, Approved: true,
	})
	requireRPCError(t, err, "CHAT_ADMIN_REQUIRED")

	// Approve carol.
	_, err = callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesHideChatJoinRequestRequest{
		Peer: f.peer(), UserID: &tg.InputUser{UserID: f.carol.ID, AccessHash: f.carol.AccessHash}, Approved: true,
	})
	if err != nil {
		t.Fatalf("hideChatJoinRequest(approved): %v", err)
	}
	if _, members, err := f.st.GetBasicGroup(ctx, f.carol.ID, f.groupID); err != nil || len(members) != 3 {
		t.Fatalf("carol membership after approval: members=%d err=%v", len(members), err)
	}
	histOut, err := callRPCAsErr(t, f.d, testSession(f.carol.ID), &tg.MessagesGetHistoryRequest{Peer: f.peer(), Limit: 10})
	if err != nil {
		t.Fatalf("getHistory after approval: %v", err)
	}
	hist := histOut.(*tg.MessagesMessagesSlice)
	if len(hist.Messages) != 1 {
		t.Fatalf("history after approval = %d messages, want 1 service message", len(hist.Messages))
	}
	svc, ok := hist.Messages[0].(*tg.MessageService)
	if !ok {
		t.Fatalf("history message = %T, want *tg.MessageService", hist.Messages[0])
	}
	if _, ok := svc.Action.(*tg.MessageActionChatJoinedByRequest); !ok {
		t.Fatalf("approval service action = %T, want *tg.MessageActionChatJoinedByRequest", svc.Action)
	}
	invite, _, _, err := f.st.GetBasicGroupInviteForPreview(ctx, inviteToken(link.Link))
	if err != nil {
		t.Fatalf("GetBasicGroupInviteForPreview: %v", err)
	}
	if invite.Usage != 1 {
		t.Fatalf("usage_count = %d, want 1", invite.Usage)
	}

	// Usage limit is now exhausted for the remaining slot (limit=2, alice joined? no: 1 used, 1 left).
	// Rejecting a request clears it without adding a member.
	dave := newTestUser(t, f.st, "JRD")
	_, err = callRPCAsErr(t, f.d, testSession(dave.ID), &tg.MessagesImportChatInviteRequest{Hash: link.Link})
	requireRPCError(t, err, "INVITE_REQUEST_SENT")
	_, err = callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesHideAllChatJoinRequestsRequest{Peer: f.peer(), Approved: false})
	if err != nil {
		t.Fatalf("hideAllChatJoinRequests(reject): %v", err)
	}
	_, err = callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesHideChatJoinRequestRequest{
		Peer: f.peer(), UserID: &tg.InputUser{UserID: dave.ID, AccessHash: dave.AccessHash}, Approved: true,
	})
	requireRPCError(t, err, "HIDE_REQUESTER_MISSING")
}

func TestBasicGroupGetDifferenceRestoresPendingJoinRequests(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := t.Context()
	prePts, _, _, err := f.st.GetUserState(ctx, f.alice.ID)
	if err != nil {
		t.Fatalf("GetUserState: %v", err)
	}
	exported, _ := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesExportChatInviteRequest{
		Peer: f.peer(), RequestNeeded: true, Title: "requests",
	})
	link := exported.(*tg.ChatInviteExported)
	dave := newTestUser(t, f.st, "JRD2")
	_, err = callRPCAsErr(t, f.d, testSession(dave.ID), &tg.MessagesImportChatInviteRequest{Hash: link.Link})
	requireRPCError(t, err, "INVITE_REQUEST_SENT")

	// getFullChat exposes the pending join request count to admins only.
	fullOut, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesGetFullChatRequest{ChatID: f.chatID})
	if err != nil {
		t.Fatalf("getFullChat: %v", err)
	}
	fullChat := fullOut.(*tg.MessagesChatFull).FullChat.(*tg.ChatFull)
	if got, ok := fullChat.GetRequestsPending(); !ok || got != 1 {
		t.Fatalf("requests_pending = %d (set=%v), want 1", got, ok)
	}
	recent, ok := fullChat.GetRecentRequesters()
	if !ok || len(recent) != 1 || recent[0] != dave.ID {
		t.Fatalf("recent_requesters = %v (set=%v), want [%d]", recent, ok, dave.ID)
	}
	memberFullOut, err := callRPCAsErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetFullChatRequest{ChatID: f.chatID})
	if err != nil {
		t.Fatalf("getFullChat as member: %v", err)
	}
	if _, ok := memberFullOut.(*tg.MessagesChatFull).FullChat.(*tg.ChatFull).GetRequestsPending(); ok {
		t.Fatal("regular member can see pending join requests")
	}

	out, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.UpdatesGetDifferenceRequest{Pts: prePts})
	if err != nil {
		t.Fatalf("getDifference: %v", err)
	}
	diff, ok := out.(*tg.UpdatesDifference)
	if !ok {
		t.Fatalf("getDifference = %T, want *tg.UpdatesDifference", out)
	}
	found := false
	for _, u := range diff.OtherUpdates {
		if pend, ok := u.(*tg.UpdatePendingJoinRequests); ok {
			if peer, ok := pend.Peer.(*tg.PeerChat); ok && peer.ChatID == f.chatID && pend.RequestsPending == 1 {
				found = true
			}
		}
	}
	if !found {
		t.Fatalf("getDifference missing UpdatePendingJoinRequests: %+v", diff.OtherUpdates)
	}
}
