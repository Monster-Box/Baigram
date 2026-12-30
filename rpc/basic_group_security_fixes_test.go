package rpc

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func banUntil(seconds int) int { return int(time.Now().Unix()) + seconds }

func TestBasicGroupViewBanBlocksDirectReadsAndForwards(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()
	msg := f.sendText(t, f.bob, "secret-group-text")
	ptsBefore, _, _, err := f.st.GetUserState(ctx, f.bob.ID)
	if err != nil {
		t.Fatalf("GetUserState: %v", err)
	}
	if err := f.st.SetBasicGroupDefaultBannedRights(ctx, f.alice.ID, f.groupID, database.BasicGroupBanViewMessages, banUntil(3600)); err != nil {
		t.Fatalf("ban view: %v", err)
	}

	got, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetMessagesRequest{
		ID: []tg.InputMessageClass{&tg.InputMessageID{ID: int(msg.ID)}},
	})
	if err != nil {
		t.Fatalf("getMessages: %v", err)
	}
	msgs := got.(*tg.MessagesMessages)
	if len(msgs.Messages) != 1 {
		t.Fatalf("getMessages returned %d entries", len(msgs.Messages))
	}
	if _, ok := msgs.Messages[0].(*tg.MessageEmpty); !ok {
		t.Fatalf("view-banned member read %T", msgs.Messages[0])
	}
	if len(msgs.Chats) != 0 {
		t.Fatalf("view-banned member received %d chat entities", len(msgs.Chats))
	}

	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer: f.peer(), ID: []int{int(msg.ID)}, RandomID: []int64{nextReplyRandom()}, ToPeer: peerOf(f.carol),
	})
	requireRPCError(t, err, "CHAT_RESTRICTED")
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer: &tg.InputPeerEmpty{}, ID: []int{int(msg.ID)}, RandomID: []int64{nextReplyRandom()}, ToPeer: peerOf(f.carol),
	})
	requireRPCError(t, err, "MESSAGE_ID_INVALID")

	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetHistoryRequest{Peer: f.peer(), Limit: 10})
	requireRPCError(t, err, "PEER_ID_INVALID")
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesSearchRequest{Peer: f.peer(), Filter: &tg.InputMessagesFilterEmpty{}, Q: "secret", Limit: 10})
	requireRPCError(t, err, "PEER_ID_INVALID")
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesReadHistoryRequest{Peer: f.peer(), MaxID: int(msg.ID)})
	requireRPCError(t, err, "PEER_ID_INVALID")
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetFullChatRequest{ChatID: f.chatID})
	requireRPCError(t, err, "PEER_ID_INVALID")

	// An edit generated while the member is view-banned must not surface content
	// through updates.getDifference.
	if err := f.st.SetBasicGroupDefaultBannedRights(ctx, f.alice.ID, f.groupID, 0, 0); err != nil {
		t.Fatalf("lift ban: %v", err)
	}
	if _, _, err := f.st.EditBasicGroupMessage(ctx, int64(msg.ID), f.bob.ID, f.groupID, "edited-secret", true, nil, int(time.Now().Unix()), database.MessageEditFlags{}); err != nil {
		t.Fatalf("edit message: %v", err)
	}
	if err := f.st.SetBasicGroupDefaultBannedRights(ctx, f.alice.ID, f.groupID, database.BasicGroupBanViewMessages, banUntil(3600)); err != nil {
		t.Fatalf("re-ban view: %v", err)
	}
	diffOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.UpdatesGetDifferenceRequest{Pts: ptsBefore})
	if err != nil {
		t.Fatalf("getDifference: %v", err)
	}
	diff, ok := diffOut.(*tg.UpdatesDifference)
	if !ok {
		t.Fatalf("getDifference returned %T", diffOut)
	}
	for _, u := range diff.OtherUpdates {
		if edit, ok := u.(*tg.UpdateEditMessage); ok {
			if m, ok := edit.Message.(*tg.Message); ok && (m.Message == "edited-secret" || m.Message == "secret-group-text") {
				t.Fatalf("view-banned member received edited group content: %q", m.Message)
			}
		}
	}
}

func TestBasicGroupRemovedMemberCannotReadOwnMessages(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()
	msg := f.sendText(t, f.bob, "bob-own-secret")
	if _, _, err := f.st.RemoveBasicGroupMember(ctx, f.alice.ID, f.groupID, f.bob.ID); err != nil {
		t.Fatalf("remove bob: %v", err)
	}
	out, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetMessagesRequest{
		ID: []tg.InputMessageClass{&tg.InputMessageID{ID: int(msg.ID)}},
	})
	if err != nil {
		t.Fatalf("getMessages: %v", err)
	}
	res := out.(*tg.MessagesMessages)
	if len(res.Messages) != 1 {
		t.Fatalf("getMessages returned %d entries", len(res.Messages))
	}
	if _, ok := res.Messages[0].(*tg.MessageEmpty); !ok {
		t.Fatalf("removed member read own group message as %T", res.Messages[0])
	}
}

func TestBasicGroupGetFullChatHidesInviteFromInviteBannedMembers(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()
	ownerFull := replyRPC(t, f.d, testSession(f.alice.ID), &tg.MessagesGetFullChatRequest{ChatID: f.chatID})
	exported, ok := ownerFull.(*tg.MessagesChatFull).FullChat.(*tg.ChatFull).GetExportedInvite()
	if !ok {
		t.Fatal("owner getFullChat missing exported invite")
	}
	link, ok := exported.(*tg.ChatInviteExported)
	if !ok || link.Link == "" {
		t.Fatalf("owner getFullChat exported invite = %T", exported)
	}
	if err := f.st.SetBasicGroupDefaultBannedRights(ctx, f.alice.ID, f.groupID, database.BasicGroupBanInviteUsers, banUntil(3600)); err != nil {
		t.Fatalf("ban invite: %v", err)
	}
	_, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesExportChatInviteRequest{Peer: f.peer()})
	requireRPCError(t, err, "CHAT_WRITE_FORBIDDEN")
	memberFull := replyRPC(t, f.d, testSession(f.bob.ID), &tg.MessagesGetFullChatRequest{ChatID: f.chatID})
	if exported, ok := memberFull.(*tg.MessagesChatFull).FullChat.(*tg.ChatFull).GetExportedInvite(); ok {
		t.Fatalf("invite-banned member received exported invite %+v", exported)
	}
}

func TestBasicGroupApproveJoinRequestRejectsRevokedAndUsedInvites(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()
	dave := newTestUser(t, f.st, "JRD")
	erin := newTestUser(t, f.st, "JRE")

	export := func() string {
		out, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesExportChatInviteRequest{
			Peer: f.peer(), RequestNeeded: true, UsageLimit: 1,
		})
		if err != nil {
			t.Fatalf("exportChatInvite: %v", err)
		}
		return out.(*tg.ChatInviteExported).Link
	}
	request := func(who *database.User, link string) {
		_, err := callRPCAsErr(t, f.d, testSession(who.ID), &tg.MessagesImportChatInviteRequest{Hash: link})
		requireRPCError(t, err, "INVITE_REQUEST_SENT")
	}
	approve := func(who *database.User) error {
		_, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesHideChatJoinRequestRequest{
			Peer: f.peer(), UserID: &tg.InputUser{UserID: who.ID, AccessHash: who.AccessHash}, Approved: true,
		})
		return err
	}

	// Revoking an invite removes pending requests tied to it.
	revokedLink := export()
	request(dave, revokedLink)
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesDeleteExportedChatInviteRequest{Peer: f.peer(), Link: revokedLink}); err != nil {
		t.Fatalf("revoke invite: %v", err)
	}
	requireRPCError(t, approve(dave), "HIDE_REQUESTER_MISSING")
	if _, _, err := f.st.GetBasicGroup(ctx, dave.ID, f.groupID); err == nil {
		t.Fatal("revoked invite approval added member")
	}

	// A pending request that outlives revocation must also be refused by the
	// approval transaction itself.
	if _, err := f.st.DB.ExecContext(ctx,
		`INSERT INTO basic_group_join_requests (chat_id,user_id,invite_key,date,about) VALUES (?,?,?,?, '')`,
		f.groupID, dave.ID, inviteToken(revokedLink), int(time.Now().Unix())); err != nil {
		t.Fatalf("seed pending request: %v", err)
	}
	requireRPCError(t, approve(dave), "INVITE_HASH_INVALID")
	if _, err := f.st.DB.ExecContext(ctx, `DELETE FROM basic_group_join_requests WHERE chat_id=? AND user_id=?`, f.groupID, dave.ID); err != nil {
		t.Fatalf("clear stale request: %v", err)
	}

	// usage_limit is enforced on approvals.
	liveLink := export()
	request(dave, liveLink)
	request(erin, liveLink)
	if err := approve(dave); err != nil {
		t.Fatalf("approve dave: %v", err)
	}
	requireRPCError(t, approve(erin), "USERS_TOO_MUCH")
	if _, _, err := f.st.GetBasicGroup(ctx, erin.ID, f.groupID); err == nil {
		t.Fatal("usage_limit exceeded approval added member")
	}

	// An invite that expires after the request was filed must not be approvable.
	expiringOut, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesExportChatInviteRequest{
		Peer: f.peer(), RequestNeeded: true, ExpireDate: banUntil(60),
	})
	if err != nil {
		t.Fatalf("export expiring invite: %v", err)
	}
	expiringLink := expiringOut.(*tg.ChatInviteExported).Link
	if _, err := f.st.DB.ExecContext(ctx, `DELETE FROM basic_group_join_requests WHERE chat_id=? AND user_id=?`, f.groupID, erin.ID); err != nil {
		t.Fatalf("clear prior request: %v", err)
	}
	request(erin, expiringLink)
	if _, err := f.st.DB.ExecContext(ctx, `UPDATE basic_group_invites SET expire_date=? WHERE invite_key=?`,
		int(time.Now().Unix())-1, inviteToken(expiringLink)); err != nil {
		t.Fatalf("expire invite: %v", err)
	}
	requireRPCError(t, approve(erin), "INVITE_HASH_EXPIRED")
	if _, _, err := f.st.GetBasicGroup(ctx, erin.ID, f.groupID); err == nil {
		t.Fatal("expired invite approval added member")
	}
}

func TestBasicGroupHistoryRespectsHiddenMessages(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()
	msg := f.sendText(t, f.alice, "hidden-in-group")
	if _, err := f.st.DB.ExecContext(ctx, `INSERT INTO message_hidden (user_id,message_id) VALUES (?,?)`, f.bob.ID, msg.ID); err != nil {
		t.Fatalf("hide message: %v", err)
	}
	getOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetMessagesRequest{
		ID: []tg.InputMessageClass{&tg.InputMessageID{ID: int(msg.ID)}},
	})
	if err != nil {
		t.Fatalf("getMessages: %v", err)
	}
	if _, ok := getOut.(*tg.MessagesMessages).Messages[0].(*tg.MessageEmpty); !ok {
		t.Fatal("hidden message visible via getMessages")
	}
	histOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetHistoryRequest{Peer: f.peer(), Limit: 50})
	if err != nil {
		t.Fatalf("getHistory: %v", err)
	}
	for _, text := range historyMessageTexts(t, histOut) {
		if text == "hidden-in-group" {
			t.Fatal("hidden message visible via getHistory")
		}
	}
}

func TestBasicGroupSendAndEditRightsAreConsistent(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()
	msg := f.sendText(t, f.bob, "original")

	if err := f.st.SetBasicGroupDefaultBannedRights(ctx, f.alice.ID, f.groupID, database.BasicGroupBanSendMessages, banUntil(3600)); err != nil {
		t.Fatalf("ban send messages: %v", err)
	}
	_, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesSendMessageRequest{
		Peer: f.peer(), Message: "blocked", RandomID: nextReplyRandom(),
	})
	requireRPCError(t, err, "CHAT_WRITE_FORBIDDEN")
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesSendMediaRequest{
		Peer: f.peer(), Media: f.uploadedDoc(t, f.bob, "blocked.bin"), RandomID: nextReplyRandom(),
	})
	requireRPCError(t, err, "CHAT_WRITE_FORBIDDEN")
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesEditMessageRequest{Peer: f.peer(), ID: int(msg.ID), Message: "edited"})
	requireRPCError(t, err, "CHAT_WRITE_FORBIDDEN")

	if err := f.st.SetBasicGroupDefaultBannedRights(ctx, f.alice.ID, f.groupID, database.BasicGroupBanViewMessages, banUntil(3600)); err != nil {
		t.Fatalf("ban view messages: %v", err)
	}
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesSendMediaRequest{
		Peer: f.peer(), Media: f.uploadedDoc(t, f.bob, "blocked2.bin"), RandomID: nextReplyRandom(),
	})
	requireRPCError(t, err, "CHAT_RESTRICTED")

	if err := f.st.SetBasicGroupDefaultBannedRights(ctx, f.alice.ID, f.groupID, database.BasicGroupBanSendMedia, banUntil(3600)); err != nil {
		t.Fatalf("ban send media: %v", err)
	}
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesEditMessageRequest{
		Peer: f.peer(), ID: int(msg.ID), Media: f.uploadedDoc(t, f.bob, "edit.bin"),
	})
	requireRPCError(t, err, "CHAT_WRITE_FORBIDDEN")
}

func TestBasicGroupDefaultBannedRightsUntilDateBoundaries(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()
	ban := func(untilDate int) error {
		_, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesEditChatDefaultBannedRightsRequest{
			Peer: f.peer(),
			BannedRights: tg.ChatBannedRights{
				ViewMessages: true,
				UntilDate:    untilDate,
			},
		})
		return err
	}
	// A short future until_date must fail instead of becoming a permanent ban.
	requireRPCError(t, ban(banUntil(10)), "UNTIL_DATE_INVALID")
	group, _, err := f.st.GetBasicGroup(ctx, f.alice.ID, f.groupID)
	if err != nil {
		t.Fatalf("GetBasicGroup: %v", err)
	}
	if group.DefaultBannedRights != 0 {
		t.Fatalf("invalid until_date created permanent ban %d", group.DefaultBannedRights)
	}
	// Valid lower/upper boundaries are accepted.
	accept := func(untilDate int) {
		_, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesEditChatDefaultBannedRightsRequest{
			Peer:         f.peer(),
			BannedRights: tg.ChatBannedRights{ViewMessages: true, UntilDate: untilDate},
		})
		if err != nil {
			t.Fatalf("editChatDefaultBannedRights until=%d: %v", untilDate, err)
		}
		if err := f.st.SetBasicGroupDefaultBannedRights(ctx, f.alice.ID, f.groupID, 0, 0); err != nil {
			t.Fatalf("clear rights: %v", err)
		}
	}
	accept(banUntil(30))
	accept(banUntil(366 * 24 * 60 * 60))
	requireRPCError(t, ban(banUntil(366*24*60*60+1)), "UNTIL_DATE_INVALID")

	// A past until_date clears rights instead of creating a permanent ban.
	if err := f.st.SetBasicGroupDefaultBannedRights(ctx, f.alice.ID, f.groupID, database.BasicGroupBanSendMessages, banUntil(3600)); err != nil {
		t.Fatalf("preparing ban: %v", err)
	}
	clear := &tg.MessagesEditChatDefaultBannedRightsRequest{
		Peer: f.peer(), BannedRights: tg.ChatBannedRights{SendMessages: true, UntilDate: int(time.Now().Unix()) - 10},
	}
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), clear); err != nil {
		t.Fatalf("past until_date: %v", err)
	}
	group, _, err = f.st.GetBasicGroup(ctx, f.alice.ID, f.groupID)
	if err != nil {
		t.Fatalf("GetBasicGroup: %v", err)
	}
	if group.DefaultBannedRights != 0 || group.DefaultRightsUntil != 0 {
		t.Fatalf("past until_date left ban rights=%d until=%d", group.DefaultBannedRights, group.DefaultRightsUntil)
	}
}

func TestBasicGroupHideChatJoinRequestDoesNotLeakPendingRequests(t *testing.T) {
	f := newBasicGroupFixture(t)
	dave := newTestUser(t, f.st, "JRH")
	linkOut := replyRPC(t, f.d, testSession(f.alice.ID), &tg.MessagesExportChatInviteRequest{
		Peer: f.peer(), RequestNeeded: true,
	})
	link := linkOut.(*tg.ChatInviteExported).Link
	_, err := callRPCAsErr(t, f.d, testSession(dave.ID), &tg.MessagesImportChatInviteRequest{Hash: link})
	requireRPCError(t, err, "INVITE_REQUEST_SENT")

	// Carol is an outsider: the error must not depend on whether the target
	// user has a pending join request.
	_, noRequest := replyRPCErr(t, f.d, testSession(f.carol.ID), &tg.MessagesHideChatJoinRequestRequest{
		Peer: f.peer(), UserID: &tg.InputUser{UserID: f.bob.ID, AccessHash: f.bob.AccessHash}, Approved: true,
	})
	_, withRequest := replyRPCErr(t, f.d, testSession(f.carol.ID), &tg.MessagesHideChatJoinRequestRequest{
		Peer: f.peer(), UserID: &tg.InputUser{UserID: dave.ID, AccessHash: dave.AccessHash}, Approved: true,
	})
	requireRPCError(t, noRequest, "USER_NOT_PARTICIPANT")
	requireRPCError(t, withRequest, "USER_NOT_PARTICIPANT")
}

func TestMaxVisibleMessageIDForKeyStaysWithinPeer(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := t.Context()
	groupMsg := f.sendText(t, f.alice, "group-visible")
	privateMsg := updatesMessages(t, replyRPC(t, f.d, testSession(f.alice.ID), &tg.MessagesSendMessageRequest{
		Peer: peerOf(f.bob), Message: "private-hidden", RandomID: nextReplyRandom(),
	}))[0]
	if _, err := f.st.DB.ExecContext(ctx, `INSERT INTO message_hidden (user_id,message_id) VALUES (?,?)`, f.bob.ID, privateMsg.ID); err != nil {
		t.Fatalf("hide private message: %v", err)
	}
	got, err := f.st.MaxVisibleMessageIDForKey(ctx, f.bob.ID, f.alice.ID, int64(groupMsg.ID+privateMsg.ID), database.MessageAuthKey(ctx))
	if err != nil {
		t.Fatalf("MaxVisibleMessageIDForKey: %v", err)
	}
	if got != 0 {
		t.Fatalf("read boundary = %d, want 0 (hidden private message %d must not leak; group message %d must not mix)", got, privateMsg.ID, groupMsg.ID)
	}
}

func TestBasicGroupStoreSearchRequiresMembershipAndViewRights(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()
	f.sendText(t, f.alice, "searchable-body")
	total, msgs, err := f.st.SearchBasicGroupMessages(ctx, f.carol.ID, f.groupID, "searchable", false, false, 0, 0, 0, 0, 10)
	if err != nil {
		t.Fatalf("SearchBasicGroupMessages: %v", err)
	}
	if total != 0 || len(msgs) != 0 {
		t.Fatalf("non-member search found total=%d msgs=%d", total, len(msgs))
	}
	if err := f.st.SetBasicGroupDefaultBannedRights(ctx, f.alice.ID, f.groupID, database.BasicGroupBanViewMessages, banUntil(3600)); err != nil {
		t.Fatalf("ban view: %v", err)
	}
	total, msgs, err = f.st.SearchBasicGroupMessages(ctx, f.bob.ID, f.groupID, "searchable", false, false, 0, 0, 0, 0, 10)
	if err != nil {
		t.Fatalf("SearchBasicGroupMessages: %v", err)
	}
	if total != 0 || len(msgs) != 0 {
		t.Fatalf("view-banned search found total=%d msgs=%d", total, len(msgs))
	}
}

func TestBasicGroupDeleteChatRemovesDependentRows(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()
	msg := f.sendText(t, f.alice, "to-be-deleted")
	if _, err := f.st.DB.ExecContext(ctx, `INSERT INTO message_pins (owner_id,peer_id,msg_id) VALUES (?,?,?)`, f.groupID, f.groupID, msg.ID); err != nil {
		t.Fatalf("pin message: %v", err)
	}
	if _, err := f.st.DB.ExecContext(ctx, `INSERT INTO message_hidden (user_id,message_id) VALUES (?,?)`, f.bob.ID, msg.ID); err != nil {
		t.Fatalf("hide message: %v", err)
	}
	if _, err := f.st.DB.ExecContext(ctx, `INSERT INTO message_auth_key_visible (message_id,auth_key_id) VALUES (?,?)`, msg.ID, "testkey"); err != nil {
		t.Fatalf("auth key visible: %v", err)
	}
	if _, err := f.st.DB.ExecContext(ctx, `INSERT INTO message_auth_key_hidden (message_id,auth_key_id) VALUES (?,?)`, msg.ID, "testkey"); err != nil {
		t.Fatalf("auth key hidden: %v", err)
	}
	linkOut := replyRPC(t, f.d, testSession(f.alice.ID), &tg.MessagesExportChatInviteRequest{Peer: f.peer(), RequestNeeded: true})
	link := linkOut.(*tg.ChatInviteExported).Link
	if _, err := f.st.DB.ExecContext(ctx,
		`INSERT INTO basic_group_join_requests (chat_id,user_id,invite_key,date,about) VALUES (?,?,?,?, '')`,
		f.groupID, f.carol.ID, inviteToken(link), int(time.Now().Unix())); err != nil {
		t.Fatalf("seed join request: %v", err)
	}
	replyRPC(t, f.d, testSession(f.alice.ID), &tg.MessagesDeleteChatRequest{ChatID: f.chatID})

	checks := []struct {
		table string
		query string
		args  []any
	}{
		{"basic_groups", `SELECT COUNT(*) FROM basic_groups WHERE id=?`, []any{f.groupID}},
		{"basic_group_members", `SELECT COUNT(*) FROM basic_group_members WHERE chat_id=?`, []any{f.groupID}},
		{"basic_group_invites", `SELECT COUNT(*) FROM basic_group_invites WHERE chat_id=?`, []any{f.groupID}},
		{"basic_group_join_requests", `SELECT COUNT(*) FROM basic_group_join_requests WHERE chat_id=?`, []any{f.groupID}},
		{"messages", `SELECT COUNT(*) FROM messages WHERE to_id=?`, []any{f.groupID}},
		{"message_pins", `SELECT COUNT(*) FROM message_pins WHERE msg_id=?`, []any{msg.ID}},
		{"message_hidden", `SELECT COUNT(*) FROM message_hidden WHERE message_id=?`, []any{msg.ID}},
		{"message_auth_key_visible", `SELECT COUNT(*) FROM message_auth_key_visible WHERE message_id=?`, []any{msg.ID}},
		{"message_auth_key_hidden", `SELECT COUNT(*) FROM message_auth_key_hidden WHERE message_id=?`, []any{msg.ID}},
		{"scheduled_messages", `SELECT COUNT(*) FROM scheduled_messages WHERE peer_id=?`, []any{f.groupID}},
		{"user_updates", `SELECT COUNT(*) FROM user_updates WHERE peer_id=?`, []any{f.groupID}},
		{"dialog_read", `SELECT COUNT(*) FROM dialog_read WHERE peer_id=?`, []any{f.groupID}},
		{"dialog_meta", `SELECT COUNT(*) FROM dialog_meta WHERE peer_id=?`, []any{f.groupID}},
	}
	for _, check := range checks {
		var n int
		if err := f.st.DB.QueryRowContext(ctx, check.query, check.args...).Scan(&n); err != nil {
			t.Fatalf("check %s: %v", check.table, err)
		}
		if n != 0 {
			t.Fatalf("%s left %d rows after deleteChat", check.table, n)
		}
	}
}

func TestBasicGroupOfficialErrorStrings(t *testing.T) {
	f := newBasicGroupFixture(t)
	longTitle := strings.Repeat("a", maxBasicGroupTitleUTF16+1)
	_, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesCreateChatRequest{
		Title: longTitle,
		Users: []tg.InputUserClass{&tg.InputUser{UserID: f.bob.ID, AccessHash: f.bob.AccessHash}},
	})
	requireRPCError(t, err, "TITLE_INVALID")
	_, err = replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesEditChatTitleRequest{ChatID: f.chatID, Title: longTitle})
	requireRPCError(t, err, "TITLE_INVALID")
}

func TestBasicGroupViewBanBlocksFwdLimitInvite(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()
	f.sendText(t, f.alice, "pre-join-secret")
	if err := f.st.SetBasicGroupDefaultBannedRights(ctx, f.alice.ID, f.groupID, database.BasicGroupBanViewMessages, banUntil(3600)); err != nil {
		t.Fatalf("ban view: %v", err)
	}
	_, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesAddChatUserRequest{
		ChatID: f.chatID, UserID: &tg.InputUser{UserID: f.carol.ID, AccessHash: f.carol.AccessHash}, FwdLimit: 100,
	})
	requireRPCError(t, err, "CHAT_WRITE_FORBIDDEN")
	if _, _, err := f.st.GetBasicGroup(ctx, f.carol.ID, f.groupID); err == nil {
		t.Fatal("view-banned member added a new user")
	}
}

func TestBasicGroupViewBanBlocksLiveEditPush(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()
	msg := f.sendText(t, f.alice, "alice-original")
	if err := f.st.SetBasicGroupDefaultBannedRights(ctx, f.alice.ID, f.groupID, database.BasicGroupBanViewMessages, banUntil(3600)); err != nil {
		t.Fatalf("ban view: %v", err)
	}
	var leaked string
	f.d.push = func(userID int64, obj bin.Object) int {
		if userID == f.bob.ID {
			if u, ok := obj.(*tg.Updates); ok {
				for _, upd := range u.Updates {
					if edit, ok := upd.(*tg.UpdateEditMessage); ok {
						if m, ok := edit.Message.(*tg.Message); ok {
							leaked = m.Message
						}
					}
				}
			}
		}
		return 1
	}
	replyRPC(t, f.d, testSession(f.alice.ID), &tg.MessagesEditMessageRequest{
		Peer: f.peer(), ID: int(msg.ID), Message: "alice-edited-after-ban",
	})
	if leaked != "" {
		t.Fatalf("view-banned member received live edit push: %q", leaked)
	}
}

func TestBasicGroupHideChatJoinRequestNoOracleForRegularMembers(t *testing.T) {
	f := newBasicGroupFixture(t)
	dave := newTestUser(t, f.st, "JRO")
	linkOut := replyRPC(t, f.d, testSession(f.alice.ID), &tg.MessagesExportChatInviteRequest{
		Peer: f.peer(), RequestNeeded: true,
	})
	link := linkOut.(*tg.ChatInviteExported).Link
	_, err := callRPCAsErr(t, f.d, testSession(dave.ID), &tg.MessagesImportChatInviteRequest{Hash: link})
	requireRPCError(t, err, "INVITE_REQUEST_SENT")

	_, noRequest := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesHideChatJoinRequestRequest{
		Peer: f.peer(), UserID: &tg.InputUser{UserID: f.carol.ID, AccessHash: f.carol.AccessHash}, Approved: true,
	})
	_, withRequest := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesHideChatJoinRequestRequest{
		Peer: f.peer(), UserID: &tg.InputUser{UserID: dave.ID, AccessHash: dave.AccessHash}, Approved: true,
	})
	requireRPCError(t, noRequest, "CHAT_ADMIN_REQUIRED")
	requireRPCError(t, withRequest, "CHAT_ADMIN_REQUIRED")
}

func TestBasicGroupInviteOwnerCannotEnumerateOtherLinksRequests(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()
	dave := newTestUser(t, f.st, "JRE2")

	// Dave files a request through Alice's invite; Bob (a regular member with
	// his own active invite) must get the same error as for a nonexistent request.
	aliceOut := replyRPC(t, f.d, testSession(f.alice.ID), &tg.MessagesExportChatInviteRequest{
		Peer: f.peer(), RequestNeeded: true,
	})
	daveLink := aliceOut.(*tg.ChatInviteExported).Link
	_, err := callRPCAsErr(t, f.d, testSession(dave.ID), &tg.MessagesImportChatInviteRequest{Hash: daveLink})
	requireRPCError(t, err, "INVITE_REQUEST_SENT")
	replyRPC(t, f.d, testSession(f.bob.ID), &tg.MessagesExportChatInviteRequest{Peer: f.peer(), RequestNeeded: true})

	hide := func(target *database.User) error {
		_, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesHideChatJoinRequestRequest{
			Peer: f.peer(), UserID: &tg.InputUser{UserID: target.ID, AccessHash: target.AccessHash}, Approved: true,
		})
		return err
	}
	requireRPCError(t, hide(f.carol), "CHAT_ADMIN_REQUIRED")
	requireRPCError(t, hide(dave), "CHAT_ADMIN_REQUIRED")

	// An expired own invite must not enable enumeration either.
	if _, err := f.st.DB.ExecContext(ctx,
		`UPDATE basic_group_invites SET expire_date=? WHERE chat_id=? AND creator_id=?`,
		int(time.Now().Unix())-1, f.groupID, f.bob.ID); err != nil {
		t.Fatalf("expire bob invite: %v", err)
	}
	requireRPCError(t, hide(f.carol), "CHAT_ADMIN_REQUIRED")
	requireRPCError(t, hide(dave), "CHAT_ADMIN_REQUIRED")
}
