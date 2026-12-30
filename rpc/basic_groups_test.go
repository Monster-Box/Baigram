package rpc

import (
	"context"
	"strings"
	"testing"

	"github.com/gotd/td/tg"
)

func TestBasicGroupDefaultPrivateInvite(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")

	created, err := replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesCreateChatRequest{
		Title: "default invite", Users: []tg.InputUserClass{&tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash}},
	})
	if err != nil {
		t.Fatalf("createChat: %v", err)
	}
	invited, ok := created.(*tg.MessagesInvitedUsers)
	if !ok {
		t.Fatalf("createChat result = %T", created)
	}
	updates, ok := invited.Updates.(*tg.Updates)
	if !ok {
		t.Fatalf("createChat updates = %T", invited.Updates)
	}
	var chat *tg.Chat
	for _, c := range updates.Chats {
		if c, ok := c.(*tg.Chat); ok {
			chat = c
			break
		}
	}
	if chat == nil {
		t.Fatalf("createChat returned no chat")
	}
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM basic_group_invites WHERE chat_id=?`, -chat.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM basic_group_members WHERE chat_id=?`, -chat.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE to_id=?`, -chat.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM basic_groups WHERE id=?`, -chat.ID)
	})

	defaultInvite, err := st.GetBasicGroupDefaultInvite(ctx, -chat.ID)
	if err != nil {
		t.Fatalf("GetBasicGroupDefaultInvite: %v", err)
	}
	if defaultInvite == nil {
		t.Fatalf("createChat did not create a default permanent invite")
	}
	if defaultInvite.CreatorID != alice.ID || defaultInvite.ExpireDate != 0 || defaultInvite.UsageLimit != 0 {
		t.Fatalf("default invite = %+v, want permanent invite by creator %d", defaultInvite, alice.ID)
	}

	fullOut, err := replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesGetFullChatRequest{ChatID: chat.ID})
	if err != nil {
		t.Fatalf("getFullChat: %v", err)
	}
	full, ok := fullOut.(*tg.MessagesChatFull)
	if !ok {
		t.Fatalf("getFullChat result = %T", fullOut)
	}
	fullChat, ok := full.FullChat.(*tg.ChatFull)
	if !ok {
		t.Fatalf("chatFull = %T", full.FullChat)
	}
	exported, ok := fullChat.GetExportedInvite()
	if !ok {
		t.Fatalf("chatFull.exported_invite missing")
	}
	link, ok := exported.(*tg.ChatInviteExported)
	if !ok {
		t.Fatalf("chatFull.exported_invite = %T", exported)
	}
	if !link.Permanent || link.AdminID != alice.ID || link.Link != inviteLink(defaultInvite.Key) {
		t.Fatalf("chatFull.exported_invite = %+v, want permanent link %s by %d", link, inviteLink(defaultInvite.Key), alice.ID)
	}
	if len(defaultInvite.Key) != 16 || !strings.HasPrefix(link.Link, invitePrefix()) {
		t.Fatalf("invite link = %q, want 16-char hash under configured prefix %q", link.Link, invitePrefix())
	}

	listOut, err := replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesGetExportedChatInvitesRequest{
		Peer: &tg.InputPeerChat{ChatID: chat.ID}, AdminID: &tg.InputUserEmpty{},
	})
	if err != nil {
		t.Fatalf("getExportedChatInvites: %v", err)
	}
	list, ok := listOut.(*tg.MessagesExportedChatInvites)
	if !ok || len(list.Invites) != 1 {
		t.Fatalf("getExportedChatInvites = %T %+v, want 1 invite", listOut, list)
	}
	if got, ok := list.Invites[0].(*tg.ChatInviteExported); !ok || got.Link != inviteLink(defaultInvite.Key) {
		t.Fatalf("listed invite = %+v, want %s", list.Invites[0], inviteLink(defaultInvite.Key))
	}

	if got := inviteToken(link.Link); got != defaultInvite.Key {
		t.Fatalf("inviteToken(%q) = %q, want %q", link.Link, got, defaultInvite.Key)
	}
	prev := invitePrefix()
	SetInvitePrefix("https://invite.example.org/")
	if got := inviteToken("https://invite.example.org/+jcVgM_5YIg41ODcx"); got != "jcVgM_5YIg41ODcx" {
		t.Fatalf("configured prefix token = %q", got)
	}
	if got := inviteToken("https://t.me/+jcVgM_5YIg41ODcx"); got != "jcVgM_5YIg41ODcx" {
		t.Fatalf("legacy t.me/+ token = %q", got)
	}
	if got := inviteToken("https://t.me/joinchat/jcVgM_5YIg41ODcx"); got != "jcVgM_5YIg41ODcx" {
		t.Fatalf("legacy joinchat token = %q", got)
	}
	if got := inviteToken("https://invite.example.org/+bad/link"); got != "" {
		t.Fatalf("invalid link accepted: %q", got)
	}
	SetInvitePrefix(prev)

	_, err = replyRPCErr(t, d, testSession(carol.ID), &tg.MessagesGetFullChatRequest{ChatID: chat.ID})
	requireRPCError(t, err, "CHAT_ID_INVALID")

	if _, err := st.DB.ExecContext(ctx, `DELETE FROM basic_group_invites WHERE chat_id=?`, -chat.ID); err != nil {
		t.Fatalf("clear invites: %v", err)
	}
	if err := st.BackfillBasicGroupInvites(ctx); err != nil {
		t.Fatalf("BackfillBasicGroupInvites: %v", err)
	}
	backfilled, err := st.GetBasicGroupDefaultInvite(ctx, -chat.ID)
	if err != nil {
		t.Fatalf("GetBasicGroupDefaultInvite after backfill: %v", err)
	}
	if backfilled == nil || backfilled.Key == defaultInvite.Key {
		t.Fatalf("backfill did not create a fresh default invite: %+v", backfilled)
	}
}
