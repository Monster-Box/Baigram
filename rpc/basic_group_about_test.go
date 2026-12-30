package rpc

import (
	"context"
	"strings"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func groupFullAbout(t *testing.T, d *Dispatcher, viewerID, chatID int64) (string, int64) {
	t.Helper()
	out, err := callRPCAsErr(t, d, testSession(viewerID), &tg.MessagesGetFullChatRequest{ChatID: chatID})
	if err != nil {
		t.Fatalf("getFullChat: %v", err)
	}
	full, ok := out.(*tg.MessagesChatFull)
	if !ok {
		t.Fatalf("getFullChat returned %T", out)
	}
	chatFull, ok := full.FullChat.(*tg.ChatFull)
	if !ok {
		t.Fatalf("fullChat is %T", full.FullChat)
	}
	var version int64
	if chat, ok := full.Chats[0].(*tg.Chat); ok {
		version = int64(chat.Version)
	}
	return chatFull.About, version
}

func hasPushUpdateChat(pushes []capturedPush, userID, chatID int64, version int64) bool {
	for _, p := range pushes {
		if p.userID != userID {
			continue
		}
		upd, ok := p.obj.(*tg.Updates)
		if !ok {
			continue
		}
		hasUpdate := false
		for _, item := range upd.Updates {
			if uc, ok := item.(*tg.UpdateChat); ok && uc.ChatID == chatID {
				hasUpdate = true
			}
		}
		if !hasUpdate {
			continue
		}
		for _, c := range upd.Chats {
			if chat, ok := c.(*tg.Chat); ok && chat.ID == chatID && (version == 0 || int64(chat.Version) == version) {
				return true
			}
		}
	}
	return false
}

func TestBasicGroupAbout(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()

	initialAbout, initialVersion := groupFullAbout(t, f.d, f.bob.ID, f.chatID)
	if initialAbout != "" {
		t.Fatalf("initial about=%q, want empty", initialAbout)
	}

	var pushes []capturedPush
	f.d.SetPusher(func(userID int64, obj bin.Object) int {
		pushes = append(pushes, capturedPush{userID: userID, obj: obj})
		return 1
	})

	// Only basic-group peers are accepted by this handler.
	_, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesEditChatAboutRequest{
		Peer: inputPeerOf(f.bob), About: "not a group",
	})
	requireRPCError(t, err, "PEER_ID_INVALID")

	// Non-members cannot edit or read the group.
	_, err = callRPCAsErr(t, f.d, testSession(f.carol.ID), &tg.MessagesEditChatAboutRequest{
		Peer: f.peer(), About: "intruder",
	})
	requireRPCError(t, err, "CHAT_ID_INVALID")
	_, err = callRPCAsErr(t, f.d, testSession(f.carol.ID), &tg.MessagesGetFullChatRequest{ChatID: f.chatID})
	requireRPCError(t, err, "CHAT_ID_INVALID")

	// Owner sets the description.
	about := "群简介第一行\n第二行"
	out, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesEditChatAboutRequest{
		Peer: f.peer(), About: about,
	})
	if err != nil {
		t.Fatalf("editChatAbout: %v", err)
	}
	if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("editChatAbout returned %T, want BoolTrue", out)
	}
	gotAbout, version := groupFullAbout(t, f.d, f.bob.ID, f.chatID)
	if gotAbout != about {
		t.Fatalf("about after edit=%q, want %q", gotAbout, about)
	}
	if version <= initialVersion {
		t.Fatalf("chat version did not advance: before=%d after=%d", initialVersion, version)
	}
	var stored string
	if err := f.st.DB.QueryRow(`SELECT about FROM basic_groups WHERE id=?`, f.groupID).Scan(&stored); err != nil {
		t.Fatalf("read stored about: %v", err)
	}
	if stored != about {
		t.Fatalf("stored about=%q, want %q", stored, about)
	}
	if !hasPushUpdateChat(pushes, f.bob.ID, f.chatID, version) {
		t.Fatalf("member did not receive updateChat with new version: %#v", pushes)
	}
	if !hasPushUpdateChat(pushes, f.alice.ID, f.chatID, version) {
		t.Fatalf("owner did not receive updateChat with new version: %#v", pushes)
	}

	// Invite preview carries the description.
	invite, err := f.st.GetBasicGroupDefaultInvite(ctx, f.groupID)
	if err != nil || invite == nil {
		t.Fatalf("default invite: %v", err)
	}
	previewOut, err := callRPCAsErr(t, f.d, testSession(f.carol.ID), &tg.MessagesCheckChatInviteRequest{Hash: invite.Key})
	if err != nil {
		t.Fatalf("checkChatInvite: %v", err)
	}
	preview, ok := previewOut.(*tg.ChatInvite)
	if !ok {
		t.Fatalf("checkChatInvite returned %T", previewOut)
	}
	if previewAbout, ok := preview.GetAbout(); !ok || previewAbout != about {
		t.Fatalf("invite about=%q ok=%v, want %q", previewAbout, ok, about)
	}

	// Same description is rejected with the method-specific error.
	_, err = callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesEditChatAboutRequest{
		Peer: f.peer(), About: about,
	})
	requireRPCError(t, err, "CHAT_ABOUT_NOT_MODIFIED")

	// A regular member may edit while ChangeInfo is allowed.
	if _, err := callRPCAsErr(t, f.d, testSession(f.bob.ID), &tg.MessagesEditChatAboutRequest{
		Peer: f.peer(), About: "member about",
	}); err != nil {
		t.Fatalf("member editChatAbout: %v", err)
	}
	if got, _ := groupFullAbout(t, f.d, f.alice.ID, f.chatID); got != "member about" {
		t.Fatalf("about after member edit=%q", got)
	}

	// Once ChangeInfo is restricted, members are denied but the owner is not.
	if _, err := f.st.DB.Exec(`UPDATE basic_groups SET default_banned_rights=default_banned_rights|?, default_rights_until=0 WHERE id=?`,
		database.BasicGroupBanChangeInfo, f.groupID); err != nil {
		t.Fatalf("ban change info: %v", err)
	}
	_, err = callRPCAsErr(t, f.d, testSession(f.bob.ID), &tg.MessagesEditChatAboutRequest{
		Peer: f.peer(), About: "blocked",
	})
	requireRPCError(t, err, "CHAT_WRITE_FORBIDDEN")
	if got, _ := groupFullAbout(t, f.d, f.alice.ID, f.chatID); got != "member about" {
		t.Fatalf("denied edit changed about=%q", got)
	}
	if _, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesEditChatAboutRequest{
		Peer: f.peer(), About: "owner after ban",
	}); err != nil {
		t.Fatalf("owner editChatAbout after ban: %v", err)
	}

	// Length limit: 255 characters accepted, 256 rejected.
	if _, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesEditChatAboutRequest{
		Peer: f.peer(), About: strings.Repeat("a", 255),
	}); err != nil {
		t.Fatalf("255-char about rejected: %v", err)
	}
	_, err = callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesEditChatAboutRequest{
		Peer: f.peer(), About: strings.Repeat("a", 256),
	})
	requireRPCError(t, err, "CHAT_ABOUT_TOO_LONG")
	if got, _ := groupFullAbout(t, f.d, f.alice.ID, f.chatID); got != strings.Repeat("a", 255) {
		t.Fatalf("about after too-long edit changed unexpectedly")
	}

	// Clearing the description removes it from the full chat and invite preview.
	if _, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesEditChatAboutRequest{
		Peer: f.peer(), About: "",
	}); err != nil {
		t.Fatalf("clear about: %v", err)
	}
	if got, _ := groupFullAbout(t, f.d, f.bob.ID, f.chatID); got != "" {
		t.Fatalf("about after clear=%q, want empty", got)
	}
	previewOut, err = callRPCAsErr(t, f.d, testSession(f.carol.ID), &tg.MessagesCheckChatInviteRequest{Hash: invite.Key})
	if err != nil {
		t.Fatalf("checkChatInvite after clear: %v", err)
	}
	preview = previewOut.(*tg.ChatInvite)
	if got, ok := preview.GetAbout(); ok || got != "" {
		t.Fatalf("invite about after clear=%q ok=%v, want unset", got, ok)
	}
}
