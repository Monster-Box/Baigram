package rpc

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/Monster-Box/Baigram/database"
)

func testSettings(blur bool, bg int) tg.WallPaperSettings {
	var s tg.WallPaperSettings
	if blur {
		s.SetBlur(true)
	}
	s.SetBackgroundColor(bg)
	return s
}

func findWallPaperServiceMessage(t *testing.T, upd *tg.Updates, wantSame, wantForBoth bool) (*tg.MessageActionSetChatWallPaper, int) {
	t.Helper()
	for _, item := range upd.Updates {
		newMsg, ok := item.(*tg.UpdateNewMessage)
		if !ok {
			continue
		}
		svc, ok := newMsg.Message.(*tg.MessageService)
		if !ok {
			continue
		}
		action, ok := svc.Action.(*tg.MessageActionSetChatWallPaper)
		if !ok {
			continue
		}
		if action.Same != wantSame || action.ForBoth != wantForBoth {
			t.Fatalf("wallpaper action same=%v for_both=%v, want same=%v for_both=%v",
				action.Same, action.ForBoth, wantSame, wantForBoth)
		}
		return action, svc.ID
	}
	t.Fatalf("no setChatWallPaper service message in updates: %#v", upd.Updates)
	return nil, 0
}

func capturePushes(d *Dispatcher) *[]pushedUpdate {
	pushes := &[]pushedUpdate{}
	d.SetPusher(func(userID int64, obj bin.Object) int {
		updates, ok := obj.(*tg.Updates)
		if !ok {
			return 0
		}
		*pushes = append(*pushes, pushedUpdate{uid: userID, upd: updates})
		return 1
	})
	return pushes
}

func pushesFor(pushes []pushedUpdate, uid int64) []*tg.Updates {
	var out []*tg.Updates
	for _, p := range pushes {
		if p.uid == uid {
			out = append(out, p.upd)
		}
	}
	return out
}

func hasPeerWallPaperUpdate(updates []*tg.Updates, peerID int64, overridden bool) bool {
	for _, upd := range updates {
		for _, item := range upd.Updates {
			update, ok := item.(*tg.UpdatePeerWallpaper)
			if !ok {
				continue
			}
			peer, ok := update.Peer.(*tg.PeerUser)
			if !ok || peer.UserID != peerID {
				continue
			}
			if update.WallpaperOverridden != overridden {
				continue
			}
			return true
		}
	}
	return false
}

func sendWallPaperReq(t *testing.T, d *Dispatcher, viewer *database.User, peer *database.User, wp tg.InputWallPaperClass, settings *tg.WallPaperSettings, forBoth bool) (*tg.Updates, error) {
	t.Helper()
	req := &tg.MessagesSetChatWallPaperRequest{Peer: inputPeerOf(peer)}
	if wp != nil {
		req.SetWallpaper(wp)
	}
	if settings != nil {
		req.SetSettings(*settings)
	}
	if forBoth {
		req.SetForBoth(true)
	}
	out, err := callRPCAsErr(t, d, testSession(viewer.ID), req)
	if err != nil {
		return nil, err
	}
	upd, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("setChatWallPaper returned %T", out)
	}
	return upd, nil
}

func TestWallPaperSyncPremiumAndList(t *testing.T) {
	saveAndRestoreWallPapers(t)
	dir, _, _ := writeWallPaperTestFixture(t)
	if err := LoadWallPapers(dir); err != nil {
		t.Fatalf("LoadWallPapers: %v", err)
	}
	saveAndRestoreThemes(t)
	themeDir, _, _, _ := writeThemeTestFixture(t)
	if err := LoadThemes(themeDir); err != nil {
		t.Fatalf("LoadThemes: %v", err)
	}
	prevSecret := fileReferenceSecret
	SetFileReferenceSecret(nil)
	t.Cleanup(func() { SetFileReferenceSecret(prevSecret) })

	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "WpA")
	bob := newTestUser(t, st, "WpB")
	carol := newTestUser(t, st, "WpC")
	ctx := context.Background()

	// Unauthenticated requests must be rejected.
	var saveReq tg.AccountSaveWallPaperRequest
	saveReq.Wallpaper = &tg.InputWallPaper{ID: 2001, AccessHash: 9001}
	_, err := callRPCAsErr(t, d, testSession(0), &saveReq)
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")
	var installReq tg.AccountInstallWallPaperRequest
	installReq.Wallpaper = &tg.InputWallPaper{ID: 2001, AccessHash: 9001}
	_, err = callRPCAsErr(t, d, testSession(0), &installReq)
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")
	_, err = callRPCAsErr(t, d, testSession(0), &tg.AccountResetWallPapersRequest{})
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")
	_, err = callRPCAsErr(t, d, testSession(0), &tg.AccountUploadWallPaperRequest{
		File: &tg.InputFile{ID: 1, Parts: 1, Name: "wallpaper.jpg"}, MimeType: "image/jpeg",
	})
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")
	var setReq tg.MessagesSetChatWallPaperRequest
	setReq.Peer = inputPeerOf(bob)
	setReq.SetWallpaper(&tg.InputWallPaper{ID: 2001, AccessHash: 9001})
	_, err = callRPCAsErr(t, d, testSession(0), &setReq)
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")

	// Establish a private dialog between alice and bob.
	sendOut, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: inputPeerOf(bob), Message: "hello", RandomID: time.Now().UnixNano(),
	})
	if err != nil {
		t.Fatalf("seed dialog message: %v", err)
	}
	var plainMessageID int
	for _, item := range sendOut.(*tg.Updates).Updates {
		if upd, ok := item.(*tg.UpdateNewMessage); ok {
			if msg, ok := upd.Message.(*tg.Message); ok {
				plainMessageID = msg.ID
			}
		}
	}

	// Cross-user denial: carol cannot address alice or bob with a forged
	// access hash.
	badPeer := &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash ^ 1}
	badReq := &tg.MessagesSetChatWallPaperRequest{Peer: badPeer}
	badReq.SetWallpaper(&tg.InputWallPaper{ID: 2001, AccessHash: 9001})
	_, err = callRPCAsErr(t, d, testSession(carol.ID), badReq)
	requireRPCError(t, err, "PEER_ID_INVALID")
	badPeerAlice := &tg.InputPeerUser{UserID: alice.ID, AccessHash: alice.AccessHash ^ 1}
	badReq = &tg.MessagesSetChatWallPaperRequest{Peer: badPeerAlice}
	badReq.SetWallpaper(&tg.InputWallPaper{ID: 2001, AccessHash: 9001})
	_, err = callRPCAsErr(t, d, testSession(carol.ID), badReq)
	requireRPCError(t, err, "PEER_ID_INVALID")

	stale, _ := callRPCAsErr(t, d, testSession(bob.ID), &tg.MessagesSendMessageRequest{
		Peer: inputPeerOf(alice), Message: "hey", RandomID: time.Now().UnixNano(),
	})
	_ = stale
	msgCountBetween := func() int {
		var count int
		if err := st.DB.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM messages WHERE (from_id=? AND to_id=?) OR (from_id=? AND to_id=?)`,
			alice.ID, bob.ID, bob.ID, alice.ID).Scan(&count); err != nil {
			t.Fatalf("count messages: %v", err)
		}
		return count
	}

	// Regular (non-premium) user: wallpaper applies only to own side, a service
	// message is sent, and the wallpaper lands in the caller's wallpaper list.
	pushes := capturePushes(d)
	settings := testSettings(true, 0x112233)
	upd, err := sendWallPaperReq(t, d, alice, bob, &tg.InputWallPaper{ID: 2001, AccessHash: 9001}, &settings, false)
	if err != nil {
		t.Fatalf("alice set wallpaper: %v", err)
	}
	action, msgID := findWallPaperServiceMessage(t, upd, false, false)
	wp, ok := action.Wallpaper.(*tg.WallPaper)
	if !ok || wp.ID != 2001 {
		t.Fatalf("service wallpaper = %#v, want catalog 2001", action.Wallpaper)
	}
	if ws, ok := wp.GetSettings(); !ok || !ws.Blur {
		t.Fatalf("service wallpaper settings = %+v ok=%v, want blur", ws, ok)
	}
	if _, found, err := st.GetChatWallPaper(ctx, alice.ID, bob.ID); err != nil || !found {
		t.Fatalf("alice chat wallpaper found=%v err=%v", found, err)
	}
	if _, found, err := st.GetChatWallPaper(ctx, bob.ID, alice.ID); err != nil || found {
		t.Fatalf("non-premium set must not sync peer side: found=%v err=%v", found, err)
	}
	bobPushes := pushesFor(*pushes, bob.ID)
	if len(bobPushes) == 0 {
		t.Fatal("bob did not receive the wallpaper service message push")
	}
	if hasPeerWallPaperUpdate(bobPushes, alice.ID, false) || hasPeerWallPaperUpdate(bobPushes, alice.ID, true) {
		t.Fatal("non-forBoth wallpaper change must not push updatePeerWallpaper")
	}
	if hasPeerWallPaperUpdate(pushesFor(*pushes, alice.ID), bob.ID, false) {
		t.Fatal("unexpected updatePeerWallpaper to caller")
	}

	// "你设置的背景图片会自动同步到壁纸列表": alice's list now contains the wallpaper.
	listOut := callRPCAs(t, d, testSession(alice.ID), &tg.AccountGetWallPapersRequest{})
	aliceList, ok := listOut.(*tg.AccountWallPapers)
	if !ok {
		t.Fatalf("getWallPapers returned %T", listOut)
	}
	if aliceList.Hash == 123456789 {
		t.Fatal("alice wallpaper hash did not change after saving a wallpaper")
	}
	found2001 := false
	for _, item := range aliceList.Wallpapers {
		if w, ok := item.(*tg.WallPaper); ok && w.ID == 2001 {
			found2001 = true
			if ws, ok := w.GetSettings(); !ok || !ws.Blur {
				t.Fatalf("listed wallpaper settings=%+v ok=%v, want saved blur", ws, ok)
			}
		}
	}
	if !found2001 {
		t.Fatalf("alice wallpaper list missing saved 2001: %#v", aliceList.Wallpapers)
	}
	if notMod := callRPCAs(t, d, testSession(alice.ID), &tg.AccountGetWallPapersRequest{Hash: aliceList.Hash}); func() bool {
		_, ok := notMod.(*tg.AccountWallPapersNotModified)
		return ok
	}() != true {
		t.Fatalf("matching alice wallpaper hash returned %T", notMod)
	}
	bobList := callRPCAs(t, d, testSession(bob.ID), &tg.AccountGetWallPapersRequest{}).(*tg.AccountWallPapers)
	if bobList.Hash != 123456789 || len(bobList.Wallpapers) != 3 {
		t.Fatalf("bob wallpaper list hash=%d len=%d, want untouched catalog", bobList.Hash, len(bobList.Wallpapers))
	}

	// UserFull exposes the viewer's own chat wallpaper.
	fullOut := callRPCAs(t, d, testSession(alice.ID), &tg.UsersGetFullUserRequest{
		ID: &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
	})
	full := fullOut.(*tg.UsersUserFull).FullUser
	if fw, ok := full.GetWallpaper(); !ok {
		t.Fatal("alice UserFull(bob) missing wallpaper")
	} else if fw.(*tg.WallPaper).ID != 2001 {
		t.Fatalf("alice UserFull wallpaper = %#v", fw)
	}
	if full.WallpaperOverridden {
		t.Fatal("alice UserFull wallpaper unexpectedly overridden")
	}

	// Non-premium cannot force the wallpaper on both sides.
	beforeCount := msgCountBetween()
	settings2002 := testSettings(false, 0x445566)
	_, err = sendWallPaperReq(t, d, bob, alice, &tg.InputWallPaper{ID: 2002, AccessHash: 9002}, &settings2002, true)
	var rpcErr *tgerr.Error
	if !errors.As(err, &rpcErr) || rpcErr.Code != 400 || rpcErr.Message != tg.ErrPremiumAccountRequired {
		t.Fatalf("non-premium for_both error = %v, want 400 %s", err, tg.ErrPremiumAccountRequired)
	}
	if _, found, _ := st.GetChatWallPaper(ctx, bob.ID, alice.ID); found {
		t.Fatal("rejected for_both must not persist peer chat wallpaper")
	}
	if got := msgCountBetween(); got != beforeCount {
		t.Fatalf("rejected for_both created messages: %d -> %d", beforeCount, got)
	}

	// Non-premium peer applies the wallpaper manually by clicking the service message.
	applyReq := &tg.MessagesSetChatWallPaperRequest{Peer: inputPeerOf(alice)}
	applyReq.SetID(msgID)
	applyOut, err := callRPCAsErr(t, d, testSession(bob.ID), applyReq)
	if err != nil {
		t.Fatalf("bob apply service wallpaper: %v", err)
	}
	applyAction, _ := findWallPaperServiceMessage(t, applyOut.(*tg.Updates), true, false)
	if w, ok := applyAction.Wallpaper.(*tg.WallPaper); !ok || w.ID != 2001 {
		t.Fatalf("applied wallpaper = %#v, want 2001", applyAction.Wallpaper)
	}
	if stored, found, err := st.GetChatWallPaper(ctx, bob.ID, alice.ID); err != nil || !found || stored.Overridden {
		t.Fatalf("bob chat wallpaper after manual apply found=%v overridden=%v err=%v", found, stored.Overridden, err)
	}
	bobList = callRPCAs(t, d, testSession(bob.ID), &tg.AccountGetWallPapersRequest{}).(*tg.AccountWallPapers)
	bobHas2001 := false
	for _, item := range bobList.Wallpapers {
		if w, ok := item.(*tg.WallPaper); ok && w.ID == 2001 {
			bobHas2001 = true
		}
	}
	if !bobHas2001 {
		t.Fatal("manual apply did not add wallpaper to bob's list")
	}
	_, err = sendWallPaperReq(t, d, bob, alice, nil, nil, false)
	requireRPCError(t, err, "WALLPAPER_INVALID")
	badApply := &tg.MessagesSetChatWallPaperRequest{Peer: inputPeerOf(alice)}
	badApply.SetID(plainMessageID)
	_, err = callRPCAsErr(t, d, testSession(bob.ID), badApply)
	requireRPCError(t, err, "WALLPAPER_NOT_FOUND")
	missingApply := &tg.MessagesSetChatWallPaperRequest{Peer: inputPeerOf(alice)}
	missingApply.SetID(1 << 30)
	_, err = callRPCAsErr(t, d, testSession(bob.ID), missingApply)
	requireRPCError(t, err, "WALLPAPER_NOT_FOUND")

	// Bob picks his own wallpaper before alice forces one on him.
	if _, err := sendWallPaperReq(t, d, bob, alice, &tg.InputWallPaper{ID: 2002, AccessHash: 9002}, &settings2002, false); err != nil {
		t.Fatalf("bob set own wallpaper: %v", err)
	}
	// A stray revert must not delete bob's own (non-overridden) wallpaper.
	beforeCount = msgCountBetween()
	revertOwnReq := &tg.MessagesSetChatWallPaperRequest{Peer: inputPeerOf(alice)}
	revertOwnReq.SetRevert(true)
	revertOwnOut, err := callRPCAsErr(t, d, testSession(bob.ID), revertOwnReq)
	if err != nil {
		t.Fatalf("revert own wallpaper: %v", err)
	}
	if upd, ok := revertOwnOut.(*tg.Updates); !ok || len(upd.Updates) != 0 {
		t.Fatalf("revert own updates = %#v, want empty updates", revertOwnOut)
	}
	if got := msgCountBetween(); got != beforeCount {
		t.Fatalf("revert own created messages: %d -> %d", beforeCount, got)
	}
	if stored, found, err := st.GetChatWallPaper(ctx, bob.ID, alice.ID); err != nil || !found || stored.Overridden {
		t.Fatalf("revert own changed bob state: found=%v overridden=%v err=%v", found, stored.Overridden, err)
	} else if !strings.Contains(stored.WallpaperJSON, `"id":2002`) {
		t.Fatalf("revert own lost bob's wallpaper: %q", stored.WallpaperJSON)
	}

	// Arbitrary InputWallPaperNoFile IDs can be saved and unsaved as no-file
	// wallpapers; unsaving a catalog wallpaper with a nofile input still
	// removes the cross-kind saved entry.
	callRPCAs(t, d, testSession(alice.ID), &tg.AccountSaveWallPaperRequest{
		Wallpaper: &tg.InputWallPaperNoFile{ID: 424242},
		Settings:  testSettings(false, 0x111213),
	})
	if saved, found, err := st.SavedWallPaper(ctx, alice.ID, wallPaperKindNoFile, 424242); err != nil || !found {
		t.Fatalf("arbitrary nofile save found=%v saved=%+v err=%v", found, saved, err)
	}
	callRPCAs(t, d, testSession(alice.ID), &tg.AccountSaveWallPaperRequest{
		Wallpaper: &tg.InputWallPaperNoFile{ID: 424242},
		Unsave:    true,
	})
	if _, found, err := st.SavedWallPaper(ctx, alice.ID, wallPaperKindNoFile, 424242); err != nil || found {
		t.Fatalf("arbitrary nofile unsave found=%v err=%v", found, err)
	}
	callRPCAs(t, d, testSession(alice.ID), &tg.AccountSaveWallPaperRequest{
		Wallpaper: &tg.InputWallPaper{ID: 2001, AccessHash: 9001},
	})
	callRPCAs(t, d, testSession(alice.ID), &tg.AccountSaveWallPaperRequest{
		Wallpaper: &tg.InputWallPaperNoFile{ID: 2001},
		Unsave:    true,
	})
	if _, found, err := st.SavedWallPaper(ctx, alice.ID, wallPaperKindCatalog, 2001); err != nil || found {
		t.Fatalf("cross-kind nofile unsave left catalog saved entry: found=%v err=%v", found, err)
	}
	// A saved nofile entry matches the catalog wallpaper by ID in both
	// getWallPaper and getMultiWallPapers, and replaces it in the list.
	callRPCAs(t, d, testSession(alice.ID), &tg.AccountSaveWallPaperRequest{
		Wallpaper: &tg.InputWallPaperNoFile{ID: 2002},
		Settings:  testSettings(true, 0x334455),
	})
	aliceList = callRPCAs(t, d, testSession(alice.ID), &tg.AccountGetWallPapersRequest{}).(*tg.AccountWallPapers)
	count2002 := 0
	for _, item := range aliceList.Wallpapers {
		var id int64
		switch w := item.(type) {
		case *tg.WallPaper:
			id = w.ID
		case *tg.WallPaperNoFile:
			id = w.ID
		}
		if id != 2002 {
			continue
		}
		count2002++
		var ws tg.WallPaperSettings
		var has bool
		switch w := item.(type) {
		case *tg.WallPaper:
			ws, has = w.GetSettings()
		case *tg.WallPaperNoFile:
			ws, has = w.GetSettings()
		}
		if !has {
			t.Fatal("cross-kind saved 2002 missing settings in list")
		} else if bg, ok := ws.GetBackgroundColor(); !ok || bg != 0x334455 {
			t.Fatalf("cross-kind saved 2002 list background = %x", bg)
		}
	}
	if count2002 != 1 {
		t.Fatalf("cross-kind saved nofile 2002 duplicated catalog entry: count=%d", count2002)
	}
	multiOut := callRPCAs(t, d, testSession(alice.ID), &tg.AccountGetMultiWallPapersRequest{
		Wallpapers: []tg.InputWallPaperClass{&tg.InputWallPaper{ID: 2002, AccessHash: 9002}},
	})
	multiVec, ok := multiOut.(wallPaperVector)
	if !ok || len(multiVec) != 1 {
		t.Fatalf("getMultiWallPapers cross-kind = %#v", multiOut)
	}
	if w, ok := multiVec[0].(*tg.WallPaper); !ok || w.ID != 2002 {
		t.Fatalf("getMultiWallPapers 2002 = %#v", multiVec[0])
	} else if ws, ok := w.GetSettings(); !ok {
		t.Fatal("getMultiWallPapers cross-kind missing settings")
	} else if bg, ok := ws.GetBackgroundColor(); !ok || bg != 0x334455 {
		t.Fatalf("getMultiWallPapers cross-kind background = %x", bg)
	}
	callRPCAs(t, d, testSession(alice.ID), &tg.AccountSaveWallPaperRequest{
		Wallpaper: &tg.InputWallPaperNoFile{ID: 2002},
		Unsave:    true,
	})

	// Premium allowlist via users.premium: alice can now force for_both.
	if err := st.SetUserPremium(ctx, alice.ID, true); err != nil {
		t.Fatalf("set premium: %v", err)
	}
	premiumUser, err := st.GetUserByID(ctx, alice.ID)
	if err != nil || !premiumUser.Premium {
		t.Fatalf("premium user reload: premium=%v err=%v", premiumUser.Premium, err)
	}
	premiumFull := callRPCAs(t, d, testSession(bob.ID), &tg.UsersGetFullUserRequest{
		ID: &tg.InputUser{UserID: alice.ID, AccessHash: alice.AccessHash},
	}).(*tg.UsersUserFull)
	premiumTL, ok := premiumFull.Users[0].(*tg.User)
	if !ok || !premiumTL.Premium {
		t.Fatalf("TL user premium flag = %#v, want true", premiumFull.Users[0])
	}

	*pushes = nil
	forcedOut, err := sendWallPaperReq(t, d, alice, bob, &tg.InputWallPaperSlug{Slug: "test-slug"}, nil, true)
	if err != nil {
		t.Fatalf("premium for_both: %v", err)
	}
	forcedAction, _ := findWallPaperServiceMessage(t, forcedOut, false, true)
	if w, ok := forcedAction.Wallpaper.(*tg.WallPaper); !ok || w.ID != 2001 {
		t.Fatalf("forced wallpaper = %#v, want 2001", forcedAction.Wallpaper)
	}
	bobStored, found, err := st.GetChatWallPaper(ctx, bob.ID, alice.ID)
	if err != nil || !found || !bobStored.Overridden {
		t.Fatalf("premium for_both peer state found=%v stored=%+v err=%v", found, bobStored, err)
	}
	if !strings.Contains(bobStored.WallpaperJSON, `"id":2001`) {
		t.Fatalf("forced peer wallpaper JSON = %q, want 2001", bobStored.WallpaperJSON)
	}
	if !strings.Contains(bobStored.PrevWallpaperJSON, `"id":2002`) {
		t.Fatalf("forced peer previous wallpaper JSON = %q, want bob's 2002", bobStored.PrevWallpaperJSON)
	}
	bobPushes = pushesFor(*pushes, bob.ID)
	if !hasPeerWallPaperUpdate(bobPushes, alice.ID, true) {
		t.Fatalf("bob missing updatePeerWallpaper(overridden=true): %#v", bobPushes)
	}
	senderHasUpdate := false
	for _, item := range forcedOut.Updates {
		selfUpdate, ok := item.(*tg.UpdatePeerWallpaper)
		if !ok {
			continue
		}
		if peer, ok := selfUpdate.Peer.(*tg.PeerUser); ok && peer.UserID == bob.ID && !selfUpdate.WallpaperOverridden {
			if w, has := selfUpdate.GetWallpaper(); !has {
				t.Fatal("sender updatePeerWallpaper missing wallpaper")
			} else if ww, ok := w.(*tg.WallPaper); !ok || ww.ID != 2001 {
				t.Fatalf("sender updatePeerWallpaper wallpaper = %#v", w)
			}
			senderHasUpdate = true
		}
	}
	if !senderHasUpdate {
		t.Fatalf("sender response missing updatePeerWallpaper(peer=bob): %#v", forcedOut.Updates)
	}
	if !hasPeerWallPaperUpdate(pushesFor(*pushes, alice.ID), bob.ID, false) {
		t.Fatalf("alice other devices missing updatePeerWallpaper: %#v", pushesFor(*pushes, alice.ID))
	}
	overriddenFull := callRPCAs(t, d, testSession(bob.ID), &tg.UsersGetFullUserRequest{
		ID: &tg.InputUser{UserID: alice.ID, AccessHash: alice.AccessHash},
	}).(*tg.UsersUserFull).FullUser
	if !overriddenFull.WallpaperOverridden {
		t.Fatal("bob UserFull(alice) missing wallpaper_overridden")
	}

	// Bob reverts the forced wallpaper on his side only.
	beforeCount = msgCountBetween()
	revertReq := &tg.MessagesSetChatWallPaperRequest{Peer: inputPeerOf(alice)}
	revertReq.SetRevert(true)
	revertOut, err := callRPCAsErr(t, d, testSession(bob.ID), revertReq)
	if err != nil {
		t.Fatalf("bob revert: %v", err)
	}
	if upd, ok := revertOut.(*tg.Updates); !ok || len(upd.Updates) != 0 {
		t.Fatalf("revert updates = %#v, want empty updates", revertOut)
	}
	if got := msgCountBetween(); got != beforeCount {
		t.Fatalf("revert created messages: %d -> %d", beforeCount, got)
	}
	reverted, found, err := st.GetChatWallPaper(ctx, bob.ID, alice.ID)
	if err != nil || !found || reverted.Overridden {
		t.Fatalf("after revert found=%v overridden=%v err=%v", found, reverted.Overridden, err)
	}
	if !strings.Contains(reverted.WallpaperJSON, `"id":2002`) {
		t.Fatalf("revert wallpaper JSON = %q, want bob's 2002", reverted.WallpaperJSON)
	}
	aliceSide, found, err := st.GetChatWallPaper(ctx, alice.ID, bob.ID)
	if err != nil || !found || !strings.Contains(aliceSide.WallpaperJSON, `"id":2001`) {
		t.Fatalf("revert must not change alice's side: found=%v stored=%+v err=%v", found, aliceSide, err)
	}

	// account.saveWallPaper / unsave / installWallPaper / resetWallPapers.
	if out := callRPCAs(t, d, testSession(alice.ID), &tg.AccountSaveWallPaperRequest{
		Wallpaper: &tg.InputWallPaper{ID: 2002, AccessHash: 9002},
		Settings:  settings2002,
	}); out == nil {
		t.Fatal("saveWallPaper returned nil")
	}
	aliceList = callRPCAs(t, d, testSession(alice.ID), &tg.AccountGetWallPapersRequest{}).(*tg.AccountWallPapers)
	has2002 := false
	for _, item := range aliceList.Wallpapers {
		if w, ok := item.(*tg.WallPaper); ok && w.ID == 2002 {
			has2002 = true
			if ws, ok := w.GetSettings(); !ok {
				t.Fatalf("saved 2002 missing settings")
			} else if bg, ok := ws.GetBackgroundColor(); !ok || bg != 0x445566 {
				t.Fatalf("saved 2002 background = %d ok=%v", bg, ok)
			}
		}
	}
	if !has2002 {
		t.Fatal("saveWallPaper did not expose wallpaper 2002 in getWallPapers")
	}
	callRPCAs(t, d, testSession(alice.ID), &tg.AccountSaveWallPaperRequest{
		Wallpaper: &tg.InputWallPaper{ID: 2002, AccessHash: 9002},
		Unsave:    true,
	})
	if _, found, err := st.SavedWallPaper(ctx, alice.ID, wallPaperKindCatalog, 2002); err != nil || found {
		t.Fatalf("unsaveWallPaper left saved entry: found=%v err=%v", found, err)
	}
	aliceList = callRPCAs(t, d, testSession(alice.ID), &tg.AccountGetWallPapersRequest{}).(*tg.AccountWallPapers)
	for _, item := range aliceList.Wallpapers {
		if w, ok := item.(*tg.WallPaper); ok && w.ID == 2002 {
			if _, hasSettings := w.GetSettings(); hasSettings {
				t.Fatal("unsaveWallPaper did not clear saved settings override")
			}
		}
	}
	// Default wallpapers referenced by saved lists/chat settings are reported
	// as in-use so the admin panel refuses to delete them.
	if inUse, err := st.WallPaperInUse(ctx, 2001); err != nil || !inUse {
		t.Fatalf("WallPaperInUse(2001) = %v err=%v, want true", inUse, err)
	}
	if inUse, err := st.WallPaperInUse(ctx, 999999); err != nil || inUse {
		t.Fatalf("WallPaperInUse(999999) = %v err=%v, want false", inUse, err)
	}

	// Theme-embedded wallpapers resolve through saveWallPaper/getWallPapers and
	// keep saved settings overrides.
	callRPCAs(t, d, testSession(alice.ID), &tg.AccountSaveWallPaperRequest{
		Wallpaper: &tg.InputWallPaperSlug{Slug: "aurora"},
		Settings:  testSettings(false, 0x0a0b0c),
	})
	aliceList = callRPCAs(t, d, testSession(alice.ID), &tg.AccountGetWallPapersRequest{}).(*tg.AccountWallPapers)
	foundTheme := false
	for _, item := range aliceList.Wallpapers {
		if w, ok := item.(*tg.WallPaper); ok && w.ID == 4001 {
			foundTheme = true
			if ws, ok := w.GetSettings(); !ok {
				t.Fatal("saved theme wallpaper missing settings")
			} else if bg, ok := ws.GetBackgroundColor(); !ok || bg != 0x0a0b0c {
				t.Fatalf("saved theme wallpaper background = %x ok=%v, want 0x0a0b0c", bg, ok)
			}
		}
	}
	if !foundTheme {
		t.Fatal("saveWallPaper did not expose theme wallpaper 4001 in getWallPapers")
	}
	themeRefOut := callRPCAs(t, d, testSession(alice.ID), &tg.AccountGetWallPaperRequest{
		Wallpaper: &tg.InputWallPaper{ID: 4001, AccessHash: 9001},
	})
	if tw, ok := themeRefOut.(*tg.WallPaper); !ok || tw.ID != 4001 {
		t.Fatalf("getWallPaper theme wallpaper=%#v", themeRefOut)
	} else if ws, ok := tw.GetSettings(); !ok {
		t.Fatal("getWallPaper theme wallpaper missing settings")
	} else if bg, ok := ws.GetBackgroundColor(); !ok || bg != 0x0a0b0c {
		t.Fatalf("getWallPaper theme wallpaper background = %x ok=%v, want 0x0a0b0c", bg, ok)
	}
	if saved, found, err := st.SavedWallPaper(ctx, alice.ID, wallPaperKindTheme, 4001); err != nil || !found || saved.Kind != wallPaperKindTheme {
		t.Fatalf("theme wallpaper saved state found=%v saved=%+v err=%v", found, saved, err)
	}
	// installWallPaper also resolves theme-embedded wallpapers.
	var themeInstall tg.AccountInstallWallPaperRequest
	themeInstall.Wallpaper = &tg.InputWallPaperSlug{Slug: "aurora"}
	themeInstall.Settings = testSettings(true, 0x0e0f10)
	if out := callRPCAs(t, d, testSession(alice.ID), &themeInstall); out == nil {
		t.Fatal("install theme wallpaper returned nil")
	}
	if saved, found, err := st.SavedWallPaper(ctx, alice.ID, wallPaperKindTheme, 4001); err != nil || !found || !saved.Installed {
		t.Fatalf("installed theme wallpaper state found=%v saved=%+v err=%v", found, saved, err)
	}

	var install tg.AccountInstallWallPaperRequest
	install.Wallpaper = &tg.InputWallPaper{ID: 2002, AccessHash: 9002}
	install.Settings = settings2002
	callRPCAs(t, d, testSession(alice.ID), &install)
	if saved, found, err := st.SavedWallPaper(ctx, alice.ID, wallPaperKindCatalog, 2002); err != nil || !found || !saved.Installed {
		t.Fatalf("installed wallpaper state found=%v saved=%+v err=%v", found, saved, err)
	}
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.AccountSaveWallPaperRequest{
		Wallpaper: &tg.InputWallPaper{ID: 999999, AccessHash: 1},
	})
	requireRPCError(t, err, "WALLPAPER_INVALID")
	callRPCAs(t, d, testSession(alice.ID), &tg.AccountResetWallPapersRequest{})
	aliceList = callRPCAs(t, d, testSession(alice.ID), &tg.AccountGetWallPapersRequest{}).(*tg.AccountWallPapers)
	if aliceList.Hash != 123456789 || len(aliceList.Wallpapers) != 3 {
		t.Fatalf("after resetWallPapers hash=%d len=%d, want catalog", aliceList.Hash, len(aliceList.Wallpapers))
	}

	// account.uploadWallPaper: uploaded wallpapers appear in the creator's list
	// and their documents are downloadable.
	ms, err := d.mediaStore()
	if err != nil {
		t.Fatalf("media store: %v", err)
	}
	fileID := time.Now().UnixNano() & 0x3fffffffffffffff
	payload := testPNG(t, 64, 64)
	parts := seedUploadParts(t, ms, alice.ID, fileID, payload, 1<<20)
	var upload tg.AccountUploadWallPaperRequest
	upload.File = &tg.InputFile{ID: fileID, Parts: parts, Name: "mine.png"}
	upload.MimeType = "image/png"
	upload.Settings = testSettings(false, 0xabcdef)
	upload.SetForChat(true)
	uploadOut, err := callRPCAsErr(t, d, testSession(alice.ID), &upload)
	if err != nil {
		t.Fatalf("uploadWallPaper: %v", err)
	}
	uploaded, ok := uploadOut.(*tg.WallPaper)
	if !ok || uploaded.ID == 0 || !uploaded.Creator || !uploaded.Pattern {
		t.Fatalf("uploaded wallpaper = %#v", uploadOut)
	}
	uploadedDoc, ok := uploaded.Document.(*tg.Document)
	if !ok || uploadedDoc.ID == 0 {
		t.Fatalf("uploaded wallpaper document = %#v", uploaded.Document)
	}
	if ws, ok := uploaded.GetSettings(); !ok {
		t.Fatal("uploaded wallpaper missing settings")
	} else if bg, _ := ws.GetBackgroundColor(); bg != 0xabcdef {
		t.Fatalf("uploaded wallpaper background = %#x", bg)
	}
	aliceList = callRPCAs(t, d, testSession(alice.ID), &tg.AccountGetWallPapersRequest{}).(*tg.AccountWallPapers)
	foundUploaded := false
	for _, item := range aliceList.Wallpapers {
		if w, ok := item.(*tg.WallPaper); ok && w.ID == uploaded.ID {
			foundUploaded = true
			if !w.Creator {
				t.Fatal("uploaded wallpaper in list missing creator flag")
			}
		}
	}
	if !foundUploaded {
		t.Fatalf("uploaded wallpaper %d missing from getWallPapers", uploaded.ID)
	}
	gotUploaded := callRPCAs(t, d, testSession(bob.ID), &tg.AccountGetWallPaperRequest{
		Wallpaper: &tg.InputWallPaper{ID: uploaded.ID, AccessHash: uploaded.AccessHash},
	})
	if w, ok := gotUploaded.(*tg.WallPaper); !ok || w.ID != uploaded.ID {
		t.Fatalf("getWallPaper custom returned %#v", gotUploaded)
	}
	_, err = callRPCAsErr(t, d, testSession(bob.ID), &tg.AccountGetWallPaperRequest{
		Wallpaper: &tg.InputWallPaper{ID: uploaded.ID, AccessHash: uploaded.AccessHash ^ 1},
	})
	requireRPCError(t, err, "WALLPAPER_INVALID")
	// Another authenticated user can download the wallpaper document (needed to
	// apply a custom wallpaper received through a service message).
	fileOut, err := callRPCAsErr(t, d, testSession(bob.ID), &tg.UploadGetFileRequest{
		Location: &tg.InputDocumentFileLocation{
			ID:            uploadedDoc.ID,
			AccessHash:    uploadedDoc.AccessHash,
			FileReference: uploadedDoc.FileReference,
		},
		Offset: 0,
		Limit:  1 << 20,
	})
	if err != nil {
		t.Fatalf("bob download custom wallpaper doc: %v", err)
	}
	if !bytes.Equal(fileOut.(*tg.UploadFile).Bytes, payload) {
		t.Fatal("downloaded custom wallpaper document mismatch")
	}

	var badMime tg.AccountUploadWallPaperRequest
	badMime.File = &tg.InputFile{ID: fileID, Parts: parts, Name: "x.gif"}
	badMime.MimeType = "image/gif"
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &badMime)
	requireRPCError(t, err, "WALLPAPER_MIME_INVALID")

	var missingFile tg.AccountUploadWallPaperRequest
	missingFile.File = &tg.InputFile{ID: fileID + 1, Parts: 2, Name: "missing.png"}
	missingFile.MimeType = "image/png"
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &missingFile)
	requireRPCError(t, err, "WALLPAPER_FILE_INVALID")

	// Saving an uploaded custom wallpaper keeps the saved settings override in
	// getWallPapers (instead of being replaced by the upload-time settings).
	var saveCustom tg.AccountSaveWallPaperRequest
	saveCustom.Wallpaper = &tg.InputWallPaper{ID: uploaded.ID, AccessHash: uploaded.AccessHash}
	saveCustom.Settings = testSettings(true, 0x123456)
	callRPCAs(t, d, testSession(alice.ID), &saveCustom)
	aliceList = callRPCAs(t, d, testSession(alice.ID), &tg.AccountGetWallPapersRequest{}).(*tg.AccountWallPapers)
	foundCustomOverride := false
	for _, item := range aliceList.Wallpapers {
		w, ok := item.(*tg.WallPaper)
		if !ok || w.ID != uploaded.ID {
			continue
		}
		foundCustomOverride = true
		ws, ok := w.GetSettings()
		if !ok || !ws.Blur {
			t.Fatalf("custom wallpaper in list missing saved blur override: %+v ok=%v", ws, ok)
		}
		if bg, ok := ws.GetBackgroundColor(); !ok || bg != 0x123456 {
			t.Fatalf("custom wallpaper in list background = %x ok=%v, want 0x123456", bg, ok)
		}
	}
	if !foundCustomOverride {
		t.Fatalf("custom wallpaper %d missing from getWallPapers after save", uploaded.ID)
	}
	gotCustom := callRPCAs(t, d, testSession(alice.ID), &tg.AccountGetWallPaperRequest{
		Wallpaper: &tg.InputWallPaper{ID: uploaded.ID, AccessHash: uploaded.AccessHash},
	}).(*tg.WallPaper)
	if ws, ok := gotCustom.GetSettings(); !ok {
		t.Fatal("getWallPaper custom missing saved settings")
	} else if bg, ok := ws.GetBackgroundColor(); !ok || bg != 0x123456 {
		t.Fatalf("getWallPaper custom background = %x ok=%v, want 0x123456", bg, ok)
	}

	// Uploaded custom wallpaper can be used in a chat and carries over as a
	// service message that the peer can apply.
	alice2 := newTestUser(t, st, "WpD")
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: inputPeerOf(alice2), Message: "custom wallpaper chat", RandomID: time.Now().UnixNano(),
	}); err != nil {
		t.Fatalf("seed custom dialog: %v", err)
	}
	customUpd, err := sendWallPaperReq(t, d, alice, alice2, &tg.InputWallPaper{ID: uploaded.ID, AccessHash: uploaded.AccessHash}, nil, false)
	if err != nil {
		t.Fatalf("set custom chat wallpaper: %v", err)
	}
	customAction, customMsgID := findWallPaperServiceMessage(t, customUpd, false, false)
	if cw, ok := customAction.Wallpaper.(*tg.WallPaper); !ok || cw.ID != uploaded.ID {
		t.Fatalf("custom service wallpaper = %#v", customAction.Wallpaper)
	}
	customApply := &tg.MessagesSetChatWallPaperRequest{Peer: inputPeerOf(alice)}
	customApply.SetID(customMsgID)
	applyOut, err = callRPCAsErr(t, d, testSession(alice2.ID), customApply)
	if err != nil {
		t.Fatalf("peer apply custom wallpaper: %v", err)
	}
	if applied, _ := findWallPaperServiceMessage(t, applyOut.(*tg.Updates), true, false); func() bool {
		w, ok := applied.Wallpaper.(*tg.WallPaper)
		return ok && w.ID == uploaded.ID
	}() != true {
		t.Fatalf("peer applied custom wallpaper = %#v", applyOut)
	}
}

func TestMessagesSetChatWallPaperValidation(t *testing.T) {
	saveAndRestoreWallPapers(t)
	dir, _, _ := writeWallPaperTestFixture(t)
	if err := LoadWallPapers(dir); err != nil {
		t.Fatalf("LoadWallPapers: %v", err)
	}
	prevSecret := fileReferenceSecret
	SetFileReferenceSecret(nil)
	t.Cleanup(func() { SetFileReferenceSecret(prevSecret) })

	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "WpV1")
	bob := newTestUser(t, st, "WpV2")

	// Invalid peer access hash is rejected before any peer state is touched.
	var req tg.MessagesSetChatWallPaperRequest
	req.Peer = &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash ^ 1}
	req.SetWallpaper(&tg.InputWallPaper{ID: 2001, AccessHash: 9001})
	_, err := callRPCAsErr(t, d, testSession(alice.ID), &req)
	requireRPCError(t, err, "PEER_ID_INVALID")

	// Valid peers without any prior message history (new chat) and the self
	// chat may both set wallpapers.
	if out, err := sendWallPaperReq(t, d, alice, bob, &tg.InputWallPaper{ID: 2001, AccessHash: 9001}, nil, false); err != nil {
		t.Fatalf("new chat wallpaper: %v", err)
	} else if _, msgID := findWallPaperServiceMessage(t, out, false, false); msgID == 0 {
		t.Fatal("new chat wallpaper did not send service message")
	}
	self := &tg.MessagesSetChatWallPaperRequest{Peer: &tg.InputPeerSelf{}}
	self.SetWallpaper(&tg.InputWallPaper{ID: 2001, AccessHash: 9001})
	if out, err := callRPCAsErr(t, d, testSession(alice.ID), self); err != nil {
		t.Fatalf("self chat wallpaper: %v", err)
	} else if _, ok := out.(*tg.Updates); !ok {
		t.Fatalf("self chat wallpaper returned %T", out)
	}

	// Valid dialog but unknown wallpaper.
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: inputPeerOf(bob), Message: "hi", RandomID: time.Now().UnixNano(),
	}); err != nil {
		t.Fatalf("seed dialog: %v", err)
	}
	var bad tg.MessagesSetChatWallPaperRequest
	bad.Peer = inputPeerOf(bob)
	bad.SetWallpaper(&tg.InputWallPaper{ID: 2001, AccessHash: 9001 ^ 1})
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &bad)
	requireRPCError(t, err, "WALLPAPER_INVALID")
	badSlug := &tg.MessagesSetChatWallPaperRequest{Peer: inputPeerOf(bob)}
	badSlug.SetWallpaper(&tg.InputWallPaperSlug{Slug: "no-such-wallpaper"})
	_, err = callRPCAsErr(t, d, testSession(alice.ID), badSlug)
	requireRPCError(t, err, "WALLPAPER_INVALID")
}

func TestWallPaperUploadOtherUserDenied(t *testing.T) {
	saveAndRestoreWallPapers(t)
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "WpU1")
	bob := newTestUser(t, st, "WpU2")
	ms, err := d.mediaStore()
	if err != nil {
		t.Fatalf("media store: %v", err)
	}
	fileID := time.Now().UnixNano() & 0x3fffffffffffffff
	parts := seedUploadParts(t, ms, alice.ID, fileID, testPNG(t, 16, 16), 1<<20)

	// Bob cannot reuse alice's uploaded parts for his own wallpaper.
	var bobReq tg.AccountUploadWallPaperRequest
	bobReq.File = &tg.InputFile{ID: fileID, Parts: parts, Name: "steal.png"}
	bobReq.MimeType = "image/png"
	_, err = callRPCAsErr(t, d, testSession(bob.ID), &bobReq)
	requireRPCError(t, err, "WALLPAPER_FILE_INVALID")
	owned, err := st.ListCustomWallPapersByCreator(context.Background(), bob.ID)
	if err != nil || len(owned) != 0 {
		t.Fatalf("bob custom wallpapers=%d err=%v, want none", len(owned), err)
	}

	// Alice's own upload still succeeds.
	var aliceReq tg.AccountUploadWallPaperRequest
	aliceReq.File = &tg.InputFile{ID: fileID, Parts: parts, Name: "mine.png"}
	aliceReq.MimeType = "image/png"
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &aliceReq); err != nil {
		t.Fatalf("alice upload wallpaper: %v", err)
	}

	// Invalid mime type fails before touching the upload store.
	var badMime tg.AccountUploadWallPaperRequest
	badMime.File = &tg.InputFile{ID: fileID, Parts: parts, Name: "x.gif"}
	badMime.MimeType = "image/gif"
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &badMime)
	requireRPCError(t, err, "WALLPAPER_MIME_INVALID")
}

func TestServiceMessageSearchAndTranslateIsolation(t *testing.T) {
	saveAndRestoreWallPapers(t)
	dir, _, _ := writeWallPaperTestFixture(t)
	if err := LoadWallPapers(dir); err != nil {
		t.Fatalf("LoadWallPapers: %v", err)
	}
	prevSecret := fileReferenceSecret
	SetFileReferenceSecret(nil)
	t.Cleanup(func() { SetFileReferenceSecret(prevSecret) })

	st := openTestStore(t)
	ctx := context.Background()
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "SmA")
	bob := newTestUser(t, st, "SmB")

	// Seed a regular message and a wallpaper service message carrying JSON.
	sendOut, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: inputPeerOf(bob), Message: "hello world", RandomID: time.Now().UnixNano(),
	})
	if err != nil {
		t.Fatalf("send message: %v", err)
	}
	var regularID int
	for _, item := range sendOut.(*tg.Updates).Updates {
		if upd, ok := item.(*tg.UpdateNewMessage); ok {
			if msg, ok := upd.Message.(*tg.Message); ok {
				regularID = msg.ID
			}
		}
	}
	if regularID == 0 {
		t.Fatal("regular message id missing")
	}
	upd, err := sendWallPaperReq(t, d, alice, bob, &tg.InputWallPaper{ID: 2001, AccessHash: 9001}, nil, false)
	if err != nil {
		t.Fatalf("set wallpaper: %v", err)
	}
	_, serviceID := findWallPaperServiceMessage(t, upd, false, false)

	// Even without any saved-list entry, chat wallpaper / service message
	// references keep the default wallpaper in use.
	if _, err := st.DB.ExecContext(ctx, `DELETE FROM user_saved_wallpapers WHERE owner_id=?`, alice.ID); err != nil {
		t.Fatalf("clear saved wallpapers: %v", err)
	}
	if inUse, err := st.WallPaperInUse(ctx, 2001); err != nil || !inUse {
		t.Fatalf("WallPaperInUse(2001) without saved row = %v err=%v, want true", inUse, err)
	}

	// Search must never match the service message JSON payload.
	got := searchMessages(t, callRPCAs(t, d, testSession(alice.ID), &tg.MessagesSearchRequest{
		Peer: inputPeerOf(bob), Filter: &tg.InputMessagesFilterEmpty{}, Q: "kind", Limit: 20,
	}))
	if len(got) != 0 {
		t.Fatalf("search matched service message JSON: %#v", got)
	}
	got = searchMessages(t, callRPCAs(t, d, testSession(alice.ID), &tg.MessagesSearchRequest{
		Peer: inputPeerOf(bob), Filter: &tg.InputMessagesFilterEmpty{}, Q: "hello", Limit: 20,
	}))
	if len(got) != 1 {
		t.Fatalf("regular search returned %d messages, want 1", len(got))
	}

	// Translation must skip service messages and never forward their payload.
	var mu sync.Mutex
	var sent []url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		mu.Lock()
		sent = append(sent, r.Form)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `[[["你好","hello world",null,null,10]],null,"en"]`)
	}))
	t.Cleanup(srv.Close)
	oldURL := translateFreeURL
	translateFreeURL = srv.URL
	t.Cleanup(func() { translateFreeURL = oldURL })
	setTranslateKeyForTest(t, "")
	swapTranslateQuota(t, newUserQuota(0, 100))

	req := &tg.MessagesTranslateTextRequest{ToLang: "zh"}
	req.SetPeer(inputPeerOf(bob))
	req.SetID([]int{serviceID, regularID})
	out, err := callRPCAtCanon(t, d, testSession(alice.ID), req)
	if err != nil {
		t.Fatalf("translate batch: %v", err)
	}
	res, ok := out.(*tg.MessagesTranslateResult)
	if !ok || len(res.Result) != 2 {
		t.Fatalf("translate result = %#v", out)
	}
	if res.Result[0].Text != "" {
		t.Fatalf("service slot translated = %q", res.Result[0].Text)
	}
	if res.Result[1].Text != "你好" {
		t.Fatalf("regular translation = %q", res.Result[1].Text)
	}
	mu.Lock()
	if len(sent) != 1 {
		mu.Unlock()
		t.Fatalf("translate provider called %d times, want 1", len(sent))
	}
	q := sent[0].Get("q")
	mu.Unlock()
	if q != "hello world" {
		t.Fatalf("translate provider received %q, want regular text only", q)
	}

	// Service-message-only request produces empty slots without any call.
	sent = nil
	reqOnly := &tg.MessagesTranslateTextRequest{ToLang: "zh"}
	reqOnly.SetPeer(inputPeerOf(bob))
	reqOnly.SetID([]int{serviceID})
	out, err = callRPCAtCanon(t, d, testSession(alice.ID), reqOnly)
	if err != nil {
		t.Fatalf("translate service only: %v", err)
	}
	if res, ok := out.(*tg.MessagesTranslateResult); !ok || len(res.Result) != 1 || res.Result[0].Text != "" {
		t.Fatalf("service-only result = %#v", out)
	}
	mu.Lock()
	calls := len(sent)
	mu.Unlock()
	if calls != 0 {
		t.Fatalf("provider called %d times for service-only request", calls)
	}
}

func TestWallPaperConcurrentWrites(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	alice := newTestUser(t, st, "CwA")
	bob := newTestUser(t, st, "CwB")
	t.Cleanup(func() {
		for _, id := range []int64{alice.ID, bob.ID} {
			_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_saved_wallpapers WHERE owner_id=?`, id)
			_, _ = st.DB.ExecContext(ctx, `DELETE FROM chat_themes WHERE owner_id=? OR peer_id=?`, id, id)
		}
	})

	// More concurrent saves than the connection pool has connections must not
	// deadlock, and the per-user limit must never be exceeded.
	const writers = 110
	var wg sync.WaitGroup
	var okCount, invalidCount, otherCount int
	var countMu sync.Mutex
	errCh := make(chan error, writers)
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			item := database.SavedWallPaper{
				Kind: wallPaperKindCatalog, WallpaperID: int64(3000 + i), AccessHash: 9000,
				SettingsJSON: `{"background_color":16777215}`,
			}
			err := st.SaveWallPaper(ctx, alice.ID, item)
			countMu.Lock()
			defer countMu.Unlock()
			switch {
			case err == nil:
				okCount++
			case errors.Is(err, database.ErrWallPaperInvalid):
				invalidCount++
			default:
				otherCount++
				errCh <- err
			}
		}(i)
	}
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			var err error
			if i%2 == 0 {
				err = st.SetChatTheme(ctx, alice.ID, bob.ID, "🐱")
			} else {
				err = st.SetChatTheme(ctx, bob.ID, alice.ID, "🐱")
			}
			if err != nil {
				errCh <- err
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent wallpaper write: %v", err)
	}
	if okCount != database.MaxSavedWallPapers || invalidCount != writers-database.MaxSavedWallPapers || otherCount != 0 {
		t.Fatalf("concurrent saves ok=%d invalid=%d other=%d, want %d/%d/0",
			okCount, invalidCount, otherCount, database.MaxSavedWallPapers, writers-database.MaxSavedWallPapers)
	}
	items, err := st.ListSavedWallPapers(ctx, alice.ID)
	if err != nil || len(items) != database.MaxSavedWallPapers {
		t.Fatalf("saved after concurrent writes = %d err=%v, want %d", len(items), err, database.MaxSavedWallPapers)
	}
	for _, dir := range [][2]int64{{alice.ID, bob.ID}, {bob.ID, alice.ID}} {
		emoji, err := st.ChatTheme(ctx, dir[0], dir[1])
		if err != nil || emoji != "🐱" {
			t.Fatalf("chat theme %d->%d = %q err=%v", dir[0], dir[1], emoji, err)
		}
	}
}

func TestWallPaperUploadRejectsNonImage(t *testing.T) {
	saveAndRestoreWallPapers(t)
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "WpN1")
	ms, err := d.mediaStore()
	if err != nil {
		t.Fatalf("media store: %v", err)
	}
	fileID := time.Now().UnixNano() & 0x3fffffffffffffff
	parts := seedUploadParts(t, ms, alice.ID, fileID, []byte("not an image at all"), 1<<20)
	var req tg.AccountUploadWallPaperRequest
	req.File = &tg.InputFile{ID: fileID, Parts: parts, Name: strings.Repeat("evil", 100) + ".png"}
	req.MimeType = "image/png"
	req.Settings = testSettings(false, 0x112233)
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &req)
	requireRPCError(t, err, "WALLPAPER_FILE_INVALID")
	if owned, err := st.ListCustomWallPapersByCreator(ctxBackground(), alice.ID); err != nil || len(owned) != 0 {
		t.Fatalf("non-image upload created custom wallpapers: %d err=%v", len(owned), err)
	}
}

func ctxBackground() context.Context { return context.Background() }

func TestWallPaperReferencedNoFileKind(t *testing.T) {
	saveAndRestoreWallPapers(t)
	dir, _, _ := writeWallPaperTestFixture(t)
	if err := LoadWallPapers(dir); err != nil {
		t.Fatalf("LoadWallPapers: %v", err)
	}
	prevSecret := fileReferenceSecret
	SetFileReferenceSecret(nil)
	t.Cleanup(func() { SetFileReferenceSecret(prevSecret) })
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "WpR1")
	ctx := context.Background()

	// Saving a catalog default gradient (no-file wallpaper) stores kind nofile
	// and must still count as referenced when the manifest entry is no-file.
	if out := callRPCAs(t, d, testSession(alice.ID), &tg.AccountSaveWallPaperRequest{
		Wallpaper: &tg.InputWallPaperNoFile{ID: 1001},
		Settings:  testSettings(false, 0x101010),
	}); out == nil {
		t.Fatal("save gradient returned nil")
	}
	if saved, found, err := st.SavedWallPaper(ctx, alice.ID, wallPaperKindNoFile, 1001); err != nil || !found {
		t.Fatalf("gradient saved row found=%v saved=%+v err=%v", found, saved, err)
	}
	if inUse, err := st.WallPaperReferencedKind(ctx, 1001, "", true); err != nil || !inUse {
		t.Fatalf("WallPaperReferencedKind(1001,nofile) = %v err=%v, want true", inUse, err)
	}

	// An arbitrary InputWallPaperNoFile gradient sharing a catalog wallpaper ID
	// must not make that catalog wallpaper look referenced.
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSetChatWallPaperRequest{
		Peer: &tg.InputPeerSelf{},
	}); err == nil {
		t.Fatal("empty setChatWallPaper should fail")
	}
	self := &tg.MessagesSetChatWallPaperRequest{Peer: &tg.InputPeerSelf{}}
	self.SetWallpaper(&tg.InputWallPaperNoFile{ID: 2002})
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), self); err != nil {
		t.Fatalf("set self nofile wallpaper: %v", err)
	}
	if inUse, err := st.WallPaperReferencedKind(ctx, 2002, "test-slug", false); err != nil || inUse {
		t.Fatalf("WallPaperReferencedKind(2002,file-backed) = %v err=%v, want false", inUse, err)
	}
}
