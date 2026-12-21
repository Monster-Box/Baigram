package rpc

import (
	"context"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func diffSince(t *testing.T, d *Dispatcher, viewer *database.User, pts int) []tg.UpdateClass {
	t.Helper()
	out := callRPCAs(t, d, testSession(viewer.ID), &tg.UpdatesGetDifferenceRequest{Pts: pts})
	diff, ok := out.(*tg.UpdatesDifference)
	if !ok {
		t.Fatalf("getDifference returned %T", out)
	}
	return diff.OtherUpdates
}

func folderPeerUpdate(t *testing.T, d *Dispatcher, viewer *database.User, peer *database.User, folder int) {
	t.Helper()
	out := callRPCAs(t, d, testSession(viewer.ID), &tg.FoldersEditPeerFoldersRequest{
		FolderPeers: []tg.InputFolderPeer{{Peer: &tg.InputPeerUser{UserID: peer.ID, AccessHash: peer.AccessHash}, FolderID: folder}},
	})
	if _, ok := out.(*tg.Updates); !ok {
		t.Fatalf("editPeerFolders returned %T", out)
	}
}

func TestDifferenceReplaysDialogState(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "DA")
	bob := newTestUser(t, st, "DB")
	carol := newTestUser(t, st, "DC")
	ctx := context.Background()
	now := int(time.Now().Unix())
	for _, m := range []struct{ from, to int64 }{
		{bob.ID, alice.ID}, {carol.ID, alice.ID},
	} {
		if _, err := st.SendMessage(ctx, m.from, m.to, "hi", now); err != nil {
			t.Fatalf("send: %v", err)
		}
	}
	pts := func() int {
		p, _, _, err := st.GetUserState(ctx, alice.ID)
		if err != nil {
			t.Fatalf("state: %v", err)
		}
		return p
	}

	// batch archive one pts
	before := pts()
	callRPCAs(t, d, testSession(alice.ID), &tg.FoldersEditPeerFoldersRequest{
		FolderPeers: []tg.InputFolderPeer{
			{Peer: &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash}, FolderID: database.FolderArchive},
			{Peer: &tg.InputPeerUser{UserID: carol.ID, AccessHash: carol.AccessHash}, FolderID: database.FolderArchive},
		},
	})
	if got := pts(); got != before+1 {
		t.Fatalf("batch editPeerFolders allocated %d pts, want 1", got-before)
	}
	var gotFolder bool
	for _, u := range diffSince(t, d, alice, before) {
		fu, ok := u.(*tg.UpdateFolderPeers)
		if !ok {
			continue
		}
		if fu.PtsCount != 1 || len(fu.FolderPeers) != 2 {
			t.Fatalf("folder update = %+v", fu)
		}
		gotFolder = true
	}
	if !gotFolder {
		t.Fatalf("difference missing UpdateFolderPeers")
	}

	// archive pin replay folder id
	before = pts()
	togglePin(t, d, alice, inputDialogPeer(bob), true)
	var gotPin bool
	for _, u := range diffSince(t, d, alice, before) {
		up, ok := u.(*tg.UpdateDialogPinned)
		if !ok {
			continue
		}
		fid, has := up.GetFolderID()
		if !has || fid != database.FolderArchive || !up.Pinned {
			t.Fatalf("archive pin replay = %+v", up)
		}
		gotPin = true
	}
	if !gotPin {
		t.Fatalf("difference missing archived UpdateDialogPinned")
	}

	// archive row pin replay
	before = pts()
	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesToggleDialogPinRequest{
		Pinned: false, Peer: &tg.InputDialogPeerFolder{FolderID: database.FolderArchive},
	})
	var gotFolderPin bool
	for _, u := range diffSince(t, d, alice, before) {
		up, ok := u.(*tg.UpdateDialogPinned)
		if !ok {
			continue
		}
		fp, ok := up.Peer.(*tg.DialogPeerFolder)
		if ok && fp.FolderID == database.FolderArchive && !up.Pinned {
			gotFolderPin = true
		}
	}
	if !gotFolderPin {
		t.Fatalf("difference missing archive row pin replay")
	}

	// reorder replay
	folderPeerUpdate(t, d, alice, carol, database.FolderMain)
	folderPeerUpdate(t, d, alice, bob, database.FolderMain)
	togglePin(t, d, alice, inputDialogPeer(bob), true)
	togglePin(t, d, alice, inputDialogPeer(carol), true)
	before = pts()
	orderReq := func(a, b *database.User) *tg.MessagesReorderPinnedDialogsRequest {
		return &tg.MessagesReorderPinnedDialogsRequest{
			FolderID: database.FolderMain,
			Order: []tg.InputDialogPeerClass{
				&tg.InputDialogPeer{Peer: &tg.InputPeerUser{UserID: a.ID, AccessHash: a.AccessHash}},
				&tg.InputDialogPeer{Peer: &tg.InputPeerUser{UserID: b.ID, AccessHash: b.AccessHash}},
			},
		}
	}
	callRPCAs(t, d, testSession(alice.ID), orderReq(bob, carol))
	afterReorder := pts()
	var gotOrder []int64
	for _, u := range diffSince(t, d, alice, before) {
		up, ok := u.(*tg.UpdatePinnedDialogs)
		if !ok {
			continue
		}
		if _, has := up.GetFolderID(); has {
			t.Fatalf("main folder reorder must not set folder_id")
		}
		for _, dp := range up.Order {
			if dppeer, ok := dp.(*tg.DialogPeer); ok {
				if pu, ok := dppeer.Peer.(*tg.PeerUser); ok {
					gotOrder = append(gotOrder, pu.UserID)
				}
			}
		}
	}
	if len(gotOrder) != 2 || gotOrder[0] != bob.ID || gotOrder[1] != carol.ID {
		t.Fatalf("reorder replay order = %v, want [%d %d]", gotOrder, bob.ID, carol.ID)
	}
	// repeat order no write
	callRPCAs(t, d, testSession(alice.ID), orderReq(bob, carol))
	if got := pts(); got != afterReorder {
		t.Fatalf("idempotent reorder allocated pts: %d -> %d", afterReorder, got)
	}
}

func TestReorderPinnedDialogsValidation(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "QA")
	bob := newTestUser(t, st, "QB")
	carol := newTestUser(t, st, "QC")
	ctx := context.Background()
	now := int(time.Now().Unix())
	for _, m := range []struct{ from, to int64 }{
		{bob.ID, alice.ID}, {carol.ID, alice.ID},
	} {
		if _, err := st.SendMessage(ctx, m.from, m.to, "hi", now); err != nil {
			t.Fatalf("send: %v", err)
		}
	}
	folderPeerUpdate(t, d, alice, carol, database.FolderArchive)
	togglePin(t, d, alice, inputDialogPeer(bob), true)
	// cross folder reorder rejected
	_, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesReorderPinnedDialogsRequest{
		FolderID: database.FolderMain,
		Order: []tg.InputDialogPeerClass{
			&tg.InputDialogPeer{Peer: &tg.InputPeerUser{UserID: carol.ID, AccessHash: carol.AccessHash}},
		},
	})
	requireRPCError(t, err, "PEER_ID_INVALID")
	// no dialog reorder rejected
	dave := newTestUser(t, st, "QD")
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesReorderPinnedDialogsRequest{
		FolderID: database.FolderMain,
		Order: []tg.InputDialogPeerClass{
			&tg.InputDialogPeer{Peer: &tg.InputPeerUser{UserID: dave.ID, AccessHash: dave.AccessHash}},
		},
	})
	requireRPCError(t, err, "PEER_ID_INVALID")
	// force unpins omitted
	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesReorderPinnedDialogsRequest{
		FolderID: database.FolderMain, Force: true,
	})
	if got := pinnedDialogs(t, d, alice, database.FolderMain); len(got.Dialogs) != 1 {
		// archive row only
		if fd, ok := got.Dialogs[0].(*tg.DialogFolder); !ok || fd.Folder.ID != database.FolderArchive {
			t.Fatalf("force reorder left pinned dialogs: %#v", got.Dialogs)
		}
	} else {
		if _, ok := got.Dialogs[0].(*tg.DialogFolder); !ok {
			t.Fatalf("force reorder did not unpin bob: %#v", got.Dialogs)
		}
	}
}

func TestEditPeerFoldersMainNoop(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "NA")
	bob := newTestUser(t, st, "NB")
	ctx := context.Background()
	if _, err := st.SendMessage(ctx, bob.ID, alice.ID, "hi", int(time.Now().Unix())); err != nil {
		t.Fatalf("send: %v", err)
	}
	before, _, _, _ := st.GetUserState(ctx, alice.ID)
	out := callRPCAs(t, d, testSession(alice.ID), &tg.FoldersEditPeerFoldersRequest{
		FolderPeers: []tg.InputFolderPeer{{Peer: &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash}, FolderID: database.FolderMain}},
	})
	upd, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("editPeerFolders returned %T", out)
	}
	if len(upd.Updates) != 0 {
		t.Fatalf("main->main produced updates: %#v", upd.Updates)
	}
	if after, _, _, _ := st.GetUserState(ctx, alice.ID); after != before {
		t.Fatalf("main->main allocated pts: %d -> %d", before, after)
	}
	// first wins
	callRPCAs(t, d, testSession(alice.ID), &tg.FoldersEditPeerFoldersRequest{
		FolderPeers: []tg.InputFolderPeer{
			{Peer: &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash}, FolderID: database.FolderArchive},
			{Peer: &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash}, FolderID: database.FolderMain},
		},
	})
	meta, err := st.GetDialogMeta(ctx, alice.ID, bob.ID)
	if err != nil || meta.FolderID != database.FolderArchive {
		t.Fatalf("duplicate folder peer should be first-wins, meta=%+v err=%v", meta, err)
	}
}

func TestDialogHashCoversArchiveRow(t *testing.T) {
	base := &tg.DialogFolder{
		Folder: tg.Folder{ID: database.FolderArchive}, Peer: &tg.PeerUser{UserID: 7},
		TopMessage: 10, UnreadUnmutedPeersCount: 1, UnreadUnmutedMessagesCount: 2,
	}
	base.SetPinned(true)
	clone := func() *tg.DialogFolder {
		c := *base
		return &c
	}
	h0 := dialogHash(nil, base)
	if dialogHash(nil, nil) == h0 {
		t.Fatalf("archive presence must change the hash")
	}
	unpinned := clone()
	unpinned.SetPinned(false)
	if dialogHash(nil, unpinned) == h0 {
		t.Fatalf("archive pin flag must change the hash")
	}
	top := clone()
	top.TopMessage = 11
	if dialogHash(nil, top) == h0 {
		t.Fatalf("archive top message must change the hash")
	}
	unread := clone()
	unread.UnreadUnmutedMessagesCount = 3
	if dialogHash(nil, unread) == h0 {
		t.Fatalf("archive unread count must change the hash")
	}
}

func TestDialogFilterUpdatesReplay(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "VA")
	ctx := context.Background()
	pts, _, _, _ := st.GetUserState(ctx, alice.ID)

	df := &tg.DialogFilter{ID: 2, Title: tg.TextWithEntities{Text: "Work"}}
	df.SetContacts(true)
	create := &tg.MessagesUpdateDialogFilterRequest{ID: 2}
	create.SetFilter(df)
	callRPCAs(t, d, testSession(alice.ID), create)
	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesUpdateDialogFiltersOrderRequest{Order: []int{2}})
	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesUpdateDialogFilterRequest{ID: 2})

	ups := diffSince(t, d, alice, pts)
	var sawCreate, sawOrder, sawDelete bool
	for _, u := range ups {
		switch v := u.(type) {
		case *tg.UpdateDialogFilter:
			if v.ID != 2 {
				continue
			}
			if f, ok := v.GetFilter(); ok {
				if f.(*tg.DialogFilter).Title.Text != "Work" {
					t.Fatalf("filter title = %v", f)
				}
				sawCreate = true
			} else {
				sawDelete = true
			}
		case *tg.UpdateDialogFilterOrder:
			if len(v.Order) == 1 && v.Order[0] == 2 {
				sawOrder = true
			}
		}
	}
	if !sawCreate || !sawOrder || !sawDelete {
		t.Fatalf("filter replay missing: create=%v order=%v delete=%v", sawCreate, sawOrder, sawDelete)
	}
}

func TestDialogPaginationSameDate(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "PA")
	date := int(time.Now().Unix())
	peers := make([]*database.User, 0, 3)
	for i := 0; i < 3; i++ {
		u := newTestUser(t, st, "PP")
		if _, err := st.SendMessage(context.Background(), u.ID, alice.ID, "hi", date); err != nil {
			t.Fatalf("send: %v", err)
		}
		peers = append(peers, u)
	}
	page := func(offsetID int, limit int) []int64 {
		out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetDialogsRequest{
			OffsetID: offsetID, Limit: limit, OffsetPeer: &tg.InputPeerEmpty{}, ExcludePinned: true,
		})
		md, ok := out.(*tg.MessagesDialogs)
		if !ok {
			t.Fatalf("getDialogs returned %T", out)
		}
		ids := []int64{}
		for _, dc := range md.Dialogs {
			if dlg, ok := dc.(*tg.Dialog); ok && dlg.Peer != nil {
				ids = append(ids, int64(dlg.TopMessage))
			}
		}
		return ids
	}
	first := page(0, 2)
	if len(first) != 2 {
		t.Fatalf("first page=%d", len(first))
	}
	second := page(int(first[1]), 2)
	if len(second) != 1 {
		t.Fatalf("second page=%d (same-date id cursor lost dialogs): %v", len(second), second)
	}
	if second[0] >= first[1] {
		t.Fatalf("second page not after cursor: %v then %v", first, second)
	}
}

func TestGlobalPrivacyClearingAndExtra(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "EA")
	all := &tg.GlobalPrivacySettings{}
	all.SetKeepArchivedUnmuted(true)
	all.SetKeepArchivedFolders(true)
	all.SetArchiveAndMuteNewNoncontactPeers(true)
	callRPCAs(t, d, testSession(alice.ID), &tg.AccountSetGlobalPrivacySettingsRequest{Settings: *all})

	none := &tg.GlobalPrivacySettings{}
	callRPCAs(t, d, testSession(alice.ID), &tg.AccountSetGlobalPrivacySettingsRequest{Settings: *none})
	out := callRPCAs(t, d, testSession(alice.ID), &tg.AccountGetGlobalPrivacySettingsRequest{})
	g := out.(*tg.GlobalPrivacySettings)
	if g.KeepArchivedUnmuted || g.KeepArchivedFolders || g.ArchiveAndMuteNewNoncontactPeers {
		t.Fatalf("flags not cleared: %+v", g)
	}

	extra := &tg.GlobalPrivacySettings{}
	extra.SetNoncontactPeersPaidStars(77)
	extra.SetDisallowedGifts(tg.DisallowedGiftsSettings{
		DisallowUnlimitedStargifts:    true,
		DisallowStargiftsFromChannels: true,
	})
	callRPCAs(t, d, testSession(alice.ID), &tg.AccountSetGlobalPrivacySettingsRequest{Settings: *extra})
	out = callRPCAs(t, d, testSession(alice.ID), &tg.AccountGetGlobalPrivacySettingsRequest{})
	g = out.(*tg.GlobalPrivacySettings)
	if v, ok := g.GetNoncontactPeersPaidStars(); !ok || v != 77 {
		t.Fatalf("paid stars not persisted: %v %v", v, ok)
	}
	if dg, ok := g.GetDisallowedGifts(); !ok || !dg.DisallowUnlimitedStargifts || !dg.DisallowStargiftsFromChannels || dg.DisallowPremiumGifts {
		t.Fatalf("disallowed gifts not persisted: %+v ok=%v", dg, ok)
	}
}

func createFilterAs(t *testing.T, d *Dispatcher, viewer *database.User, id int, title string) {
	t.Helper()
	df := &tg.DialogFilter{ID: id, Title: tg.TextWithEntities{Text: title}}
	df.SetContacts(true)
	req := &tg.MessagesUpdateDialogFilterRequest{ID: id}
	req.SetFilter(df)
	callRPCAs(t, d, testSession(viewer.ID), req)
}

func TestDialogFilterOrderNormalized(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "WA")
	ctx := context.Background()
	for _, id := range []int{2, 3, 4} {
		createFilterAs(t, d, alice, id, "F")
	}
	pts, _, _, _ := st.GetUserState(ctx, alice.ID)
	// partial order normalized
	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesUpdateDialogFiltersOrderRequest{Order: []int{0, 3, 2}})
	var got []int
	for _, u := range diffSince(t, d, alice, pts) {
		if o, ok := u.(*tg.UpdateDialogFilterOrder); ok {
			got = o.Order
		}
	}
	if len(got) != 3 || got[0] != 3 || got[1] != 2 || got[2] != 4 {
		t.Fatalf("journaled normalized order = %v, want [3 2 4]", got)
	}
	// unknown id dropped
	pts, _, _, _ = st.GetUserState(ctx, alice.ID)
	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesUpdateDialogFiltersOrderRequest{Order: []int{99, 2, 3, 4}})
	for _, u := range diffSince(t, d, alice, pts) {
		if o, ok := u.(*tg.UpdateDialogFilterOrder); ok {
			for _, id := range o.Order {
				if id == 99 {
					t.Fatalf("unowned filter id leaked into journal: %v", o.Order)
				}
			}
		}
	}
}

func TestCustomFolderReadPaths(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "XA")
	createFilterAs(t, d, alice, 2, "Work")

	out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetDialogsRequest{
		FolderID: 2, Limit: 20, OffsetPeer: &tg.InputPeerEmpty{},
	})
	md, ok := out.(*tg.MessagesDialogs)
	if !ok || len(md.Dialogs) != 0 {
		t.Fatalf("getDialogs custom folder = %T %#v", out, out)
	}
	out = callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetPinnedDialogsRequest{FolderID: 2})
	pd, ok := out.(*tg.MessagesPeerDialogs)
	if !ok || len(pd.Dialogs) != 0 {
		t.Fatalf("getPinnedDialogs custom folder = %T", out)
	}
	if res, ok := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesReorderPinnedDialogsRequest{FolderID: 2}).(*tg.BoolTrue); !ok {
		t.Fatalf("reorder custom folder returned %T", res)
	}
	// unknown folder rejected
	_, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesGetDialogsRequest{FolderID: 99, Limit: 20, OffsetPeer: &tg.InputPeerEmpty{}})
	requireRPCError(t, err, "FOLDER_ID_INVALID")
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesGetPinnedDialogsRequest{FolderID: 99})
	requireRPCError(t, err, "FOLDER_ID_INVALID")
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesReorderPinnedDialogsRequest{FolderID: 99})
	requireRPCError(t, err, "FOLDER_ID_INVALID")
	// other user folder rejected
	bob := newTestUser(t, st, "XB")
	_, err = callRPCAsErr(t, d, testSession(bob.ID), &tg.MessagesGetDialogsRequest{FolderID: 2, Limit: 20, OffsetPeer: &tg.InputPeerEmpty{}})
	requireRPCError(t, err, "FOLDER_ID_INVALID")
}

func TestDifferenceArchivePinNoUserLeak(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "YA")
	bob := newTestUser(t, st, "YB")
	ctx := context.Background()
	if _, err := st.SendMessage(ctx, bob.ID, alice.ID, "hi", int(time.Now().Unix())); err != nil {
		t.Fatalf("send: %v", err)
	}
	folderPeerUpdate(t, d, alice, bob, database.FolderArchive)
	pts, _, _, _ := st.GetUserState(ctx, alice.ID)
	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesToggleDialogPinRequest{
		Pinned: false, Peer: &tg.InputDialogPeerFolder{FolderID: database.FolderArchive},
	})
	out := callRPCAs(t, d, testSession(alice.ID), &tg.UpdatesGetDifferenceRequest{Pts: pts})
	diff, ok := out.(*tg.UpdatesDifference)
	if !ok {
		t.Fatalf("getDifference returned %T", out)
	}
	for _, u := range diff.Users {
		if tu, ok := u.(*tg.User); ok && (tu.ID == 1 || tu.ID == 0) && tu.ID != alice.ID {
			t.Fatalf("difference leaked unrelated user %d", tu.ID)
		}
	}
}

func TestGetDialogsHashEndToEnd(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "ZA")
	bob := newTestUser(t, st, "ZB")
	ctx := context.Background()
	if _, err := st.SendMessage(ctx, bob.ID, alice.ID, "hi", int(time.Now().Unix())); err != nil {
		t.Fatalf("send: %v", err)
	}
	folderPeerUpdate(t, d, alice, bob, database.FolderArchive)
	folder, _, _, err := d.archiveFolderDialog(ctx, st, alice.ID)
	if err != nil || folder == nil {
		t.Fatalf("archiveFolderDialog: %v %v", folder, err)
	}
	hash := dialogHash(nil, folder)
	out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetDialogsRequest{
		FolderID: 0, Limit: 50, OffsetPeer: &tg.InputPeerEmpty{}, Hash: hash,
	})
	if _, ok := out.(*tg.MessagesDialogsNotModified); !ok {
		t.Fatalf("matching hash should be NotModified, got %T", out)
	}
	// archive pin changes hash
	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesToggleDialogPinRequest{
		Pinned: false, Peer: &tg.InputDialogPeerFolder{FolderID: database.FolderArchive},
	})
	out = callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetDialogsRequest{
		FolderID: 0, Limit: 50, OffsetPeer: &tg.InputPeerEmpty{}, Hash: hash,
	})
	if _, ok := out.(*tg.MessagesDialogs); !ok {
		t.Fatalf("hash after archive unpin should return full list, got %T", out)
	}
}

func TestEditPeerFoldersPushSinglePts(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "UA")
	bob := newTestUser(t, st, "UB")
	carol := newTestUser(t, st, "UC")
	ctx := context.Background()
	now := int(time.Now().Unix())
	for _, m := range []struct{ from, to int64 }{{bob.ID, alice.ID}, {carol.ID, alice.ID}} {
		if _, err := st.SendMessage(ctx, m.from, m.to, "hi", now); err != nil {
			t.Fatalf("send: %v", err)
		}
	}
	var pushed []tg.UpdateClass
	d.SetPusher(func(userID int64, obj bin.Object) int {
		if u, ok := obj.(*tg.Updates); ok {
			pushed = append(pushed, u.Updates...)
		}
		return 1
	})
	out := callRPCAs(t, d, testSession(alice.ID), &tg.FoldersEditPeerFoldersRequest{
		FolderPeers: []tg.InputFolderPeer{
			{Peer: &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash}, FolderID: database.FolderArchive},
			{Peer: &tg.InputPeerUser{UserID: carol.ID, AccessHash: carol.AccessHash}, FolderID: database.FolderArchive},
		},
	})
	upd := out.(*tg.Updates)
	ret, ok := upd.Updates[0].(*tg.UpdateFolderPeers)
	if !ok || ret.PtsCount != 1 {
		t.Fatalf("returned update = %#v", upd.Updates)
	}
	var pushedFolder *tg.UpdateFolderPeers
	for _, u := range pushed {
		if fu, ok := u.(*tg.UpdateFolderPeers); ok {
			pushedFolder = fu
		}
	}
	if pushedFolder == nil || pushedFolder.PtsCount != 1 || pushedFolder.Pts != ret.Pts || len(pushedFolder.FolderPeers) != 2 {
		t.Fatalf("pushed update = %#v, want pts=%d pts_count=1 peers=2", pushedFolder, ret.Pts)
	}
}

func TestForceReorderUnpinReplay(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "TA")
	bob := newTestUser(t, st, "TB")
	carol := newTestUser(t, st, "TC")
	ctx := context.Background()
	now := int(time.Now().Unix())
	for _, m := range []struct{ from, to int64 }{{bob.ID, alice.ID}, {carol.ID, alice.ID}} {
		if _, err := st.SendMessage(ctx, m.from, m.to, "hi", now); err != nil {
			t.Fatalf("send: %v", err)
		}
	}
	togglePin(t, d, alice, inputDialogPeer(bob), true)
	togglePin(t, d, alice, inputDialogPeer(carol), true)
	pts, _, _, _ := st.GetUserState(ctx, alice.ID)
	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesReorderPinnedDialogsRequest{
		FolderID: database.FolderMain, Force: true,
		Order: []tg.InputDialogPeerClass{
			&tg.InputDialogPeer{Peer: &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash}},
		},
	})
	var sawOrder, sawCarolUnpin bool
	for _, u := range diffSince(t, d, alice, pts) {
		switch v := u.(type) {
		case *tg.UpdatePinnedDialogs:
			if len(v.Order) == 1 {
				if dp, ok := v.Order[0].(*tg.DialogPeer); ok {
					if pu, ok := dp.Peer.(*tg.PeerUser); ok && pu.UserID == bob.ID {
						sawOrder = true
					}
				}
			}
		case *tg.UpdateDialogPinned:
			if dp, ok := v.Peer.(*tg.DialogPeer); ok {
				if pu, ok := dp.Peer.(*tg.PeerUser); ok && pu.UserID == carol.ID && !v.Pinned {
					if fid, has := v.GetFolderID(); has && fid != 0 {
						t.Fatalf("main folder unpin must not carry folder_id")
					}
					sawCarolUnpin = true
				}
			}
		}
	}
	if !sawOrder || !sawCarolUnpin {
		t.Fatalf("force reorder replay missing: order=%v carolUnpin=%v", sawOrder, sawCarolUnpin)
	}
}

func TestLegacyJournalRowsSkipped(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "JA")
	ctx := context.Background()
	pts, _, _, _ := st.GetUserState(ctx, alice.ID)
	// legacy rows
	if _, err := st.DB.ExecContext(ctx,
		`INSERT INTO user_updates (user_id, pts, date, kind, message_id, peer_id, payload) VALUES (?,?,?,8,0,0,NULL),(?,?,?,7,0,5,NULL)`,
		alice.ID, pts+1, int(time.Now().Unix()), alice.ID, pts+2, int(time.Now().Unix())); err != nil {
		t.Fatalf("insert legacy rows: %v", err)
	}
	if _, err := st.DB.ExecContext(ctx, `INSERT INTO user_state (user_id, pts, seq, date) VALUES (?,?,0,?) ON DUPLICATE KEY UPDATE pts=VALUES(pts)`, alice.ID, pts+2, int(time.Now().Unix())); err != nil {
		t.Fatalf("bump pts: %v", err)
	}
	for _, u := range diffSince(t, d, alice, pts) {
		switch u.(type) {
		case *tg.UpdatePinnedDialogs, *tg.UpdateFolderPeers:
			t.Fatalf("legacy rows must be skipped, got %#v", u)
		}
	}
}

func TestCustomFolderEvaluation(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "CA")
	bob := newTestUser(t, st, "CB")
	carol := newTestUser(t, st, "CC")
	ctx := context.Background()
	now := int(time.Now().Unix())
	for _, m := range []struct{ from, to int64 }{{bob.ID, alice.ID}, {carol.ID, alice.ID}} {
		if _, err := st.SendMessage(ctx, m.from, m.to, "hi", now); err != nil {
			t.Fatalf("send: %v", err)
		}
	}
	addContactAs(t, d, alice, bob, "Bobby", "", "")

	// contacts folder
	df := &tg.DialogFilter{ID: 2, Title: tg.TextWithEntities{Text: "Contacts"}}
	df.SetContacts(true)
	req := &tg.MessagesUpdateDialogFilterRequest{ID: 2}
	req.SetFilter(df)
	callRPCAs(t, d, testSession(alice.ID), req)
	out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetDialogsRequest{
		FolderID: 2, Limit: 50, OffsetPeer: &tg.InputPeerEmpty{},
	})
	md, ok := out.(*tg.MessagesDialogs)
	if !ok || len(md.Dialogs) != 1 {
		t.Fatalf("contacts folder = %T %#v", out, md)
	}
	if id := dialogPeerID(t, md.Dialogs[0].(*tg.Dialog)); id != bob.ID {
		t.Fatalf("contacts folder peer=%d want bob %d", id, bob.ID)
	}

	// include peers folder
	df2 := &tg.DialogFilter{
		ID: 3, Title: tg.TextWithEntities{Text: "Picked"},
		IncludePeers: []tg.InputPeerClass{&tg.InputPeerUser{UserID: carol.ID, AccessHash: carol.AccessHash}},
		PinnedPeers:  []tg.InputPeerClass{&tg.InputPeerUser{UserID: carol.ID, AccessHash: carol.AccessHash}},
	}
	req2 := &tg.MessagesUpdateDialogFilterRequest{ID: 3}
	req2.SetFilter(df2)
	callRPCAs(t, d, testSession(alice.ID), req2)
	out = callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetDialogsRequest{
		FolderID: 3, Limit: 50, OffsetPeer: &tg.InputPeerEmpty{},
	})
	md = out.(*tg.MessagesDialogs)
	if len(md.Dialogs) != 1 {
		t.Fatalf("include folder dialogs=%d", len(md.Dialogs))
	}
	d3 := md.Dialogs[0].(*tg.Dialog)
	if dialogPeerID(t, d3) != carol.ID || !d3.Pinned {
		t.Fatalf("include folder dialog = %+v", d3)
	}
	// custom folder pinned
	out = callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetPinnedDialogsRequest{FolderID: 3})
	pd, ok := out.(*tg.MessagesPeerDialogs)
	if !ok || len(pd.Dialogs) != 1 || dialogPeerID(t, pd.Dialogs[0].(*tg.Dialog)) != carol.ID {
		t.Fatalf("custom pinned = %T %#v", out, pd)
	}
	// custom reorder force journals
	before, _, _, _ := st.GetUserState(ctx, alice.ID)
	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesReorderPinnedDialogsRequest{
		FolderID: 3, Force: true,
	})
	var sawFilter bool
	for _, u := range diffSince(t, d, alice, before) {
		if uf, ok := u.(*tg.UpdateDialogFilter); ok && uf.ID == 3 {
			if f, ok := uf.GetFilter(); ok && len(f.(*tg.DialogFilter).PinnedPeers) == 0 {
				sawFilter = true
			}
		}
	}
	if !sawFilter {
		t.Fatalf("custom folder reorder did not journal UpdateDialogFilter")
	}

	// exclude archived
	folderPeerUpdate(t, d, alice, bob, database.FolderArchive)
	out = callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetDialogsRequest{
		FolderID: 2, Limit: 50, OffsetPeer: &tg.InputPeerEmpty{},
	})
	if got := out.(*tg.MessagesDialogs); len(got.Dialogs) != 1 {
		t.Fatalf("contacts folder should include archived contact when exclude_archived is off, got %d", len(got.Dialogs))
	} else if fid, ok := got.Dialogs[0].(*tg.Dialog).GetFolderID(); !ok || fid != database.FolderArchive {
		t.Fatalf("archived dialog in custom folder lost folder_id: %d ok=%v", fid, ok)
	}
	excl := &tg.DialogFilter{ID: 4, Title: tg.TextWithEntities{Text: "NoArch"}}
	excl.SetContacts(true)
	excl.SetExcludeArchived(true)
	exReq := &tg.MessagesUpdateDialogFilterRequest{ID: 4}
	exReq.SetFilter(excl)
	callRPCAs(t, d, testSession(alice.ID), exReq)
	out = callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetDialogsRequest{
		FolderID: 4, Limit: 50, OffsetPeer: &tg.InputPeerEmpty{},
	})
	if got := out.(*tg.MessagesDialogs); len(got.Dialogs) != 0 {
		t.Fatalf("exclude_archived folder returned %d dialogs", len(got.Dialogs))
	}
}

func TestDialogFilterTagsAndLimits(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "KA")

	if res, ok := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesToggleDialogFilterTagsRequest{Enabled: true}).(*tg.BoolTrue); !ok {
		t.Fatalf("toggleDialogFilterTags returned %T", res)
	}
	out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetDialogFiltersRequest{})
	if !out.(*tg.MessagesDialogFilters).TagsEnabled {
		t.Fatalf("tags_enabled not reflected")
	}

	// peers validation
	bob := newTestUser(t, st, "KB")
	bad := &tg.DialogFilter{ID: 2, Title: tg.TextWithEntities{Text: "Bad"},
		IncludePeers: []tg.InputPeerClass{&tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash ^ 1}}}
	badReq := &tg.MessagesUpdateDialogFilterRequest{ID: 2}
	badReq.SetFilter(bad)
	_, err := callRPCAsErr(t, d, testSession(alice.ID), badReq)
	requireRPCError(t, err, "PEER_ID_INVALID")

	good := &tg.DialogFilter{ID: 2, Title: tg.TextWithEntities{Text: "Good"},
		IncludePeers: []tg.InputPeerClass{&tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash}}}
	goodReq := &tg.MessagesUpdateDialogFilterRequest{ID: 2}
	goodReq.SetFilter(good)
	callRPCAs(t, d, testSession(alice.ID), goodReq)
	got := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetDialogFiltersRequest{}).(*tg.MessagesDialogFilters)
	found := false
	for _, fc := range got.Filters {
		if f, ok := fc.(*tg.DialogFilter); ok && f.ID == 2 {
			found = len(f.IncludePeers) == 1
		}
	}
	if !found {
		t.Fatalf("include peers did not round-trip")
	}

	// folder cap
	for id := 3; id <= 101; id++ {
		f := &tg.DialogFilter{ID: id, Title: tg.TextWithEntities{Text: "F"}}
		f.SetContacts(true)
		req := &tg.MessagesUpdateDialogFilterRequest{ID: id}
		req.SetFilter(f)
		callRPCAs(t, d, testSession(alice.ID), req)
	}
	extra := &tg.DialogFilter{ID: 102, Title: tg.TextWithEntities{Text: "Over"}}
	extra.SetContacts(true)
	extraReq := &tg.MessagesUpdateDialogFilterRequest{ID: 102}
	extraReq.SetFilter(extra)
	_, err = callRPCAsErr(t, d, testSession(alice.ID), extraReq)
	requireRPCError(t, err, "LIMIT_INVALID")
	// update at cap
	upd := &tg.DialogFilter{ID: 2, Title: tg.TextWithEntities{Text: "Good2"}}
	upd.SetContacts(true)
	updReq := &tg.MessagesUpdateDialogFilterRequest{ID: 2}
	updReq.SetFilter(upd)
	callRPCAs(t, d, testSession(alice.ID), updReq)
}

func TestArchivePinnedIdempotentAndLegacyKind9(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "IA")
	ctx := context.Background()
	unpin := func() {
		callRPCAs(t, d, testSession(alice.ID), &tg.MessagesToggleDialogPinRequest{
			Pinned: false, Peer: &tg.InputDialogPeerFolder{FolderID: database.FolderArchive},
		})
	}
	unpin()
	pts, _, _, _ := st.GetUserState(ctx, alice.ID)
	unpin() // no-op
	if after, _, _, _ := st.GetUserState(ctx, alice.ID); after != pts {
		t.Fatalf("idempotent archive unpin allocated pts: %d -> %d", pts, after)
	}

	// legacy kind 9 skip
	if _, err := st.DB.ExecContext(ctx,
		`INSERT INTO user_updates (user_id, pts, date, kind, message_id, peer_id, payload) VALUES (?,?,?,9,1,1,NULL)`,
		alice.ID, pts+1, int(time.Now().Unix())); err != nil {
		t.Fatalf("insert legacy kind9: %v", err)
	}
	if _, err := st.DB.ExecContext(ctx,
		`INSERT INTO user_state (user_id, pts, seq, date) VALUES (?,?,0,?) ON DUPLICATE KEY UPDATE pts=VALUES(pts)`,
		alice.ID, pts+1, int(time.Now().Unix())); err != nil {
		t.Fatalf("bump pts: %v", err)
	}
	for _, u := range diffSince(t, d, alice, pts) {
		if up, ok := u.(*tg.UpdateDialogPinned); ok {
			if df, ok := up.Peer.(*tg.DialogPeerFolder); ok && df.FolderID == 0 {
				t.Fatalf("legacy kind9 replayed as folder 0: %#v", up)
			}
		}
	}
}

func TestCustomFolderPaginationAndPinSemantics(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "PA")
	ctx := context.Background()
	now := int(time.Now().Unix())
	peers := make([]*database.User, 0, 5)
	for i := 0; i < 5; i++ {
		u := newTestUser(t, st, "PB")
		if _, err := st.SendMessage(ctx, u.ID, alice.ID, "hi", now); err != nil {
			t.Fatalf("send: %v", err)
		}
		peers = append(peers, u)
	}
	// main pins
	togglePin(t, d, alice, inputDialogPeer(peers[3]), true)
	togglePin(t, d, alice, inputDialogPeer(peers[4]), true)

	mk := func(id int, df *tg.DialogFilter) {
		t.Helper()
		df.ID = id
		df.Title = tg.TextWithEntities{Text: "F"}
		req := &tg.MessagesUpdateDialogFilterRequest{ID: id}
		req.SetFilter(df)
		callRPCAs(t, d, testSession(alice.ID), req)
	}
	// non contacts folder
	df := &tg.DialogFilter{}
	df.SetNonContacts(true)
	df.PinnedPeers = []tg.InputPeerClass{
		&tg.InputPeerUser{UserID: peers[0].ID, AccessHash: peers[0].AccessHash},
		&tg.InputPeerUser{UserID: peers[1].ID, AccessHash: peers[1].AccessHash},
	}
	mk(2, df)

	get := func(offsetID int64, offsetDate, limit int, excludePinned bool) []*tg.Dialog {
		t.Helper()
		out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetDialogsRequest{
			FolderID: 2, Limit: limit, OffsetID: int(offsetID), OffsetDate: offsetDate,
			ExcludePinned: excludePinned, OffsetPeer: &tg.InputPeerEmpty{},
		})
		md, ok := out.(*tg.MessagesDialogs)
		if !ok {
			t.Fatalf("getDialogs returned %T", out)
		}
		res := make([]*tg.Dialog, 0, len(md.Dialogs))
		for _, dc := range md.Dialogs {
			res = append(res, dc.(*tg.Dialog))
		}
		return res
	}

	// page 1
	page1 := get(0, 0, 3, false)
	if len(page1) != 3 {
		t.Fatalf("page1=%d want 3", len(page1))
	}
	if dialogPeerID(t, page1[0]) != peers[0].ID || !page1[0].Pinned || dialogPeerID(t, page1[1]) != peers[1].ID || !page1[1].Pinned {
		t.Fatalf("pinned prefix wrong: %v %v", dialogPeerID(t, page1[0]), dialogPeerID(t, page1[1]))
	}
	// main pins not leaked
	seen := map[int64]bool{}
	for _, dlg := range page1 {
		seen[dialogPeerID(t, dlg)] = true
		if (dialogPeerID(t, dlg) == peers[3].ID || dialogPeerID(t, dlg) == peers[4].ID) && dlg.Pinned {
			t.Fatalf("main-list pin leaked into custom folder: peer %d", dialogPeerID(t, dlg))
		}
	}
	// page 2
	cursor := page1[len(page1)-1].TopMessage
	page2 := get(int64(cursor), 0, 3, false)
	if len(page2) != 2 {
		t.Fatalf("page2=%d want 2 (cursor=%d)", len(page2), cursor)
	}
	for _, dlg := range page2 {
		id := dialogPeerID(t, dlg)
		if seen[id] {
			t.Fatalf("duplicate dialog %d across pages", id)
		}
	}
	// small limit progress
	small := get(0, 0, 2, false)
	if len(small) != 2 || dialogPeerID(t, small[0]) != peers[0].ID {
		t.Fatalf("small page1 = %d", len(small))
	}
	next := get(int64(small[1].TopMessage), 0, 2, false)
	if len(next) != 2 {
		t.Fatalf("after pinned cursor (TopMessage=%d) expected 2 non-pinned, got %d", small[1].TopMessage, len(next))
	}
	for _, dlg := range next {
		if dlg.Pinned {
			t.Fatalf("second page after pinned cursor returned pinned dialog")
		}
	}

	// pinned fills page
	df3 := &tg.DialogFilter{}
	df3.SetNonContacts(true)
	df3.PinnedPeers = []tg.InputPeerClass{
		&tg.InputPeerUser{UserID: peers[0].ID, AccessHash: peers[0].AccessHash},
		&tg.InputPeerUser{UserID: peers[1].ID, AccessHash: peers[1].AccessHash},
		&tg.InputPeerUser{UserID: peers[2].ID, AccessHash: peers[2].AccessHash},
	}
	mk(4, df3)
	getF := func(folderID int, offsetID int64, limit int) []*tg.Dialog {
		t.Helper()
		out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetDialogsRequest{
			FolderID: folderID, Limit: limit, OffsetID: int(offsetID), OffsetPeer: &tg.InputPeerEmpty{},
		})
		md, ok := out.(*tg.MessagesDialogs)
		if !ok {
			t.Fatalf("getDialogs(folder=%d) returned %T", folderID, out)
		}
		res := make([]*tg.Dialog, 0, len(md.Dialogs))
		for _, dc := range md.Dialogs {
			res = append(res, dc.(*tg.Dialog))
		}
		return res
	}
	p1 := getF(4, 0, 2)
	if len(p1) != 2 || dialogPeerID(t, p1[0]) != peers[0].ID || dialogPeerID(t, p1[1]) != peers[1].ID {
		t.Fatalf("3-pinned page1 = %v", p1)
	}
	p2 := getF(4, int64(p1[1].TopMessage), 2)
	if len(p2) != 2 || dialogPeerID(t, p2[0]) != peers[2].ID || !p2[0].Pinned {
		t.Fatalf("3-pinned page2 = %d dialogs, first=%d pinned=%v", len(p2), dialogPeerID(t, p2[0]), p2[0].Pinned)
	}
	// double cursor
	outBoth := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetDialogsRequest{
		FolderID: 4, Limit: 2, OffsetID: p1[1].TopMessage, OffsetDate: now,
		OffsetPeer: &tg.InputPeerEmpty{},
	})
	bothMD, ok := outBoth.(*tg.MessagesDialogs)
	if !ok || len(bothMD.Dialogs) != 2 {
		t.Fatalf("double-cursor page = %T len=%d, want 2", outBoth, len(bothMD.Dialogs))
	}
	if first, ok := bothMD.Dialogs[0].(*tg.Dialog); !ok || dialogPeerID(t, first) != peers[2].ID || !first.Pinned {
		t.Fatalf("double-cursor page must resume remaining pinned p2, got %#v", bothMD.Dialogs[0])
	}
	// page all
	seenAll := map[int64]bool{}
	pages := 0
	cursor3 := int64(0)
	for {
		page := getF(4, cursor3, 2)
		if len(page) == 0 {
			break
		}
		pages++
		for _, dlg := range page {
			id := dialogPeerID(t, dlg)
			if seenAll[id] {
				t.Fatalf("duplicate dialog %d while paging 3-pinned folder", id)
			}
			seenAll[id] = true
		}
		cursor3 = int64(page[len(page)-1].TopMessage)
		if pages > 10 {
			t.Fatalf("pagination did not terminate")
		}
	}
	if len(seenAll) != 5 {
		t.Fatalf("paging 3-pinned folder saw %d dialogs, want 5", len(seenAll))
	}
	// exclude pinned
	noPin := get(0, 0, 10, true)
	if len(noPin) != 3 {
		t.Fatalf("exclude_pinned returned %d, want 3 non-pinned", len(noPin))
	}
	for _, dlg := range noPin {
		if dlg.Pinned {
			t.Fatalf("exclude_pinned returned pinned dialog")
		}
	}
	// offset date fallback
	byDate := get(0, now+1, 10, false)
	if len(byDate) != 3 {
		t.Fatalf("offset_date listing=%d, want 3 non-pinned", len(byDate))
	}
	for _, dlg := range byDate {
		if dlg.Pinned {
			t.Fatalf("offset_date page returned pinned dialog")
		}
	}

	// custom pinned excludes
	dfEx := &tg.DialogFilter{}
	dfEx.SetNonContacts(true)
	dfEx.SetExcludeArchived(true)
	dfEx.PinnedPeers = []tg.InputPeerClass{
		&tg.InputPeerUser{UserID: peers[0].ID, AccessHash: peers[0].AccessHash},
		&tg.InputPeerUser{UserID: peers[1].ID, AccessHash: peers[1].AccessHash},
	}
	mk(3, dfEx)
	folderPeerUpdate(t, d, alice, peers[0], database.FolderArchive)
	pd := pinnedDialogs(t, d, alice, 3)
	if len(pd.Dialogs) != 1 || dialogPeerID(t, pd.Dialogs[0].(*tg.Dialog)) != peers[1].ID {
		t.Fatalf("excluded archived pinned peer leaked into getPinnedDialogs: %d", len(pd.Dialogs))
	}
	out3 := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetDialogsRequest{
		FolderID: 3, Limit: 10, OffsetPeer: &tg.InputPeerEmpty{},
	})
	for _, dc := range out3.(*tg.MessagesDialogs).Dialogs {
		if dialogPeerID(t, dc.(*tg.Dialog)) == peers[0].ID {
			t.Fatalf("exclude_archived pinned peer returned by getDialogs")
		}
	}
}

func TestCustomFolderReorderForceSemantics(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "RA")
	bob := newTestUser(t, st, "RB")
	carol := newTestUser(t, st, "RC")
	dave := newTestUser(t, st, "RD")
	ctx := context.Background()
	now := int(time.Now().Unix())
	for _, u := range []*database.User{bob, carol, dave} {
		if _, err := st.SendMessage(ctx, u.ID, alice.ID, "hi", now); err != nil {
			t.Fatalf("send: %v", err)
		}
	}
	df := &tg.DialogFilter{ID: 2, Title: tg.TextWithEntities{Text: "F"}}
	df.SetNonContacts(true)
	df.PinnedPeers = []tg.InputPeerClass{
		&tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		&tg.InputPeerUser{UserID: carol.ID, AccessHash: carol.AccessHash},
	}
	req := &tg.MessagesUpdateDialogFilterRequest{ID: 2}
	req.SetFilter(df)
	callRPCAs(t, d, testSession(alice.ID), req)

	pinnedIDs := func() []int64 {
		pd := pinnedDialogs(t, d, alice, 2)
		ids := []int64{}
		for _, dc := range pd.Dialogs {
			if dlg, ok := dc.(*tg.Dialog); ok {
				ids = append(ids, dialogPeerID(t, dlg))
			}
		}
		return ids
	}
	// force false partial
	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesReorderPinnedDialogsRequest{
		FolderID: 2,
		Order:    []tg.InputDialogPeerClass{&tg.InputDialogPeer{Peer: &tg.InputPeerUser{UserID: carol.ID, AccessHash: carol.AccessHash}}},
	})
	ids := pinnedIDs()
	if len(ids) != 2 || ids[0] != carol.ID || ids[1] != bob.ID {
		t.Fatalf("force=false partial reorder = %v, want [carol bob]", ids)
	}
	ptsAfter, _, _, _ := st.GetUserState(ctx, alice.ID)
	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesReorderPinnedDialogsRequest{
		FolderID: 2,
		Order:    []tg.InputDialogPeerClass{&tg.InputDialogPeer{Peer: &tg.InputPeerUser{UserID: carol.ID, AccessHash: carol.AccessHash}}},
	})
	if again, _, _, _ := st.GetUserState(ctx, alice.ID); again != ptsAfter {
		t.Fatalf("repeated custom reorder wrote pts: %d -> %d", ptsAfter, again)
	}
	// empty order no change
	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesReorderPinnedDialogsRequest{FolderID: 2})
	ids = pinnedIDs()
	if len(ids) != 2 || ids[0] != carol.ID || ids[1] != bob.ID {
		t.Fatalf("empty force=false order changed pins: %v", ids)
	}
	// force true replace
	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesReorderPinnedDialogsRequest{
		FolderID: 2, Force: true,
		Order: []tg.InputDialogPeerClass{&tg.InputDialogPeer{Peer: &tg.InputPeerUser{UserID: dave.ID, AccessHash: dave.AccessHash}}},
	})
	ids = pinnedIDs()
	if len(ids) != 1 || ids[0] != dave.ID {
		t.Fatalf("force=true reorder = %v, want [dave]", ids)
	}
	// no dialog rejected
	_, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesReorderPinnedDialogsRequest{
		FolderID: 2,
		Order:    []tg.InputDialogPeerClass{&tg.InputDialogPeer{Peer: &tg.InputPeerUser{UserID: alice.ID, AccessHash: alice.AccessHash}}},
	})
	requireRPCError(t, err, "PEER_ID_INVALID")
}

func TestDialogFilterTagsSyncsDifference(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "SA")
	ctx := context.Background()
	pts, _, _, _ := st.GetUserState(ctx, alice.ID)
	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesToggleDialogFilterTagsRequest{Enabled: true})
	var sawReload bool
	for _, u := range diffSince(t, d, alice, pts) {
		if _, ok := u.(*tg.UpdateDialogFilters); ok {
			sawReload = true
		}
	}
	if !sawReload {
		t.Fatalf("toggleDialogFilterTags did not journal UpdateDialogFilters reload")
	}
	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesToggleDialogFilterTagsRequest{Enabled: false})
	out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetDialogFiltersRequest{})
	if out.(*tg.MessagesDialogFilters).TagsEnabled {
		t.Fatalf("tags not disabled")
	}
	_, err := callRPCAsErr(t, d, testSession(0), &tg.MessagesToggleDialogFilterTagsRequest{Enabled: true})
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")
}

func TestCustomFolderHashAndCount(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "HA")
	bob := newTestUser(t, st, "HB")
	ctx := context.Background()
	if _, err := st.SendMessage(ctx, bob.ID, alice.ID, "hi", int(time.Now().Unix())); err != nil {
		t.Fatalf("send: %v", err)
	}
	addContactAs(t, d, alice, bob, "Bobby", "", "")
	df := &tg.DialogFilter{ID: 2, Title: tg.TextWithEntities{Text: "Contacts"}}
	df.SetContacts(true)
	req := &tg.MessagesUpdateDialogFilterRequest{ID: 2}
	req.SetFilter(df)
	callRPCAs(t, d, testSession(alice.ID), req)

	filter, ok, err := d.loadCustomFilter(ctx, st, alice.ID, 2)
	if err != nil || !ok {
		t.Fatalf("load filter: %v %v", ok, err)
	}
	_, _, _, hashes, total, err := d.customFolderDialogs(ctx, st, alice.ID, filter, false, 0, 0, 1)
	if err != nil || total != 1 {
		t.Fatalf("customFolderDialogs total=%d err=%v", total, err)
	}
	hash := dialogHash(hashes, nil)
	out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetDialogsRequest{
		FolderID: 2, Limit: 1, OffsetPeer: &tg.InputPeerEmpty{}, Hash: hash,
	})
	nm, ok := out.(*tg.MessagesDialogsNotModified)
	if !ok {
		t.Fatalf("matching hash should be NotModified, got %T", out)
	}
	if nm.Count != 1 {
		t.Fatalf("NotModified count=%d, want total matched 1", nm.Count)
	}
	// exclude pinned count
	filter, ok, err = d.loadCustomFilter(ctx, st, alice.ID, 2)
	if err != nil || !ok {
		t.Fatalf("load filter: %v %v", ok, err)
	}
	// pin bob
	dfPinned := *filter
	dfPinned.PinnedPeers = []tg.InputPeerClass{&tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash}}
	pReq := &tg.MessagesUpdateDialogFilterRequest{ID: 2}
	pReq.SetFilter(&dfPinned)
	callRPCAs(t, d, testSession(alice.ID), pReq)
	filter, _, _ = d.loadCustomFilter(ctx, st, alice.ID, 2)
	_, _, _, hashes, total, err = d.customFolderDialogs(ctx, st, alice.ID, filter, true, 0, 0, 10)
	if err != nil || total != 0 {
		t.Fatalf("exclude_pinned total=%d err=%v, want 0", total, err)
	}
	out = callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetDialogsRequest{
		FolderID: 2, Limit: 10, ExcludePinned: true, OffsetPeer: &tg.InputPeerEmpty{}, Hash: dialogHash(hashes, nil),
	})
	nm, ok = out.(*tg.MessagesDialogsNotModified)
	if !ok || nm.Count != 0 {
		t.Fatalf("exclude_pinned NotModified = %T count=%v, want count 0", out, nm)
	}
	// pin change changes hash
	df.PinnedPeers = []tg.InputPeerClass{&tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash}}
	req2 := &tg.MessagesUpdateDialogFilterRequest{ID: 2}
	req2.SetFilter(df)
	callRPCAs(t, d, testSession(alice.ID), req2)
	out = callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetDialogsRequest{
		FolderID: 2, Limit: 1, OffsetPeer: &tg.InputPeerEmpty{}, Hash: hash,
	})
	if _, ok := out.(*tg.MessagesDialogs); !ok {
		t.Fatalf("hash after pin change should return full list, got %T", out)
	}
}
