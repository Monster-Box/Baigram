package rpc

import (
	"context"
	"testing"
	"time"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func inputDialogPeer(u *database.User) *tg.InputDialogPeer {
	return &tg.InputDialogPeer{Peer: &tg.InputPeerUser{UserID: u.ID, AccessHash: u.AccessHash}}
}

func togglePin(t *testing.T, d *Dispatcher, viewer *database.User, peer *tg.InputDialogPeer, pinned bool) tg.BoolClass {
	t.Helper()
	out := callRPCAs(t, d, testSession(viewer.ID), &tg.MessagesToggleDialogPinRequest{
		Pinned: pinned, Peer: peer,
	})
	b, ok := out.(tg.BoolClass)
	if !ok {
		t.Fatalf("toggleDialogPin returned %T", out)
	}
	return b
}

func pinnedDialogs(t *testing.T, d *Dispatcher, viewer *database.User, folderID int) *tg.MessagesPeerDialogs {
	t.Helper()
	out := callRPCAs(t, d, testSession(viewer.ID), &tg.MessagesGetPinnedDialogsRequest{FolderID: folderID})
	pd, ok := out.(*tg.MessagesPeerDialogs)
	if !ok {
		t.Fatalf("getPinnedDialogs returned %T", out)
	}
	return pd
}

func dialogsInFolder(t *testing.T, d *Dispatcher, viewer *database.User, folderID int, excludePinned bool) []*tg.Dialog {
	t.Helper()
	out := callRPCAs(t, d, testSession(viewer.ID), &tg.MessagesGetDialogsRequest{
		FolderID: folderID, ExcludePinned: excludePinned, Limit: 50, OffsetPeer: &tg.InputPeerEmpty{},
	})
	md, ok := out.(*tg.MessagesDialogs)
	if !ok {
		t.Fatalf("getDialogs returned %T", out)
	}
	outDialogs := make([]*tg.Dialog, 0, len(md.Dialogs))
	for _, dc := range md.Dialogs {
		if _, ok := dc.(*tg.DialogFolder); ok {
			continue
		}
		dlg, ok := dc.(*tg.Dialog)
		if !ok {
			t.Fatalf("dialog is %T", dc)
		}
		outDialogs = append(outDialogs, dlg)
	}
	return outDialogs
}

func rawDialogEntries(t *testing.T, d *Dispatcher, viewer *database.User, folderID int, excludePinned bool) []tg.DialogClass {
	t.Helper()
	out := callRPCAs(t, d, testSession(viewer.ID), &tg.MessagesGetDialogsRequest{
		FolderID: folderID, ExcludePinned: excludePinned, Limit: 50, OffsetPeer: &tg.InputPeerEmpty{},
	})
	md, ok := out.(*tg.MessagesDialogs)
	if !ok {
		t.Fatalf("getDialogs returned %T", out)
	}
	return md.Dialogs
}

func dialogPeerID(t *testing.T, dlg *tg.Dialog) int64 {
	t.Helper()
	pu, ok := dlg.Peer.(*tg.PeerUser)
	if !ok {
		t.Fatalf("dialog peer %T", dlg.Peer)
	}
	return pu.UserID
}

func TestToggleDialogPin(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")
	ctx := context.Background()
	now := int(time.Now().Unix())
	for _, m := range []struct{ from, to int64 }{
		{bob.ID, alice.ID}, {alice.ID, bob.ID},
		{carol.ID, alice.ID}, {alice.ID, carol.ID},
	} {
		if _, err := st.SendMessage(ctx, m.from, m.to, "hi", now); err != nil {
			t.Fatalf("send message: %v", err)
		}
	}

	if b := togglePin(t, d, alice, inputDialogPeer(bob), true); b.String() == (&tg.BoolFalse{}).String() {
		t.Fatalf("expected true, got %s", b)
	}
	// idempotent pin
	togglePin(t, d, alice, inputDialogPeer(bob), true)
	togglePin(t, d, alice, inputDialogPeer(carol), true)

	pd := pinnedDialogs(t, d, alice, 0)
	if len(pd.Dialogs) != 2 {
		t.Fatalf("pinned dialogs=%d, want 2", len(pd.Dialogs))
	}
	first, ok := pd.Dialogs[0].(*tg.Dialog)
	if !ok || !first.Pinned {
		t.Fatalf("first pinned dialog invalid: %#v", pd.Dialogs[0])
	}
	if dialogPeerID(t, first) != carol.ID {
		t.Fatalf("newest pin should be first, got peer %d want carol %d", dialogPeerID(t, first), carol.ID)
	}
	second := pd.Dialogs[1].(*tg.Dialog)
	if dialogPeerID(t, second) != bob.ID || !second.Pinned {
		t.Fatalf("second pinned dialog = %+v", second)
	}
	userInUsers(t, pd.Users, bob.ID)
	userInUsers(t, pd.Users, carol.ID)

	// getDialogs pinned first
	list := dialogsInFolder(t, d, alice, 0, false)
	if len(list) != 2 || !list[0].Pinned || !list[1].Pinned {
		t.Fatalf("getDialogs pinned prefix wrong: %+v", list)
	}
	// excludePinned
	if got := dialogsInFolder(t, d, alice, 0, true); len(got) != 0 {
		t.Fatalf("excludePinned returned %d dialogs", len(got))
	}

	// per user pin state
	if got := pinnedDialogs(t, d, bob, 0); len(got.Dialogs) != 0 {
		t.Fatalf("bob saw pinned dialogs: %d", len(got.Dialogs))
	}

	// unpin returns true
	if b := togglePin(t, d, alice, inputDialogPeer(bob), false); b.String() != (&tg.BoolTrue{}).String() {
		t.Fatalf("unpin should return true, got %s", b)
	}
	pd = pinnedDialogs(t, d, alice, 0)
	if len(pd.Dialogs) != 1 || dialogPeerID(t, pd.Dialogs[0].(*tg.Dialog)) != carol.ID {
		t.Fatalf("pinned after unpin = %+v", pd.Dialogs)
	}
	list = dialogsInFolder(t, d, alice, 0, false)
	if len(list) != 2 {
		t.Fatalf("dialogs after unpin=%d", len(list))
	}
	for _, dlg := range list {
		if dialogPeerID(t, dlg) == bob.ID && dlg.Pinned {
			t.Fatalf("bob dialog still pinned")
		}
	}
}

func TestToggleDialogPinAuthorization(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")
	ctx := context.Background()
	now := int(time.Now().Unix())
	if _, err := st.SendMessage(ctx, bob.ID, alice.ID, "hi", now); err != nil {
		t.Fatalf("send: %v", err)
	}
	togglePin(t, d, alice, inputDialogPeer(bob), true)

	// carol no dialog pin fails
	_, err := callRPCAsErr(t, d, testSession(carol.ID), &tg.MessagesToggleDialogPinRequest{
		Pinned: true, Peer: inputDialogPeer(bob),
	})
	requireRPCError(t, err, "PEER_ID_INVALID")

	// carol cannot pin alice dialog
	_, err = callRPCAsErr(t, d, testSession(carol.ID), &tg.MessagesToggleDialogPinRequest{
		Pinned: true, Peer: inputDialogPeer(alice),
	})
	requireRPCError(t, err, "PEER_ID_INVALID")

	// bad access hash rejected
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesToggleDialogPinRequest{
		Pinned: false,
		Peer:   &tg.InputDialogPeer{Peer: &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash ^ 1}},
	})
	requireRPCError(t, err, "PEER_ID_INVALID")

	// unauthenticated rejected
	_, err = callRPCAsErr(t, d, testSession(0), &tg.MessagesToggleDialogPinRequest{
		Pinned: true, Peer: inputDialogPeer(bob),
	})
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")

	// alice pin intact
	pd := pinnedDialogs(t, d, alice, 0)
	if len(pd.Dialogs) != 1 || dialogPeerID(t, pd.Dialogs[0].(*tg.Dialog)) != bob.ID {
		t.Fatalf("alice pinned state changed: %+v", pd.Dialogs)
	}
}

func TestArchiveDialogs(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")
	ctx := context.Background()
	now := int(time.Now().Unix())
	for _, m := range []struct{ from, to int64 }{
		{bob.ID, alice.ID}, {bob.ID, carol.ID},
	} {
		if _, err := st.SendMessage(ctx, m.from, m.to, "hi", now); err != nil {
			t.Fatalf("send message: %v", err)
		}
	}

	archive := func(viewer *database.User, peer *database.User, folder int) tg.UpdatesClass {
		t.Helper()
		out := callRPCAs(t, d, testSession(viewer.ID), &tg.FoldersEditPeerFoldersRequest{
			FolderPeers: []tg.InputFolderPeer{
				{Peer: &tg.InputPeerUser{UserID: peer.ID, AccessHash: peer.AccessHash}, FolderID: folder},
			},
		})
		upd, ok := out.(tg.UpdatesClass)
		if !ok {
			t.Fatalf("editPeerFolders returned %T", out)
		}
		return upd
	}

	upd := archive(alice, bob, database.FolderArchive)
	u, ok := upd.(*tg.Updates)
	if !ok {
		t.Fatalf("editPeerFolders returned %T", upd)
	}
	if len(u.Updates) != 1 {
		t.Fatalf("updates=%d, want 1", len(u.Updates))
	}
	fu, ok := u.Updates[0].(*tg.UpdateFolderPeers)
	if !ok {
		t.Fatalf("update is %T", u.Updates[0])
	}
	if len(fu.FolderPeers) != 1 || fu.FolderPeers[0].FolderID != database.FolderArchive || fu.Pts <= 0 || fu.PtsCount != 1 {
		t.Fatalf("folder peers update = %+v", fu)
	}
	if pu, ok := fu.FolderPeers[0].Peer.(*tg.PeerUser); !ok || pu.UserID != bob.ID {
		t.Fatalf("folder peer = %#v", fu.FolderPeers[0].Peer)
	}
	userInUsers(t, u.Users, bob.ID)

	// main folder hides bob
	if got := dialogsInFolder(t, d, alice, database.FolderMain, false); len(got) != 0 {
		t.Fatalf("main folder still has archived dialog: %+v", got)
	}
	archived := dialogsInFolder(t, d, alice, database.FolderArchive, false)
	if len(archived) != 1 || dialogPeerID(t, archived[0]) != bob.ID {
		t.Fatalf("archive folder = %+v", archived)
	}
	if fid, ok := archived[0].GetFolderID(); !ok || fid != database.FolderArchive {
		t.Fatalf("dialog folder id = %d ok=%v", fid, ok)
	}
	// getPeerDialogs folder
	pdOut := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetPeerDialogsRequest{
		Peers: []tg.InputDialogPeerClass{inputDialogPeer(bob)},
	}).(*tg.MessagesPeerDialogs)
	if len(pdOut.Dialogs) != 1 {
		t.Fatalf("getPeerDialogs=%d", len(pdOut.Dialogs))
	}
	if fid, ok := pdOut.Dialogs[0].(*tg.Dialog).GetFolderID(); !ok || fid != database.FolderArchive {
		t.Fatalf("getPeerDialogs folder id = %d ok=%v", fid, ok)
	}

	// pinned folder scoped
	togglePin(t, d, alice, inputDialogPeer(bob), true)
	mainPinned := pinnedDialogs(t, d, alice, database.FolderMain)
	if len(mainPinned.Dialogs) != 1 {
		t.Fatalf("main folder pinned=%d, want 1 archive folder row", len(mainPinned.Dialogs))
	}
	folderDlg, ok := mainPinned.Dialogs[0].(*tg.DialogFolder)
	if !ok || folderDlg.Folder.ID != database.FolderArchive || folderDlg.TopMessage == 0 || !folderDlg.Pinned {
		t.Fatalf("archive folder dialog = %#v", mainPinned.Dialogs[0])
	}
	if fp, ok := folderDlg.Peer.(*tg.PeerUser); !ok || fp.UserID != bob.ID {
		t.Fatalf("archive folder peer = %#v", folderDlg.Peer)
	}
	if len(mainPinned.Messages) == 0 {
		t.Fatalf("archive folder dialog must ship its top message")
	}
	archivePinned := pinnedDialogs(t, d, alice, database.FolderArchive)
	if len(archivePinned.Dialogs) != 1 {
		t.Fatalf("archive pinned=%d, want 1", len(archivePinned.Dialogs))
	}
	if _, ok := archivePinned.Dialogs[0].(*tg.Dialog); !ok {
		t.Fatalf("archive pinned dialog is %T", archivePinned.Dialogs[0])
	}

	// carol archive does not move alice
	archive(carol, bob, database.FolderArchive)
	if got := dialogsInFolder(t, d, alice, database.FolderArchive, false); len(got) != 1 {
		t.Fatalf("alice archive changed by carol: %+v", got)
	}
	// carol cannot archive alice dialog
	_, err := callRPCAsErr(t, d, testSession(carol.ID), &tg.FoldersEditPeerFoldersRequest{
		FolderPeers: []tg.InputFolderPeer{
			{Peer: &tg.InputPeerUser{UserID: alice.ID, AccessHash: alice.AccessHash}, FolderID: database.FolderArchive},
		},
	})
	requireRPCError(t, err, "PEER_ID_INVALID")

	// invalid folder rejected
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.FoldersEditPeerFoldersRequest{
		FolderPeers: []tg.InputFolderPeer{
			{Peer: &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash}, FolderID: 7},
		},
	})
	requireRPCError(t, err, "FOLDER_ID_INVALID")

	// unauthenticated rejected
	_, err = callRPCAsErr(t, d, testSession(0), &tg.FoldersEditPeerFoldersRequest{
		FolderPeers: []tg.InputFolderPeer{
			{Peer: &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash}, FolderID: database.FolderMain},
		},
	})
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")

	// unarchive restores main
	upd = archive(alice, bob, database.FolderMain)
	u, ok = upd.(*tg.Updates)
	if !ok || len(u.Updates) != 1 {
		t.Fatalf("unarchive updates = %#v", upd)
	}
	if got := dialogsInFolder(t, d, alice, database.FolderMain, false); len(got) != 1 {
		t.Fatalf("main folder after unarchive=%d", len(got))
	}
	if got := dialogsInFolder(t, d, alice, database.FolderArchive, false); len(got) != 0 {
		t.Fatalf("archive after unarchive=%d", len(got))
	}
	// archive row gone after unarchive
	afterPinned := pinnedDialogs(t, d, alice, database.FolderMain)
	if len(afterPinned.Dialogs) != 0 {
		t.Fatalf("after unarchive main pinned=%d, want 0", len(afterPinned.Dialogs))
	}
}

func TestDialogStateInDifference(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	ctx := context.Background()
	now := int(time.Now().Unix())
	if _, err := st.SendMessage(ctx, bob.ID, alice.ID, "hi", now); err != nil {
		t.Fatalf("send: %v", err)
	}
	_, _, _, err := st.SetDialogPinned(ctx, alice.ID, bob.ID, true, now)
	if err != nil {
		t.Fatalf("pin: %v", err)
	}
	_, _, err = st.SetPeerFolders(ctx, alice.ID, []database.DialogPeerUpdate{{PeerID: bob.ID, FolderID: database.FolderArchive}}, now)
	if err != nil {
		t.Fatalf("archive: %v", err)
	}
	out := callRPCAs(t, d, testSession(alice.ID), &tg.UpdatesGetDifferenceRequest{Pts: 0})
	diff, ok := out.(*tg.UpdatesDifference)
	if !ok {
		t.Fatalf("getDifference returned %T", out)
	}
	var sawPin, sawFolder bool
	for _, u := range diff.OtherUpdates {
		switch v := u.(type) {
		case *tg.UpdateDialogPinned:
			if pu, ok := v.Peer.(*tg.DialogPeer); ok {
				if uid, ok := pu.Peer.(*tg.PeerUser); ok && uid.UserID == bob.ID && v.Pinned {
					sawPin = true
				}
			}
		case *tg.UpdateFolderPeers:
			for _, fp := range v.FolderPeers {
				if pu, ok := fp.Peer.(*tg.PeerUser); ok && pu.UserID == bob.ID && fp.FolderID == database.FolderArchive {
					sawFolder = true
				}
			}
		}
	}
	if !sawPin || !sawFolder {
		t.Fatalf("difference missing dialog updates: pin=%v folder=%v updates=%#v", sawPin, sawFolder, diff.OtherUpdates)
	}
}

func TestArchiveFolderRowPinning(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "RA")
	bob := newTestUser(t, st, "RB")
	ctx := context.Background()
	if _, err := st.SendMessage(ctx, bob.ID, alice.ID, "hi", int(time.Now().Unix())); err != nil {
		t.Fatalf("send: %v", err)
	}
	archivePeer := func(folder int) {
		t.Helper()
		callRPCAs(t, d, testSession(alice.ID), &tg.FoldersEditPeerFoldersRequest{
			FolderPeers: []tg.InputFolderPeer{{Peer: &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash}, FolderID: folder}},
		})
	}
	archivePeer(database.FolderArchive)

	// getDialogs main carries dialogFolder
	entries := rawDialogEntries(t, d, alice, database.FolderMain, false)
	if len(entries) != 1 {
		t.Fatalf("main list entries=%d, want 1 dialogFolder", len(entries))
	}
	fd, ok := entries[0].(*tg.DialogFolder)
	if !ok || !fd.Pinned || fd.Folder.ID != database.FolderArchive {
		t.Fatalf("main list entry = %#v", entries[0])
	}
	if len(rawDialogEntries(t, d, alice, database.FolderMain, true)) != 0 {
		t.Fatalf("exclude_pinned main list must not carry dialogFolder")
	}

	// unpin archive row
	out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesToggleDialogPinRequest{
		Pinned: false, Peer: &tg.InputDialogPeerFolder{FolderID: database.FolderArchive},
	})
	if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("unpin archive returned %T", out)
	}
	if got := pinnedDialogs(t, d, alice, database.FolderMain); len(got.Dialogs) != 0 {
		t.Fatalf("unpinned archive still in getPinnedDialogs: %#v", got.Dialogs)
	}
	// still in getDialogs unpinned
	entries = rawDialogEntries(t, d, alice, database.FolderMain, false)
	if len(entries) != 1 {
		t.Fatalf("main list entries after unpin=%d", len(entries))
	}
	if fd, ok := entries[0].(*tg.DialogFolder); !ok || fd.Pinned {
		t.Fatalf("dialogFolder should be unpinned: %#v", entries[0])
	}

	// re-pin archive row
	out = callRPCAs(t, d, testSession(alice.ID), &tg.MessagesToggleDialogPinRequest{
		Pinned: true, Peer: &tg.InputDialogPeerFolder{FolderID: database.FolderArchive},
	})
	if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("re-pin archive returned %T", out)
	}
	got := pinnedDialogs(t, d, alice, database.FolderMain)
	if len(got.Dialogs) != 1 {
		t.Fatalf("re-pinned archive missing: %d", len(got.Dialogs))
	}
	if fd, ok := got.Dialogs[0].(*tg.DialogFolder); !ok || !fd.Pinned {
		t.Fatalf("archive row = %#v", got.Dialogs[0])
	}

	// invalid folder rejected
	_, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesToggleDialogPinRequest{
		Pinned: true, Peer: &tg.InputDialogPeerFolder{FolderID: 5},
	})
	requireRPCError(t, err, "FOLDER_ID_INVALID")
}

func TestReorderPinnedDialogs(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "OA")
	bob := newTestUser(t, st, "OB")
	carol := newTestUser(t, st, "OC")
	ctx := context.Background()
	now := int(time.Now().Unix())
	for _, m := range []struct{ from, to int64 }{
		{bob.ID, alice.ID}, {carol.ID, alice.ID},
	} {
		if _, err := st.SendMessage(ctx, m.from, m.to, "hi", now); err != nil {
			t.Fatalf("send: %v", err)
		}
	}
	order := func(peers ...*database.User) *tg.MessagesReorderPinnedDialogsRequest {
		req := &tg.MessagesReorderPinnedDialogsRequest{FolderID: database.FolderMain}
		for _, p := range peers {
			req.Order = append(req.Order, &tg.InputDialogPeer{Peer: &tg.InputPeerUser{UserID: p.ID, AccessHash: p.AccessHash}})
		}
		return req
	}
	togglePin(t, d, alice, inputDialogPeer(carol), true)
	togglePin(t, d, alice, inputDialogPeer(bob), true)
	peersOf := func() []int64 {
		pd := pinnedDialogs(t, d, alice, database.FolderMain)
		ids := []int64{}
		for _, dc := range pd.Dialogs {
			if dlg, ok := dc.(*tg.Dialog); ok {
				ids = append(ids, dialogPeerID(t, dlg))
			}
		}
		return ids
	}
	if ids := peersOf(); len(ids) != 2 || ids[0] != bob.ID {
		t.Fatalf("before reorder = %v", ids)
	}
	out := callRPCAs(t, d, testSession(alice.ID), order(bob, carol))
	if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("reorder returned %T", out)
	}
	if ids := peersOf(); len(ids) != 2 || ids[0] != bob.ID || ids[1] != carol.ID {
		t.Fatalf("after reorder [bob,carol] = %v", ids)
	}
	callRPCAs(t, d, testSession(alice.ID), order(carol, bob))
	if ids := peersOf(); len(ids) != 2 || ids[0] != carol.ID || ids[1] != bob.ID {
		t.Fatalf("after reorder [carol,bob] = %v", ids)
	}
	// invalid folder
	_, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesReorderPinnedDialogsRequest{FolderID: 3})
	requireRPCError(t, err, "FOLDER_ID_INVALID")
	// unauthenticated
	_, err = callRPCAsErr(t, d, testSession(0), order(bob))
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")
}

func TestPinnedDialogsLimit(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "LA")
	ctx := context.Background()
	now := int(time.Now().Unix())
	users := make([]*database.User, 0, pinnedDialogsLimitMain+1)
	for i := 0; i < pinnedDialogsLimitMain+1; i++ {
		u := newTestUser(t, st, "LP")
		if _, err := st.SendMessage(ctx, u.ID, alice.ID, "hi", now); err != nil {
			t.Fatalf("send: %v", err)
		}
		users = append(users, u)
	}
	for i := 0; i < pinnedDialogsLimitMain; i++ {
		togglePin(t, d, alice, inputDialogPeer(users[i]), true)
	}
	_, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesToggleDialogPinRequest{
		Pinned: true, Peer: inputDialogPeer(users[pinnedDialogsLimitMain]),
	})
	requireRPCError(t, err, "PINNED_DIALOGS_TOO_MUCH")
	// repeat pin idempotent
	togglePin(t, d, alice, inputDialogPeer(users[0]), true)
}
