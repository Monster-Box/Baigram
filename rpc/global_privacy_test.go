package rpc

import (
	"strings"
	"testing"

	"github.com/gotd/td/tg"
)

func TestGlobalPrivacySettingsRoundTrip(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "GA")
	bob := newTestUser(t, st, "GB")

	// defaults all off
	out := callRPCAs(t, d, testSession(alice.ID), &tg.AccountGetGlobalPrivacySettingsRequest{})
	g, ok := out.(*tg.GlobalPrivacySettings)
	if !ok {
		t.Fatalf("getGlobalPrivacySettings returned %T", out)
	}
	if g.KeepArchivedUnmuted || g.KeepArchivedFolders || g.ArchiveAndMuteNewNoncontactPeers {
		t.Fatalf("defaults wrong: %+v", g)
	}

	settings := &tg.GlobalPrivacySettings{}
	settings.SetKeepArchivedUnmuted(true)
	settings.SetKeepArchivedFolders(true)
	settings.SetArchiveAndMuteNewNoncontactPeers(true)
	setReq := &tg.AccountSetGlobalPrivacySettingsRequest{Settings: *settings}
	out = callRPCAs(t, d, testSession(alice.ID), setReq)
	if saved, ok := out.(*tg.GlobalPrivacySettings); !ok {
		t.Fatalf("setGlobalPrivacySettings returned %T", out)
	} else if !saved.KeepArchivedFolders || !saved.ArchiveAndMuteNewNoncontactPeers {
		t.Fatalf("setGlobalPrivacySettings returned stale settings: %+v", saved)
	}

	out = callRPCAs(t, d, testSession(alice.ID), &tg.AccountGetGlobalPrivacySettingsRequest{})
	g = out.(*tg.GlobalPrivacySettings)
	if !g.KeepArchivedUnmuted || !g.KeepArchivedFolders || !g.ArchiveAndMuteNewNoncontactPeers {
		t.Fatalf("settings not persisted: %+v", g)
	}

	// per user isolation
	out = callRPCAs(t, d, testSession(bob.ID), &tg.AccountGetGlobalPrivacySettingsRequest{})
	bg := out.(*tg.GlobalPrivacySettings)
	if bg.KeepArchivedUnmuted || bg.KeepArchivedFolders || bg.ArchiveAndMuteNewNoncontactPeers {
		t.Fatalf("bob settings affected by alice: %+v", bg)
	}

	// unauthenticated rejected
	_, err := callRPCAsErr(t, d, testSession(0), &tg.AccountGetGlobalPrivacySettingsRequest{})
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")
	_, err = callRPCAsErr(t, d, testSession(0), &tg.AccountSetGlobalPrivacySettingsRequest{Settings: *settings})
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")
}

func TestDialogFiltersCRUD(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "FA")
	bob := newTestUser(t, st, "FB")

	createOrUpdate := func(viewerID int64, id int, title string, contacts bool) {
		t.Helper()
		df := &tg.DialogFilter{ID: id, Title: tg.TextWithEntities{Text: title}}
		if contacts {
			df.SetContacts(true)
		} else {
			df.SetBots(true)
		}
		req := &tg.MessagesUpdateDialogFilterRequest{ID: id}
		req.SetFilter(df)
		if res, ok := callRPCAs(t, d, testSession(viewerID), req).(*tg.BoolTrue); !ok {
			t.Fatalf("updateDialogFilter returned %T", res)
		}
	}
	list := func(viewerID int64) []tg.DialogFilterClass {
		t.Helper()
		out := callRPCAs(t, d, testSession(viewerID), &tg.MessagesGetDialogFiltersRequest{})
		mf, ok := out.(*tg.MessagesDialogFilters)
		if !ok {
			t.Fatalf("getDialogFilters returned %T", out)
		}
		if len(mf.Filters) == 0 {
			t.Fatalf("getDialogFilters must start with the default filter")
		}
		if _, ok := mf.Filters[0].(*tg.DialogFilterDefault); !ok {
			t.Fatalf("filters[0] is %T, want *tg.DialogFilterDefault", mf.Filters[0])
		}
		return mf.Filters[1:]
	}

	if got := list(alice.ID); len(got) != 0 {
		t.Fatalf("alice initially has %d filters", len(got))
	}

	createOrUpdate(alice.ID, 2, "Work", true)
	createOrUpdate(alice.ID, 3, "Friends", false)
	got := list(alice.ID)
	if len(got) != 2 {
		t.Fatalf("filters=%d, want 2", len(got))
	}
	f0, ok := got[0].(*tg.DialogFilter)
	if !ok || f0.ID != 2 || f0.Title.Text != "Work" || !f0.Contacts {
		t.Fatalf("filter[0] = %#v", got[0])
	}
	f1 := got[1].(*tg.DialogFilter)
	if f1.ID != 3 || f1.Title.Text != "Friends" || f1.Contacts || !f1.Bots {
		t.Fatalf("filter[1] = %#v", got[1])
	}

	// update existing keeps position
	createOrUpdate(alice.ID, 2, "Job", false)
	got = list(alice.ID)
	f0 = got[0].(*tg.DialogFilter)
	if f0.Title.Text != "Job" || f0.Contacts {
		t.Fatalf("updated filter = %#v", f0)
	}

	// reorder
	if res, ok := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesUpdateDialogFiltersOrderRequest{Order: []int{3, 2}}).(*tg.BoolTrue); !ok {
		t.Fatalf("updateDialogFiltersOrder returned %T", res)
	}
	got = list(alice.ID)
	if got[0].(*tg.DialogFilter).ID != 3 || got[1].(*tg.DialogFilter).ID != 2 {
		t.Fatalf("reorder failed: %v, %v", got[0].(*tg.DialogFilter).ID, got[1].(*tg.DialogFilter).ID)
	}

	// per user isolation
	if got := list(bob.ID); len(got) != 0 {
		t.Fatalf("bob sees %d filters", len(got))
	}
	callRPCAs(t, d, testSession(bob.ID), &tg.MessagesUpdateDialogFilterRequest{ID: 2})
	if got := list(alice.ID); len(got) != 2 {
		t.Fatalf("bob deleted alice's filter: %d left", len(got))
	}

	// validation
	bad := &tg.MessagesUpdateDialogFilterRequest{ID: 1}
	bad.SetFilter(&tg.DialogFilter{ID: 1, Title: tg.TextWithEntities{Text: "x"}})
	_, err := callRPCAsErr(t, d, testSession(alice.ID), bad)
	requireRPCError(t, err, "FILTER_ID_INVALID")
	empty := &tg.MessagesUpdateDialogFilterRequest{ID: 5}
	empty.SetFilter(&tg.DialogFilter{ID: 5, Title: tg.TextWithEntities{Text: ""}})
	_, err = callRPCAsErr(t, d, testSession(alice.ID), empty)
	requireRPCError(t, err, "FILTER_TITLE_EMPTY")
	noCond := &tg.MessagesUpdateDialogFilterRequest{ID: 5}
	noCond.SetFilter(&tg.DialogFilter{ID: 5, Title: tg.TextWithEntities{Text: "Nothing"}})
	_, err = callRPCAsErr(t, d, testSession(alice.ID), noCond)
	requireRPCError(t, err, "FILTER_INCLUDE_EMPTY")
	longF := &tg.DialogFilter{ID: 5, Title: tg.TextWithEntities{Text: strings.Repeat("x", 65)}}
	longF.SetContacts(true)
	tooLong2 := &tg.MessagesUpdateDialogFilterRequest{ID: 5}
	tooLong2.SetFilter(longF)
	_, err = callRPCAsErr(t, d, testSession(alice.ID), tooLong2)
	requireRPCError(t, err, "LIMIT_INVALID")
	chatlist := &tg.MessagesUpdateDialogFilterRequest{ID: 5}
	chatlist.SetFilter(&tg.DialogFilterChatlist{ID: 5, Title: tg.TextWithEntities{Text: "List"}})
	_, err = callRPCAsErr(t, d, testSession(alice.ID), chatlist)
	requireRPCError(t, err, "FILTER_NOT_SUPPORTED")
	// order with default filter id cleaned
	if res, ok := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesUpdateDialogFiltersOrderRequest{Order: []int{2, 2, 0, 3}}).(*tg.BoolTrue); !ok {
		t.Fatalf("order with default filter id returned %T", res)
	}

	// unauthenticated rejected
	_, err = callRPCAsErr(t, d, testSession(0), &tg.MessagesGetDialogFiltersRequest{})
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")

	// delete without filter flag
	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesUpdateDialogFilterRequest{ID: 3})
	got = list(alice.ID)
	if len(got) != 1 || got[0].(*tg.DialogFilter).ID != 2 {
		t.Fatalf("after delete: %d filters", len(got))
	}
}
