package rpc

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

func newContactsDispatcher(t *testing.T, st *database.Store) *Dispatcher {
	t.Helper()
	d := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.SetStore(st)
	return d
}

func addContactAs(t *testing.T, d *Dispatcher, viewer, peer *database.User, first, last, note string) layerx.Out {
	t.Helper()
	req := &tg.ContactsAddContactRequest{
		ID:        &tg.InputUser{UserID: peer.ID, AccessHash: peer.AccessHash},
		FirstName: first,
		LastName:  last,
	}
	if note != "" {
		req.SetNote(tg.TextWithEntities{Text: note})
	}
	return callRPCAs(t, d, testSession(viewer.ID), req)
}

func contactsOf(t *testing.T, d *Dispatcher, viewer *database.User) *tg.ContactsContacts {
	t.Helper()
	out := callRPCAs(t, d, testSession(viewer.ID), &tg.ContactsGetContactsRequest{})
	c, ok := out.(*tg.ContactsContacts)
	if !ok {
		t.Fatalf("getContacts returned %T", out)
	}
	return c
}

func userInUsers(t *testing.T, users []tg.UserClass, id int64) *tg.User {
	t.Helper()
	for _, uc := range users {
		if u, ok := uc.(*tg.User); ok && u.ID == id {
			return u
		}
	}
	t.Fatalf("user %d not in users vector", id)
	return nil
}

func contactIDsOf(t *testing.T, d *Dispatcher, viewer *database.User) []int64 {
	t.Helper()
	out := callRPCAs(t, d, testSession(viewer.ID), &tg.ContactsGetContactIDsRequest{})
	vec, ok := out.(longVector)
	if !ok {
		t.Fatalf("getContactIDs returned %T", out)
	}
	return vec
}

func savedContactsOf(t *testing.T, d *Dispatcher, viewer *database.User) []tg.SavedPhoneContact {
	t.Helper()
	out := callRPCAs(t, d, testSession(viewer.ID), &tg.ContactsGetSavedRequest{})
	vec, ok := out.(savedPhoneContactVector)
	if !ok {
		t.Fatalf("getSaved returned %T", out)
	}
	return vec
}

func setPrivacy(t *testing.T, d *Dispatcher, st *database.Store, userID int64, key string, kinds ...string) {
	t.Helper()
	rules := make([]database.PrivacyRule, 0, len(kinds))
	for _, k := range kinds {
		rules = append(rules, database.PrivacyRule{Kind: k})
	}
	if err := st.SetPrivacyRules(context.Background(), userID, key, rules); err != nil {
		t.Fatalf("set privacy %s: %v", key, err)
	}
	d.invalidatePrivacy(userID)
}

func TestContactsAddContactAndFlags(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")

	out := addContactAs(t, d, alice, bob, "Bobby", "", "private note")
	upd, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("addContact returned %T", out)
	}
	peer := userInUsers(t, upd.Users, bob.ID)
	if !peer.Contact || peer.MutualContact {
		t.Fatalf("peer flags contact=%v mutual=%v", peer.Contact, peer.MutualContact)
	}
	if peer.FirstName != "Bobby" {
		t.Fatalf("addContact response name %q", peer.FirstName)
	}
	if peer.Phone != "" {
		t.Fatalf("peer phone leaked before reciprocal contact: %q", peer.Phone)
	}

	list := contactsOf(t, d, alice)
	if len(list.Contacts) != 1 || list.Contacts[0].UserID != bob.ID || list.Contacts[0].Mutual {
		t.Fatalf("alice contacts %#v", list.Contacts)
	}
	if list.SavedCount != 1 {
		t.Fatalf("saved count %d", list.SavedCount)
	}
	contact := userInUsers(t, list.Users, bob.ID)
	if !contact.Contact || contact.MutualContact {
		t.Fatalf("list flags contact=%v mutual=%v", contact.Contact, contact.MutualContact)
	}
	if contact.FirstName != "Bobby" {
		t.Fatalf("local name %q", contact.FirstName)
	}

	if got := contactsOf(t, d, bob); len(got.Contacts) != 0 {
		t.Fatalf("bob contacts leaked %#v", got.Contacts)
	}
	ids := contactIDsOf(t, d, alice)
	if len(ids) != 1 || ids[0] != bob.ID {
		t.Fatalf("contact ids %v", ids)
	}
	saved := savedContactsOf(t, d, alice)
	if len(saved) != 1 || saved[0].FirstName != "Bobby" || saved[0].Date <= 0 {
		t.Fatalf("saved %#v", saved)
	}
	if saved[0].Phone != "" {
		t.Fatalf("getSaved leaked hidden phone %q", saved[0].Phone)
	}

	global, err := st.GetUserByID(context.Background(), bob.ID)
	if err != nil {
		t.Fatalf("reload bob: %v", err)
	}
	if global.FirstName != "PinB" {
		t.Fatalf("global profile renamed to %q", global.FirstName)
	}
}

func TestContactsMutualFlags(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	addContactAs(t, d, alice, bob, "Bobby", "", "")
	addContactAs(t, d, bob, alice, "Alice", "", "")

	list := contactsOf(t, d, alice)
	if len(list.Contacts) != 1 || !list.Contacts[0].Mutual {
		t.Fatalf("alice contacts %#v", list.Contacts)
	}
	peer := userInUsers(t, list.Users, bob.ID)
	if !peer.Contact || !peer.MutualContact {
		t.Fatalf("flags contact=%v mutual=%v", peer.Contact, peer.MutualContact)
	}
	if peer.Phone != bob.Phone {
		t.Fatalf("phone %q, want %q", peer.Phone, bob.Phone)
	}
	saved := savedContactsOf(t, d, alice)
	if len(saved) != 1 || saved[0].Phone != bob.Phone {
		t.Fatalf("saved %#v", saved)
	}
}

func TestContactsAddContactErrors(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")

	_, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.ContactsAddContactRequest{
		ID:        &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash + 1},
		FirstName: "X",
	})
	requireRPCError(t, err, "USER_ID_INVALID")

	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.ContactsAddContactRequest{
		ID:        &tg.InputUser{UserID: 999999999, AccessHash: 1},
		FirstName: "X",
	})
	requireRPCError(t, err, "USER_ID_INVALID")

	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.ContactsAddContactRequest{
		ID:        &tg.InputUser{UserID: -5, AccessHash: 1},
		FirstName: "X",
	})
	requireRPCError(t, err, "USER_ID_INVALID")

	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.ContactsAddContactRequest{
		ID:        &tg.InputUserEmpty{},
		FirstName: "X",
	})
	requireRPCError(t, err, "USER_ID_INVALID")

	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.ContactsAddContactRequest{
		ID:        &tg.InputUserSelf{},
		FirstName: "Me",
	})
	requireRPCError(t, err, "CONTACT_ID_INVALID")

	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.ContactsAddContactRequest{
		ID: &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
	})
	requireRPCError(t, err, "CONTACT_NAME_EMPTY")

	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.ContactsAddContactRequest{
		ID:        &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		FirstName: strings.Repeat("a", maxContactNameChars+1),
	})
	requireRPCError(t, err, "BAD_REQUEST")
}

func TestContactsImportContacts(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")

	out := callRPCAs(t, d, testSession(alice.ID), &tg.ContactsImportContactsRequest{
		Contacts: []tg.InputPhoneContact{
			{ClientID: 7, Phone: bob.Phone, FirstName: "Bee"},
			{ClientID: 8, Phone: "+8619900000000", FirstName: "Ghost"},
			{ClientID: 9, Phone: "not-a-phone", FirstName: "Bad"},
		},
	})
	imported, ok := out.(*tg.ContactsImportedContacts)
	if !ok {
		t.Fatalf("importContacts returned %T", out)
	}
	if len(imported.Imported) != 1 || imported.Imported[0].UserID != bob.ID || imported.Imported[0].ClientID != 7 {
		t.Fatalf("imported %#v", imported.Imported)
	}
	peer := userInUsers(t, imported.Users, bob.ID)
	if !peer.Contact {
		t.Fatalf("imported peer lacks contact flag")
	}
	if peer.FirstName != "Bee" {
		t.Fatalf("importContacts response name %q", peer.FirstName)
	}

	list := contactsOf(t, d, alice)
	if len(list.Contacts) != 1 || list.Contacts[0].UserID != bob.ID {
		t.Fatalf("alice contacts %#v", list.Contacts)
	}
	if contact := userInUsers(t, list.Users, bob.ID); contact.FirstName != "Bee" {
		t.Fatalf("local name %q", contact.FirstName)
	}
	global, err := st.GetUserByID(context.Background(), bob.ID)
	if err != nil {
		t.Fatalf("reload bob: %v", err)
	}
	if global.FirstName != "PinB" {
		t.Fatalf("global profile renamed to %q", global.FirstName)
	}

	many := make([]tg.InputPhoneContact, 0, maxImportContacts+1)
	for i := 0; i < maxImportContacts+1; i++ {
		many = append(many, tg.InputPhoneContact{ClientID: int64(i), Phone: "+15550000000"})
	}
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.ContactsImportContactsRequest{Contacts: many})
	requireRPCError(t, err, "BAD_REQUEST")
}

func TestContactsDeleteContacts(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")
	addContactAs(t, d, alice, bob, "Bobby", "", "")

	out := callRPCAs(t, d, testSession(alice.ID), &tg.ContactsDeleteContactsRequest{
		ID: []tg.InputUserClass{&tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash}},
	})
	upd, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("deleteContacts returned %T", out)
	}
	peer := userInUsers(t, upd.Users, bob.ID)
	if peer.Contact {
		t.Fatalf("deleted peer still flagged contact")
	}
	if list := contactsOf(t, d, alice); len(list.Contacts) != 0 {
		t.Fatalf("contacts after delete %#v", list.Contacts)
	}
	if ids := contactIDsOf(t, d, alice); len(ids) != 0 {
		t.Fatalf("ids after delete %v", ids)
	}
	if saved := savedContactsOf(t, d, alice); len(saved) != 0 {
		t.Fatalf("saved after delete %#v", saved)
	}

	callRPCAs(t, d, testSession(alice.ID), &tg.ContactsDeleteContactsRequest{
		ID: []tg.InputUserClass{&tg.InputUser{UserID: carol.ID, AccessHash: carol.AccessHash}},
	})

	_, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.ContactsDeleteContactsRequest{
		ID: []tg.InputUserClass{&tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash + 1}},
	})
	requireRPCError(t, err, "USER_ID_INVALID")
}

func TestContactsUpdateContactNote(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")

	_, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.ContactsUpdateContactNoteRequest{
		ID:   &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		Note: tg.TextWithEntities{Text: "nope"},
	})
	requireRPCError(t, err, "CONTACT_ID_INVALID")

	addContactAs(t, d, alice, bob, "Bobby", "", "")
	out := callRPCAs(t, d, testSession(alice.ID), &tg.ContactsUpdateContactNoteRequest{
		ID:   &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		Note: tg.TextWithEntities{Text: "hello"},
	})
	if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("updateContactNote returned %T", out)
	}
	var note string
	if err := st.DB.QueryRowContext(ctx,
		`SELECT note FROM user_contacts WHERE owner_id=? AND contact_id=?`, alice.ID, bob.ID).Scan(&note); err != nil {
		t.Fatalf("read note: %v", err)
	}
	if note != "hello" {
		t.Fatalf("note %q", note)
	}

	fullOut := callRPCAs(t, d, testSession(alice.ID), &tg.UsersGetFullUserRequest{
		ID: &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
	})
	full, ok := fullOut.(*tg.UsersUserFull)
	if !ok {
		t.Fatalf("getFullUser returned %T", fullOut)
	}
	if got, ok := full.FullUser.GetNote(); !ok || got.Text != "hello" {
		t.Fatalf("userFull note = %#v found=%v", got, ok)
	}
	if peer := userInUsers(t, full.Users, bob.ID); peer.FirstName != "Bobby" {
		t.Fatalf("userFull remark name %q", peer.FirstName)
	}

	carol := newTestUser(t, st, "C")
	carolOut := callRPCAs(t, d, testSession(carol.ID), &tg.UsersGetFullUserRequest{
		ID: &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
	})
	carolFull, ok := carolOut.(*tg.UsersUserFull)
	if !ok {
		t.Fatalf("getFullUser returned %T", carolOut)
	}
	if _, ok := carolFull.FullUser.GetNote(); ok {
		t.Fatalf("carol sees alice note")
	}
	if peer := userInUsers(t, carolFull.Users, bob.ID); peer.FirstName != "PinB" {
		t.Fatalf("carol sees remark name %q", peer.FirstName)
	}

	callRPCAs(t, d, testSession(alice.ID), &tg.ContactsUpdateContactNoteRequest{
		ID:   &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		Note: tg.TextWithEntities{Text: ""},
	})
	if err := st.DB.QueryRowContext(ctx,
		`SELECT note FROM user_contacts WHERE owner_id=? AND contact_id=?`, alice.ID, bob.ID).Scan(&note); err != nil {
		t.Fatalf("read note: %v", err)
	}
	if note != "" {
		t.Fatalf("note not cleared: %q", note)
	}

	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.ContactsUpdateContactNoteRequest{
		ID:   &tg.InputUserSelf{},
		Note: tg.TextWithEntities{Text: "x"},
	})
	requireRPCError(t, err, "CONTACT_ID_INVALID")

	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.ContactsUpdateContactNoteRequest{
		ID:   &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		Note: tg.TextWithEntities{Text: strings.Repeat("n", maxContactNoteChars+1)},
	})
	requireRPCError(t, err, "BAD_REQUEST")

}

func TestContactsCrossUserDenied(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")
	addContactAs(t, d, alice, bob, "Bobby", "", "alice note")

	if list := contactsOf(t, d, carol); len(list.Contacts) != 0 || len(list.Users) != 0 {
		t.Fatalf("carol sees contacts %#v", list)
	}
	if ids := contactIDsOf(t, d, carol); len(ids) != 0 {
		t.Fatalf("carol sees ids %v", ids)
	}
	if saved := savedContactsOf(t, d, carol); len(saved) != 0 {
		t.Fatalf("carol sees saved %#v", saved)
	}

	callRPCAs(t, d, testSession(carol.ID), &tg.ContactsDeleteContactsRequest{
		ID: []tg.InputUserClass{&tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash}},
	})
	okContact, err := st.IsContact(ctx, alice.ID, bob.ID)
	if err != nil {
		t.Fatalf("is contact: %v", err)
	}
	if !okContact {
		t.Fatalf("carol deleted alice's contact row")
	}

	_, err = callRPCAsErr(t, d, testSession(carol.ID), &tg.ContactsUpdateContactNoteRequest{
		ID:   &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		Note: tg.TextWithEntities{Text: "hijack"},
	})
	requireRPCError(t, err, "CONTACT_ID_INVALID")
	var note string
	if err := st.DB.QueryRowContext(ctx,
		`SELECT note FROM user_contacts WHERE owner_id=? AND contact_id=?`, alice.ID, bob.ID).Scan(&note); err != nil {
		t.Fatalf("read alice note: %v", err)
	}
	if note != "alice note" {
		t.Fatalf("alice note changed to %q", note)
	}

	callRPCAs(t, d, testSession(carol.ID), &tg.ContactsImportContactsRequest{
		Contacts: []tg.InputPhoneContact{{ClientID: 1, Phone: bob.Phone, FirstName: "Stolen"}},
	})
	if ids := contactIDsOf(t, d, alice); len(ids) != 1 || ids[0] != bob.ID {
		t.Fatalf("alice contacts changed by carol import: %v", ids)
	}

	_, err = callRPCAsErr(t, d, testSession(carol.ID), &tg.ContactsAddContactRequest{
		ID:        &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash + 1},
		FirstName: "X",
	})
	requireRPCError(t, err, "USER_ID_INVALID")
}

func TestContactsRequireAuth(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	anon := &mtp.Session{}

	cases := []struct {
		name string
		req  layerx.Out
	}{
		{"getContacts", &tg.ContactsGetContactsRequest{}},
		{"getContactIDs", &tg.ContactsGetContactIDsRequest{}},
		{"addContact", &tg.ContactsAddContactRequest{ID: &tg.InputUser{UserID: 1, AccessHash: 1}, FirstName: "X"}},
		{"importContacts", &tg.ContactsImportContactsRequest{}},
		{"deleteContacts", &tg.ContactsDeleteContactsRequest{}},
		{"getSaved", &tg.ContactsGetSavedRequest{}},
		{"updateContactNote", &tg.ContactsUpdateContactNoteRequest{ID: &tg.InputUser{UserID: 1, AccessHash: 1}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := callRPCAsErr(t, d, anon, tc.req)
			requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")
		})
	}
}

func TestContactsPrivacyAllowContacts(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	ctx := context.Background()

	bob := newTestUser(t, st, "B")
	alice := newTestUser(t, st, "A")
	carol := newTestUser(t, st, "C")

	if _, err := st.DB.ExecContext(ctx,
		`UPDATE users SET profile_photo_id=12345, profile_photo_dc=2 WHERE id=?`, bob.ID); err != nil {
		t.Fatalf("set photo: %v", err)
	}
	setPrivacy(t, d, st, bob.ID, database.PrivacyKeyPhoneNumber, database.PrivacyAllowContacts)
	setPrivacy(t, d, st, bob.ID, database.PrivacyKeyStatusTimestamp, database.PrivacyAllowContacts)
	setPrivacy(t, d, st, bob.ID, database.PrivacyKeyProfilePhoto, database.PrivacyAllowContacts)
	addContactAs(t, d, bob, carol, "Carol", "", "")

	callRPCAs(t, d, testSession(bob.ID), &tg.AccountUpdateStatusRequest{Offline: false})
	d.invalidatePresence(bob.ID)

	lookup := func(viewer *database.User) *tg.User {
		out := callRPCAs(t, d, testSession(viewer.ID), &tg.UsersGetUsersRequest{
			ID: []tg.InputUserClass{&tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash}},
		})
		vec, ok := out.(userVector)
		if !ok || len(vec) == 0 {
			t.Fatalf("getUsers returned %#v", out)
		}
		u, ok := vec[0].(*tg.User)
		if !ok {
			t.Fatalf("getUsers user is %T", vec[0])
		}
		return u
	}

	seen := lookup(carol)
	if seen.Phone != bob.Phone {
		t.Fatalf("contact phone %q, want %q", seen.Phone, bob.Phone)
	}
	if _, ok := seen.Status.(*tg.UserStatusOnline); !ok {
		t.Fatalf("contact status %T, want online", seen.Status)
	}
	if seen.Photo == nil {
		t.Fatalf("contact photo hidden")
	}

	hidden := lookup(alice)
	if hidden.Phone != "" {
		t.Fatalf("stranger phone leaked: %q", hidden.Phone)
	}
	if _, ok := hidden.Status.(*tg.UserStatusOnline); ok {
		t.Fatalf("stranger sees online status")
	}
	if hidden.Photo != nil {
		t.Fatalf("stranger sees photo")
	}

	setPrivacy(t, d, st, bob.ID, database.PrivacyKeyPhoneNumber, database.PrivacyDisallowContacts)
	if again := lookup(carol); again.Phone != "" {
		t.Fatalf("disallow_contacts ignored, phone %q", again.Phone)
	}
}

func userForViewer(t *testing.T, d *Dispatcher, viewer, target *database.User) *tg.User {
	t.Helper()
	out := callRPCAs(t, d, testSession(viewer.ID), &tg.UsersGetUsersRequest{
		ID: []tg.InputUserClass{&tg.InputUser{UserID: target.ID, AccessHash: target.AccessHash}},
	})
	vec, ok := out.(userVector)
	if !ok || len(vec) == 0 {
		t.Fatalf("getUsers returned %#v", out)
	}
	u, ok := vec[0].(*tg.User)
	if !ok {
		t.Fatalf("getUsers user is %T", vec[0])
	}
	return u
}

func TestContactsAddContactPhonePrivacyException(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	ctx := context.Background()

	bob := newTestUser(t, st, "B")
	alice := newTestUser(t, st, "A")
	carol := newTestUser(t, st, "C")
	setPrivacy(t, d, st, bob.ID, database.PrivacyKeyPhoneNumber, database.PrivacyDisallowAll)
	setPrivacy(t, d, st, alice.ID, database.PrivacyKeyPhoneNumber, database.PrivacyDisallowAll)
	setPrivacy(t, d, st, carol.ID, database.PrivacyKeyPhoneNumber, database.PrivacyDisallowAll)

	addContactAs(t, d, alice, bob, "Bobby", "", "")
	if got := userForViewer(t, d, bob, alice); got.Phone != "" {
		t.Fatalf("alice phone leaked without exception: %q", got.Phone)
	}
	if got := userForViewer(t, d, alice, bob); got.Phone != "" {
		t.Fatalf("bob phone leaked without exception: %q", got.Phone)
	}

	callRPCAs(t, d, testSession(carol.ID), &tg.ContactsAddContactRequest{
		ID:                       &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		FirstName:                "Bobby",
		AddPhonePrivacyException: true,
	})
	if got := userForViewer(t, d, bob, carol); got.Phone != carol.Phone {
		t.Fatalf("exception phone %q, want %q", got.Phone, carol.Phone)
	}

	countHits := func() int {
		rules, err := st.GetPrivacyRules(ctx, carol.ID, database.PrivacyKeyPhoneNumber)
		if err != nil {
			t.Fatalf("get rules: %v", err)
		}
		hits := 0
		for _, r := range rules {
			if r.Kind != database.PrivacyAllowUsers {
				continue
			}
			for _, uid := range r.UserIDs {
				if uid == bob.ID {
					hits++
				}
			}
		}
		return hits
	}
	if hits := countHits(); hits != 1 {
		t.Fatalf("allow_users hits=%d", hits)
	}

	callRPCAs(t, d, testSession(carol.ID), &tg.ContactsAddContactRequest{
		ID:                       &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		FirstName:                "Bobby",
		AddPhonePrivacyException: true,
	})
	if hits := countHits(); hits != 1 {
		t.Fatalf("duplicate exception, hits=%d", hits)
	}
}

func TestContactsPhotoPrivacyOnAdd(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	ctx := context.Background()

	bob := newTestUser(t, st, "B")
	alice := newTestUser(t, st, "A")
	if _, err := st.DB.ExecContext(ctx,
		`UPDATE users SET profile_photo_id=999, profile_photo_dc=2 WHERE id=?`, bob.ID); err != nil {
		t.Fatalf("set photo: %v", err)
	}
	setPrivacy(t, d, st, bob.ID, database.PrivacyKeyProfilePhoto, database.PrivacyDisallowAll)

	out := addContactAs(t, d, alice, bob, "Bobby", "", "")
	upd, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("addContact returned %T", out)
	}
	if peer := userInUsers(t, upd.Users, bob.ID); peer.Photo != nil {
		t.Fatalf("addContact leaked hidden photo")
	}
	if list := contactsOf(t, d, alice); len(list.Users) == 1 {
		if peer := userInUsers(t, list.Users, bob.ID); peer.Photo != nil {
			t.Fatalf("getContacts leaked hidden photo")
		}
	}

	setPrivacy(t, d, st, bob.ID, database.PrivacyKeyProfilePhoto, database.PrivacyAllowAll)
	if peer := userForViewer(t, d, alice, bob); peer.Photo == nil {
		t.Fatalf("allowed photo missing")
	}
}

func TestUserEncodingRespectsPhotoPrivacy(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	if _, err := st.DB.ExecContext(ctx,
		`UPDATE users SET profile_photo_id=777, profile_photo_dc=2 WHERE id=?`, bob.ID); err != nil {
		t.Fatalf("set photo: %v", err)
	}
	if _, err := st.SendMessage(ctx, alice.ID, bob.ID, "hi", int(time.Now().Unix())); err != nil {
		t.Fatalf("send message: %v", err)
	}
	dialogs := func() *tg.MessagesDialogs {
		out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetDialogsRequest{
			OffsetPeer: &tg.InputPeerEmpty{}, Limit: 20,
		})
		m, ok := out.(*tg.MessagesDialogs)
		if !ok {
			t.Fatalf("getDialogs returned %T", out)
		}
		return m
	}

	setPrivacy(t, d, st, bob.ID, database.PrivacyKeyProfilePhoto, database.PrivacyDisallowAll)
	d.invalidatePrivacy(bob.ID)
	if peer := userInUsers(t, dialogs().Users, bob.ID); peer.Photo != nil {
		t.Fatalf("getDialogs leaked hidden photo")
	}

	setPrivacy(t, d, st, bob.ID, database.PrivacyKeyProfilePhoto, database.PrivacyAllowAll)
	d.invalidatePrivacy(bob.ID)
	if peer := userInUsers(t, dialogs().Users, bob.ID); peer.Photo == nil {
		t.Fatalf("allowed photo missing")
	}
}

// tests
func TestGetDialogsUsesContactAlias(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "DlgA")
	bob := newTestUser(t, st, "DlgB")
	ctx := context.Background()

	if _, err := st.SendMessage(ctx, alice.ID, bob.ID, "hi", int(time.Now().Unix())); err != nil {
		t.Fatalf("send message: %v", err)
	}
	addContactAs(t, d, alice, bob, "Bobby", "", "")

	dialogs, ok := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetDialogsRequest{
		OffsetPeer: &tg.InputPeerEmpty{}, Limit: 20,
	}).(*tg.MessagesDialogs)
	if !ok {
		t.Fatalf("getDialogs returned non-dialogs")
	}
	if peer := userInUsers(t, dialogs.Users, bob.ID); peer.FirstName != "Bobby" {
		t.Fatalf("getDialogs name %q, want contact alias Bobby", peer.FirstName)
	}

	hist, ok := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetHistoryRequest{
		Peer: inputPeerOf(bob), Limit: 10,
	}).(*tg.MessagesMessagesSlice)
	if !ok {
		t.Fatalf("getHistory returned non-slice")
	}
	if peer := userInUsers(t, hist.Users, bob.ID); peer.FirstName != "Bobby" {
		t.Fatalf("getHistory name %q, want contact alias Bobby", peer.FirstName)
	}

	bobDialogs, ok := callRPCAs(t, d, testSession(bob.ID), &tg.MessagesGetDialogsRequest{
		OffsetPeer: &tg.InputPeerEmpty{}, Limit: 20,
	}).(*tg.MessagesDialogs)
	if !ok {
		t.Fatalf("getDialogs returned non-dialogs")
	}
	if peer := userInUsers(t, bobDialogs.Users, bob.ID); peer.FirstName != "PinDlgB" {
		t.Fatalf("bob sees own name %q, want real name", peer.FirstName)
	}
}
