package rpc

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

func TestImportContactsRespectsAddedByPhone(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	alice := newTestUser(t, st, "ImpA")
	time.Sleep(time.Millisecond)
	bob := newTestUser(t, st, "ImpB")
	d := newContactsDispatcher(t, st)
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_privacy WHERE user_id IN (?,?)`, alice.ID, bob.ID)
	})

	if err := st.SetPrivacyRules(ctx, bob.ID, database.PrivacyKeyAddedByPhone, []database.PrivacyRule{
		{Kind: database.PrivacyDisallowAll},
	}); err != nil {
		t.Fatalf("set privacy: %v", err)
	}
	d.invalidatePrivacy(bob.ID)

	out := callRPCAs(t, d, testSession(alice.ID), &tg.ContactsImportContactsRequest{
		Contacts: []tg.InputPhoneContact{{ClientID: 1, Phone: bob.Phone, FirstName: "Bob"}},
	})
	imported, ok := out.(*tg.ContactsImportedContacts)
	if !ok {
		t.Fatalf("importContacts returned %T", out)
	}
	if len(imported.Imported) != 0 || len(imported.Users) != 0 {
		t.Fatalf("privacy-hidden user leaked: %#v", imported)
	}
	if isContact, err := st.IsContact(ctx, alice.ID, bob.ID); err != nil || isContact {
		t.Fatalf("contact must not be created: %v %v", isContact, err)
	}

	if err := st.SetPrivacyRules(ctx, bob.ID, database.PrivacyKeyAddedByPhone, []database.PrivacyRule{
		{Kind: database.PrivacyAllowAll},
	}); err != nil {
		t.Fatalf("allow privacy: %v", err)
	}
	d.invalidatePrivacy(bob.ID)
	out = callRPCAs(t, d, testSession(alice.ID), &tg.ContactsImportContactsRequest{
		Contacts: []tg.InputPhoneContact{{ClientID: 2, Phone: bob.Phone, FirstName: "Bob"}},
	})
	imported, ok = out.(*tg.ContactsImportedContacts)
	if !ok || len(imported.Imported) != 1 {
		t.Fatalf("allowed import: %#v", out)
	}
	if isContact, err := st.IsContact(ctx, alice.ID, bob.ID); err != nil || !isContact {
		t.Fatalf("contact not created: %v %v", isContact, err)
	}
}

func TestSearchByNameRequiresContact(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	alice := newTestUser(t, st, "SearchA")
	time.Sleep(time.Millisecond)
	bob := newTestUser(t, st, "SearchB")
	d := newContactsDispatcher(t, st)
	if _, err := st.SetUsername(ctx, bob.ID, "bobsearch"); err != nil {
		t.Fatalf("set username: %v", err)
	}

	found := searchAs(t, d, alice, "bobsearch")
	if len(found) != 1 || found[0] != bob.ID {
		t.Fatalf("exact username search: %v", found)
	}

	byName := searchAs(t, d, alice, "PinSearchB")
	if len(byName) != 0 {
		t.Fatalf("name search must not reach non-contacts: %v", byName)
	}

	if err := st.UpsertContact(ctx, alice.ID, bob.ID, "", "", int(time.Now().Unix())); err != nil {
		t.Fatalf("add contact: %v", err)
	}
	d.invalidateContacts(alice.ID, bob.ID)
	byName = searchAs(t, d, alice, "PinSearchB")
	if len(byName) != 1 || byName[0] != bob.ID {
		t.Fatalf("contact name search: %v", byName)
	}
}

func searchAs(t *testing.T, d *Dispatcher, viewer *database.User, query string) []int64 {
	t.Helper()
	out := callRPCAs(t, d, testSession(viewer.ID), &tg.ContactsSearchRequest{Q: query, Limit: 20})
	found, ok := out.(*tg.ContactsFound)
	if !ok {
		t.Fatalf("contacts.search returned %T", out)
	}
	ids := make([]int64, 0, len(found.Results))
	for _, peer := range found.Results {
		if user, ok := peer.(*tg.PeerUser); ok {
			ids = append(ids, user.UserID)
		}
	}
	return ids
}

func testAuthSession(t *testing.T, st *database.Store, mgr *mtp.SessionManager, userID int64, fill byte) (*mtp.Session, string) {
	t.Helper()
	key := bytes.Repeat([]byte{fill}, 256)
	_, hexID := mtp.AuthKeyIDFromKey(key)
	if hexID == "" {
		t.Fatal("derive auth key id")
	}
	sess := mgr.RegisterRawAuthKeyWithSalt(hexID, key, 0)
	if sess == nil {
		t.Fatal("register raw auth key")
	}
	sess.SetUserID(userID)
	if err := st.SaveAuthKey(context.Background(), hexID, key, userID, mtp.AuthKeyTypePerm, 0, 0, 0); err != nil {
		t.Fatalf("save auth key: %v", err)
	}
	return sess, hexID
}

func TestAuthLogOut(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	d := newContactsDispatcher(t, st)
	mgr := mtp.NewSessionManager()
	d.SetSessions(mgr)
	alice := newTestUser(t, st, "LogA")
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_keys WHERE user_id=?`, alice.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM temp_key_bindings WHERE perm_auth_key_id NOT IN (SELECT auth_key_id FROM auth_keys)`)
	})

	sess, keyHex := testAuthSession(t, st, mgr, alice.ID, 7)
	out, err := callRPCAsErr(t, d, sess, &tg.AuthLogOutRequest{})
	if err != nil {
		t.Fatalf("auth.logOut: %v", err)
	}
	if _, ok := out.(*tg.AuthLoggedOut); !ok {
		t.Fatalf("auth.logOut returned %T", out)
	}
	var count int
	if err := st.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM auth_keys WHERE auth_key_id=?`, keyHex).Scan(&count); err != nil {
		t.Fatalf("count keys: %v", err)
	}
	if count != 0 {
		t.Fatal("auth key row survived logout")
	}
	if mgr.HasAuthKey(sess.AuthKeyIDBytes()) {
		t.Fatal("session survived logout")
	}
}

func TestAuthLogOutKillsBoundTempKeys(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	d := newContactsDispatcher(t, st)
	mgr := mtp.NewSessionManager()
	d.SetSessions(mgr)
	alice := newTestUser(t, st, "LogTemp")
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_keys WHERE user_id=?`, alice.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM temp_key_bindings WHERE perm_auth_key_id NOT IN (SELECT auth_key_id FROM auth_keys)`)
	})

	permSess, permHex := testAuthSession(t, st, mgr, alice.ID, 14)
	tmpSess, tmpHex := testAuthSession(t, st, mgr, alice.ID, 15)
	d.bindTempKey(ctx, tmpHex, permHex, 0)

	if _, err := callRPCAsErr(t, d, tmpSess, &tg.AuthLogOutRequest{}); err != nil {
		t.Fatalf("auth.logOut from temp: %v", err)
	}
	for _, hex := range []string{permHex, tmpHex} {
		var count int
		if err := st.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM auth_keys WHERE auth_key_id=?`, hex).Scan(&count); err != nil {
			t.Fatalf("count %s: %v", hex, err)
		}
		if count != 0 {
			t.Fatalf("key %s survived logout", hex)
		}
	}
	if mgr.HasAuthKey(permSess.AuthKeyIDBytes()) || mgr.HasAuthKey(tmpSess.AuthKeyIDBytes()) {
		t.Fatal("bound session survived logout")
	}
}

func TestAuthResetAuthorizations(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	d := newContactsDispatcher(t, st)
	mgr := mtp.NewSessionManager()
	d.SetSessions(mgr)
	alice := newTestUser(t, st, "ResetA")
	time.Sleep(time.Millisecond)
	bob := newTestUser(t, st, "ResetB")
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_keys WHERE user_id IN (?,?)`, alice.ID, bob.ID)
	})

	aliceSess, _ := testAuthSession(t, st, mgr, alice.ID, 8)
	testAuthSession(t, st, mgr, alice.ID, 9)
	bobSess, bobHex := testAuthSession(t, st, mgr, bob.ID, 10)

	out, err := callRPCAsErr(t, d, aliceSess, &tg.AuthResetAuthorizationsRequest{})
	if err != nil {
		t.Fatalf("auth.resetAuthorizations: %v", err)
	}
	if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("reset returned %T", out)
	}
	var aliceKeys int
	if err := st.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM auth_keys WHERE user_id=?`, alice.ID).Scan(&aliceKeys); err != nil {
		t.Fatalf("count alice keys: %v", err)
	}
	if aliceKeys != 1 {
		t.Fatalf("reset must keep only the calling key, got %d", aliceKeys)
	}
	var bobKeys int
	if err := st.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM auth_keys WHERE auth_key_id=?`, bobHex).Scan(&bobKeys); err != nil {
		t.Fatalf("count bob keys: %v", err)
	}
	if bobKeys != 1 {
		t.Fatal("reset must not touch other users")
	}
	if !mgr.HasAuthKey(bobSess.AuthKeyIDBytes()) {
		t.Fatal("bob session must survive")
	}
	if !mgr.HasAuthKey(aliceSess.AuthKeyIDBytes()) {
		t.Fatal("calling session must survive reset")
	}
	for _, s := range mgr.AllSessions() {
		if s.UserID() == alice.ID && !bytes.Equal(s.AuthKeyIDBytes(), aliceSess.AuthKeyIDBytes()) {
			t.Fatal("other alice session survived reset")
		}
	}
}

func TestSearchUsernameIsCaseInsensitive(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	alice := newTestUser(t, st, "CaseA")
	time.Sleep(time.Millisecond)
	bob := newTestUser(t, st, "CaseB")
	d := newContactsDispatcher(t, st)
	if _, err := st.SetUsername(ctx, bob.ID, "CaseBob"); err != nil {
		t.Fatalf("set username: %v", err)
	}
	found := searchAs(t, d, alice, strings.ToLower("CaseBob"))
	if len(found) != 1 || found[0] != bob.ID {
		t.Fatalf("case-insensitive username search: %v", found)
	}
}
