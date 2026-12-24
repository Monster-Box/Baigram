package rpc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"
	"unicode/utf16"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

func boldFragments(t *testing.T, text string, ents []tg.MessageEntityClass) []string {
	t.Helper()
	units := utf16.Encode([]rune(text))
	out := make([]string, 0, len(ents))
	for _, e := range ents {
		b, ok := e.(*tg.MessageEntityBold)
		if !ok {
			t.Fatalf("entity %T, want *tg.MessageEntityBold", e)
		}
		if b.Offset < 0 || b.Length <= 0 || b.Offset+b.Length > len(units) {
			t.Fatalf("bold entity range %d+%d out of %d", b.Offset, b.Length, len(units))
		}
		out = append(out, string(utf16.Decode(units[b.Offset:b.Offset+b.Length])))
	}
	return out
}

func TestAuthSendCodeNotifiesExistingDevice(t *testing.T) {
	st := openTestStore(t)
	d := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.SetStore(st)
	d.SetAPIValidator(nil, func(int32, string) bool { return true })
	SetConfigOverride("127.0.0.1", 9442, true)
	ctx := context.Background()

	u := newTestUser(t, st, "CodeA")
	oldSess := newAuthTestSession(t)
	oldKey := normalizeKeyHex(oldSess.AuthKey.AuthKeyIDHex())
	seedAuthorization(t, st, u.ID, oldKey, "Old Device", 0, false)

	var pushedUser int64
	var pushedText string
	d.SetPusher(func(userID int64, obj bin.Object) int {
		pushedUser = userID
		if upd, ok := obj.(*tg.Updates); ok {
			for _, item := range upd.Updates {
				if nm, ok := item.(*tg.UpdateNewMessage); ok {
					if m, ok := nm.Message.(*tg.Message); ok {
						pushedText = m.Message
					}
				}
			}
		}
		return 1
	})

	t.Cleanup(func() {
		phone, _ := normalizePhone(u.Phone)
		_ = st.Redis.Del(ctx, "auth:sendcode:phone:"+phone, "auth:sendcode:ip:unknown", "auth:sendcode:global").Err()
	})

	out := callAuthRPC(t, d, &tg.AuthSendCodeRequest{
		PhoneNumber: u.Phone, APIID: 2040, APIHash: "test",
	})
	sent, ok := out.(*tg.AuthSentCode)
	if !ok {
		t.Fatalf("sendCode returned %T", out)
	}
	if _, ok := sent.Type.(*tg.AuthSentCodeTypeApp); !ok {
		t.Fatalf("sent code type = %T, want AuthSentCodeTypeApp", sent.Type)
	}

	history, err := st.GetHistoryPage(ctx, u.ID, OfficialUserID, 0, 0, 0, 10)
	if err != nil {
		t.Fatalf("history: %v", err)
	}
	if len(history) != 1 {
		t.Fatalf("history len = %d, want 1", len(history))
	}
	msg := history[0]
	if msg.FromID != OfficialUserID || msg.ToID != u.ID {
		t.Fatalf("message participants = %d -> %d", msg.FromID, msg.ToID)
	}
	wantText := "Login code: 22222. Do not give this code to anyone, even if they say they are from Telegram!\n\n" +
		"❗️This code can be used to log in to your Telegram account. We never ask it for anything else.\n\n" +
		"If you didn't request this code by trying to log in on another device, simply ignore this message."
	if msg.Text != wantText {
		t.Fatalf("login code text mismatch:\n got: %q\nwant: %q", msg.Text, wantText)
	}
	bold := boldFragments(t, msg.Text, decodeMessageEntities(msg.Entities))
	if len(bold) != 2 || bold[0] != "Login code:" || bold[1] != "not" {
		t.Fatalf("bold fragments = %v, want [Login code: not]", bold)
	}
	if pushedUser != u.ID || pushedText != wantText {
		t.Fatalf("push user=%d text=%q", pushedUser, pushedText)
	}
}

// The NewLogin notice about a key must never become visible to that key, even
// after the authorization is confirmed and is older than the confirm window,
// and for any later session that logs in with the same key.
func TestNewLoginNoticeStaysHiddenFromOwnKeyForever(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	d.SetGeoResolver(staticGeoResolver{country: "United States", region: "Los Angeles"})
	ctx := context.Background()

	u := newTestUser(t, st, "LoginF")
	oldSess := newAuthTestSession(t)
	oldSess.SetUserID(u.ID)
	oldKey := normalizeKeyHex(oldSess.AuthKey.AuthKeyIDHex())
	seedAuthorization(t, st, u.ID, oldKey, "Old Device", 0, false)

	oldPts, _, _, err := st.GetUserState(ctx, u.ID)
	if err != nil {
		t.Fatalf("user state: %v", err)
	}
	code, hash, err := st.SaveCode(ctx, u.Phone, true)
	if err != nil {
		t.Fatalf("save code: %v", err)
	}
	newSess := newAuthTestSession(t)
	if _, ok := callRPCAs(t, d, newSess, &tg.AuthSignInRequest{
		PhoneNumber: u.Phone, PhoneCodeHash: hash, PhoneCode: code,
	}).(*tg.AuthAuthorization); !ok {
		t.Fatal("signIn failed")
	}
	newKey := normalizeKeyHex(newSess.AuthKey.AuthKeyIDHex())

	row, found, err := st.AuthorizationByKey(ctx, newKey)
	if err != nil || !found {
		t.Fatalf("new authorization: found=%v err=%v", found, err)
	}
	if !row.Unconfirmed {
		t.Fatal("new authorization should start unconfirmed")
	}

	// Confirm from the old device, then let the 24h window pass (auto-confirm).
	if _, err := callRPCAsErr(t, d, oldSess, &tg.AccountChangeAuthorizationSettingsRequest{
		Hash: row.Hash, Confirmed: true,
	}); err != nil {
		t.Fatalf("confirm new authorization: %v", err)
	}
	if _, err := st.DB.ExecContext(ctx,
		`UPDATE authorizations SET created_at = NOW() - INTERVAL 25 HOUR WHERE auth_key_id IN (?,?)`,
		newKey, oldKey); err != nil {
		t.Fatalf("backdate authorizations: %v", err)
	}
	if _, err := st.ConfirmStaleAuthorizations(ctx, time.Now().Add(-24*time.Hour)); err != nil {
		t.Fatalf("auto confirm sweep: %v", err)
	}
	row, _, err = st.AuthorizationByKey(ctx, newKey)
	if err != nil {
		t.Fatalf("reload new authorization: %v", err)
	}
	if row.Unconfirmed {
		t.Fatal("new authorization still unconfirmed after confirm")
	}

	// A later session that logs in (reconnects) with the same key.
	id, keyHex := mtp.AuthKeyIDFromKey(newSess.AuthKey.AuthKey)
	if keyHex == "" {
		t.Fatal("derive auth key id")
	}
	info := mtp.NewAuthKeyInfoWithSalt(id, newSess.AuthKey.AuthKey, mtp.AuthKeyTypePerm, 1)
	if info == nil {
		t.Fatal("auth key info")
	}
	reSess := mtp.NewSession(info)
	reSess.SetUserID(u.ID)
	reSess.SetIdentityKeyHex(newKey)

	officialPeer := peerOf(&database.User{ID: OfficialUserID, AccessHash: officialUserAccessHash(t, st)})
	assertHidden := func(label string, sess *mtp.Session) {
		t.Helper()
		out, ok := callRPCAs(t, d, sess, &tg.MessagesGetHistoryRequest{Peer: officialPeer, Limit: 10}).(*tg.MessagesMessagesSlice)
		if !ok || len(out.Messages) != 0 {
			t.Fatalf("%s getHistory = %#v, want 0 messages", label, out)
		}
		diff, ok := callRPCAs(t, d, sess, &tg.UpdatesGetDifferenceRequest{Pts: oldPts}).(*tg.UpdatesDifference)
		if !ok {
			t.Fatalf("%s getDifference failed", label)
		}
		if len(diff.NewMessages) != 0 {
			t.Fatalf("%s difference NewMessages = %d, want 0", label, len(diff.NewMessages))
		}
		ctxKey := database.WithMessageAuthKey(ctx, newKey)
		if got, err := st.GetHistoryPage(ctxKey, u.ID, OfficialUserID, 0, 0, 0, 10); err != nil || len(got) != 0 {
			t.Fatalf("%s store history = %d msgs, err=%v; want 0", label, len(got), err)
		}
		if got, err := st.GetDialogsPageFiltered(ctxKey, u.ID, database.DialogListFilter{FolderID: database.FolderMain, Limit: 20}); err != nil || len(got) != 0 {
			t.Fatalf("%s store dialogs = %d, err=%v; want 0", label, len(got), err)
		}
	}
	assertHidden("confirmed new device", newSess)
	assertHidden("later session with same key", reSess)

	// The old device still sees the notice.
	if out, ok := callRPCAs(t, d, oldSess, &tg.MessagesGetHistoryRequest{Peer: officialPeer, Limit: 10}).(*tg.MessagesMessagesSlice); !ok || len(out.Messages) != 1 {
		t.Fatalf("old device getHistory = %#v, want 1 message", out)
	}
}

// A NewLogin notice is visible only to devices already authorized before that
// login: the login device itself and any device that logs in later never see
// it, even after they are confirmed and past the 24h window.
func TestNewLoginNoticeVisibleOnlyToPreExistingDevices(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	ctx := context.Background()

	u := newTestUser(t, st, "LoginT")
	oldSess := newAuthTestSession(t)
	oldSess.SetUserID(u.ID)
	oldKey := normalizeKeyHex(oldSess.AuthKey.AuthKeyIDHex())
	seedAuthorization(t, st, u.ID, oldKey, "Old Device", 1, false)

	signIn := func(label string) (*mtp.Session, string) {
		t.Helper()
		code, hash, err := st.SaveCode(ctx, u.Phone, true)
		if err != nil {
			t.Fatalf("%s save code: %v", label, err)
		}
		sess := newAuthTestSession(t)
		sess.SetLastIP("8.8.8.8")
		if _, ok := callRPCAs(t, d, sess, &tg.AuthSignInRequest{
			PhoneNumber: u.Phone, PhoneCodeHash: hash, PhoneCode: code,
		}).(*tg.AuthAuthorization); !ok {
			t.Fatalf("%s signIn failed", label)
		}
		return sess, normalizeKeyHex(sess.AuthKey.AuthKeyIDHex())
	}

	// Device A logs in first: its notice is restricted to devices that existed before A (old device).
	basePts, _, _, err := st.GetUserState(ctx, u.ID)
	if err != nil {
		t.Fatalf("user state: %v", err)
	}
	aSess, aKey := signIn("device A")
	// Device B logs in later: it must not see A's notice, and its own notice goes to old + A.
	bSess, bKey := signIn("device B")
	historyLen := func(label, key string) int {
		t.Helper()
		got, err := st.GetHistoryPage(database.WithMessageAuthKey(ctx, key), u.ID, OfficialUserID, 0, 0, 0, 10)
		if err != nil {
			t.Fatalf("%s history: %v", label, err)
		}
		return len(got)
	}
	if n := historyLen("old", oldKey); n != 2 {
		t.Fatalf("old device sees %d notices, want 2", n)
	}
	if n := historyLen("A", aKey); n != 1 {
		t.Fatalf("device A sees %d notices, want 1 (only its own login's notice)", n)
	}
	if n := historyLen("B", bKey); n != 0 {
		t.Fatalf("device B sees %d notices, want 0", n)
	}

	// Confirm B and let the 24h window pass: B's view must not change.
	bRow, found, err := st.AuthorizationByKey(ctx, bKey)
	if err != nil || !found {
		t.Fatalf("b authorization: found=%v err=%v", found, err)
	}
	if _, err := callRPCAsErr(t, d, oldSess, &tg.AccountChangeAuthorizationSettingsRequest{
		Hash: bRow.Hash, Confirmed: true,
	}); err != nil {
		t.Fatalf("confirm B: %v", err)
	}
	if _, err := st.DB.ExecContext(ctx,
		`UPDATE authorizations SET created_at = NOW() - INTERVAL 25 HOUR WHERE auth_key_id IN (?,?,?)`,
		aKey, bKey, oldKey); err != nil {
		t.Fatalf("backdate authorizations: %v", err)
	}
	if _, err := st.ConfirmStaleAuthorizations(ctx, time.Now().Add(-24*time.Hour)); err != nil {
		t.Fatalf("auto confirm sweep: %v", err)
	}
	if n := historyLen("B after confirm", bKey); n != 0 {
		t.Fatalf("device B sees %d notices after confirm + window, want 0", n)
	}
	if n := historyLen("A after confirm", aKey); n != 1 {
		t.Fatalf("device A sees %d notices after confirm + window, want 1", n)
	}

	// RPC surface agrees: B's getHistory and getDifference have nothing about the notices.
	officialPeer := peerOf(&database.User{ID: OfficialUserID, AccessHash: officialUserAccessHash(t, st)})
	if out, ok := callRPCAs(t, d, bSess, &tg.MessagesGetHistoryRequest{Peer: officialPeer, Limit: 10}).(*tg.MessagesMessagesSlice); !ok || len(out.Messages) != 0 {
		t.Fatalf("device B getHistory = %#v, want 0 messages", out)
	}
	if diff, ok := callRPCAs(t, d, bSess, &tg.UpdatesGetDifferenceRequest{Pts: basePts}).(*tg.UpdatesDifference); !ok || len(diff.NewMessages) != 0 {
		t.Fatalf("device B difference = %#v, want no new messages", diff)
	}
	// A sees B's login notice but not its own.
	if diff, ok := callRPCAs(t, d, aSess, &tg.UpdatesGetDifferenceRequest{Pts: basePts}).(*tg.UpdatesDifference); !ok || len(diff.NewMessages) != 1 {
		t.Fatalf("device A difference NewMessages = %#v, want 1", diff)
	}
	if out, ok := callRPCAs(t, d, aSess, &tg.MessagesGetHistoryRequest{Peer: officialPeer, Limit: 10}).(*tg.MessagesMessagesSlice); !ok || len(out.Messages) != 1 {
		t.Fatalf("device A getHistory = %#v, want 1 message", out)
	}
}

func TestSendOfficialMessageEmptyVisibleListStoresNothing(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	ctx := context.Background()
	u := newTestUser(t, st, "OffE")

	msg, _, err := d.sendOfficialMessage(ctx, st, u.ID, "secret", nil, []string{})
	if err != nil || msg != nil {
		t.Fatalf("sendOfficialMessage with empty visible list = (%v, %v), want (nil, nil)", msg, err)
	}
	history, err := st.GetHistoryPage(ctx, u.ID, OfficialUserID, 0, 0, 0, 10)
	if err != nil {
		t.Fatalf("history: %v", err)
	}
	if len(history) != 0 {
		t.Fatalf("history len = %d, want 0 (empty visible list must not store a public message)", len(history))
	}
}

func TestLoginSendsNewLoginNoticeHiddenFromNewDevice(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	d.SetGeoResolver(staticGeoResolver{country: "United States", region: "Los Angeles"})
	ctx := context.Background()

	u := newTestUser(t, st, "LoginA")
	username := fmt.Sprintf("login%d", randomPhoneSuffix(t))
	updated, err := st.SetUsername(ctx, u.ID, username)
	if err != nil {
		t.Fatalf("set username: %v", err)
	}
	u = updated

	oldSess := newAuthTestSession(t)
	oldSess.SetUserID(u.ID)
	oldKey := normalizeKeyHex(oldSess.AuthKey.AuthKeyIDHex())
	seedAuthorization(t, st, u.ID, oldKey, "Old Device", 0, false)

	var pushedKeys []string
	var pushedText string
	d.SetKeyPusher(func(userID int64, keys []string, obj bin.Object) int {
		pushedKeys = append([]string(nil), keys...)
		if upd, ok := obj.(*tg.Updates); ok {
			for _, item := range upd.Updates {
				if nm, ok := item.(*tg.UpdateNewMessage); ok {
					if m, ok := nm.Message.(*tg.Message); ok {
						pushedText = m.Message
					}
				}
			}
		}
		return 1
	})

	oldPts, _, _, err := st.GetUserState(ctx, u.ID)
	if err != nil {
		t.Fatalf("user state: %v", err)
	}
	code, hash, err := st.SaveCode(ctx, u.Phone, true)
	if err != nil {
		t.Fatalf("save code: %v", err)
	}
	newSess := newAuthTestSession(t)
	newSess.SetDeviceInfo(mtp.DeviceInfo{
		APID: 2040, DeviceModel: "X99-BD3", SystemVersion: "Windows 11 x64", AppVersion: "7.4.3 x64",
	})
	newSess.SetLastIP("8.8.8.8")

	out := callRPCAs(t, d, newSess, &tg.AuthSignInRequest{
		PhoneNumber: u.Phone, PhoneCodeHash: hash, PhoneCode: code,
	})
	if _, ok := out.(*tg.AuthAuthorization); !ok {
		t.Fatalf("signIn returned %T", out)
	}
	newKey := normalizeKeyHex(newSess.AuthKey.AuthKeyIDHex())

	if len(pushedKeys) != 1 || pushedKeys[0] != oldKey {
		t.Fatalf("notice pushed keys = %v, want [%s]", pushedKeys, oldKey)
	}
	for _, k := range pushedKeys {
		if k == newKey {
			t.Fatalf("notice pushed to new device key %s", newKey)
		}
	}

	history, err := st.GetHistoryPage(ctx, u.ID, OfficialUserID, 0, 0, 0, 10)
	if err != nil {
		t.Fatalf("history: %v", err)
	}
	if len(history) != 1 {
		t.Fatalf("history len = %d, want 1", len(history))
	}
	msg := history[0]
	if msg.FromID != OfficialUserID {
		t.Fatalf("notice from_id = %d, want %d", msg.FromID, OfficialUserID)
	}
	if pushedText != msg.Text {
		t.Fatalf("pushed text != stored text")
	}
	prefix := "New login. Dear " + username + ", we detected a login into your account from a new device on "
	if !strings.HasPrefix(msg.Text, prefix) {
		t.Fatalf("notice text prefix mismatch: %q", msg.Text)
	}
	if !strings.Contains(msg.Text, "\n\nDevice: Telegram Desktop, 7.4.3 x64, X99-BD3, Windows 11 x64\nLocation: Los Angeles, United States\n\n") {
		t.Fatalf("notice device/location mismatch: %q", msg.Text)
	}
	if !strings.Contains(msg.Text, "Settings > Devices (or Privacy & Security > Active Sessions).") {
		t.Fatalf("notice settings text mismatch: %q", msg.Text)
	}
	bold := boldFragments(t, msg.Text, decodeMessageEntities(msg.Entities))
	wantBold := []string{"New login.", "Settings > Devices", "Privacy & Security > Active Sessions"}
	if len(bold) != len(wantBold) {
		t.Fatalf("bold fragments = %v, want %v", bold, wantBold)
	}
	for i := range wantBold {
		if bold[i] != wantBold[i] {
			t.Fatalf("bold fragments = %v, want %v", bold, wantBold)
		}
	}

	ctxNew := database.WithMessageAuthKey(ctx, newKey)
	ctxOld := database.WithMessageAuthKey(ctx, oldKey)
	if got, err := st.GetHistoryPage(ctxNew, u.ID, OfficialUserID, 0, 0, 0, 10); err != nil || len(got) != 0 {
		t.Fatalf("new device history = %d msgs, err=%v; want 0", len(got), err)
	}
	if got, err := st.GetHistoryPage(ctxOld, u.ID, OfficialUserID, 0, 0, 0, 10); err != nil || len(got) != 1 {
		t.Fatalf("old device history = %d msgs, err=%v; want 1", len(got), err)
	}
	if _, err := st.GetVisibleMessage(ctxNew, u.ID, msg.ID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("new device GetVisibleMessage err=%v, want sql.ErrNoRows", err)
	}
	if _, err := st.GetVisibleMessage(ctxOld, u.ID, msg.ID); err != nil {
		t.Fatalf("old device GetVisibleMessage err=%v", err)
	}
	dialogsNew, err := st.GetDialogsPageFiltered(ctxNew, u.ID, database.DialogListFilter{FolderID: database.FolderMain, Limit: 20})
	if err != nil {
		t.Fatalf("new device dialogs: %v", err)
	}
	if len(dialogsNew) != 0 {
		t.Fatalf("new device dialogs = %d, want 0", len(dialogsNew))
	}
	dialogsOld, err := st.GetDialogsPageFiltered(ctxOld, u.ID, database.DialogListFilter{FolderID: database.FolderMain, Limit: 20})
	if err != nil || len(dialogsOld) != 1 {
		t.Fatalf("old device dialogs = %d, err=%v; want 1", len(dialogsOld), err)
	}

	if out, ok := callRPCAs(t, d, oldSess, &tg.MessagesGetHistoryRequest{
		Peer: peerOf(&database.User{ID: OfficialUserID, AccessHash: officialUserAccessHash(t, st)}), Limit: 10,
	}).(*tg.MessagesMessagesSlice); !ok || len(out.Messages) != 1 {
		t.Fatalf("old device getHistory = %#v, want 1 message", out)
	}
	if out, ok := callRPCAs(t, d, newSess, &tg.MessagesGetHistoryRequest{
		Peer: peerOf(&database.User{ID: OfficialUserID, AccessHash: officialUserAccessHash(t, st)}), Limit: 10,
	}).(*tg.MessagesMessagesSlice); !ok || len(out.Messages) != 0 {
		t.Fatalf("new device getHistory = %#v, want 0 messages", out)
	}

	diffNew, ok := callRPCAs(t, d, newSess, &tg.UpdatesGetDifferenceRequest{Pts: oldPts}).(*tg.UpdatesDifference)
	if !ok {
		t.Fatal("new device getDifference failed")
	}
	if len(diffNew.NewMessages) != 0 {
		t.Fatalf("new device difference NewMessages = %d, want 0", len(diffNew.NewMessages))
	}
	diffOld, ok := callRPCAs(t, d, oldSess, &tg.UpdatesGetDifferenceRequest{Pts: oldPts}).(*tg.UpdatesDifference)
	if !ok || len(diffOld.NewMessages) != 1 {
		t.Fatalf("old device difference NewMessages = %d, want 1", len(diffOld.NewMessages))
	}
}

func officialUserAccessHash(t *testing.T, st *database.Store) int64 {
	t.Helper()
	official, err := st.GetUserByID(context.Background(), OfficialUserID)
	if err != nil {
		t.Fatalf("official user: %v", err)
	}
	return official.AccessHash
}
