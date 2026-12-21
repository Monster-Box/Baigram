package rpc

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

func callAuthRPC(t *testing.T, d *Dispatcher, req bin.Object) layerx.Out {
	t.Helper()
	return callRPCAs(t, d, newAuthTestSession(t), req)
}

func newAuthTestSession(t *testing.T) *mtp.Session {
	t.Helper()
	key := make([]byte, 256)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("rand auth key: %v", err)
	}
	id, keyHex := mtp.AuthKeyIDFromKey(key)
	if keyHex == "" {
		t.Fatal("derive auth key id")
	}
	info := mtp.NewAuthKeyInfoWithSalt(id, key, mtp.AuthKeyTypePerm, 1)
	if info == nil {
		t.Fatal("auth key info")
	}
	return mtp.NewSession(info)
}

func callAuthedRPC(t *testing.T, d *Dispatcher, req bin.Object) layerx.Out {
	t.Helper()
	sess := &mtp.Session{}
	sess.SetUserID(1)
	return callRPCAs(t, d, sess, req)
}

func callRPCAs(t *testing.T, d *Dispatcher, sess *mtp.Session, req bin.Object) layerx.Out {
	t.Helper()
	var b bin.Buffer
	if err := req.Encode(&b); err != nil {
		t.Fatalf("encode request: %v", err)
	}
	taken, err := d.table.TakeOpt(layerx.L228, &b, layerx.Opts{})
	if err != nil {
		t.Fatalf("take request: %v", err)
	}
	out, err := d.table.Serve(withRPCSession(context.Background(), sess), taken)
	if err != nil {
		t.Fatalf("rpc %s: %v", layerx.SymName(taken.Mark().Sym()), err)
	}
	return out
}

func TestAuthCodeFlow(t *testing.T) {
	st, err := database.Open(testStoreConfig())
	if err != nil {
		t.Skipf("local mysql/redis not available: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	var logs bytes.Buffer
	log := slog.New(slog.NewTextHandler(&logs, nil))
	d := NewDispatcher(log)
	d.SetStore(st)
	d.SetAPIValidator(nil, func(int32, string) bool { return true })
	SetConfigOverride("127.0.0.1", 9442, true)

	phone := fmt.Sprintf("+86139%08d", randomPhoneSuffix(t))
	canonical, ok := normalizePhone(phone)
	if !ok {
		t.Fatalf("normalizePhone(%q)", phone)
	}
	defer st.DB.ExecContext(context.Background(), `DELETE FROM users WHERE phone IN (?,?)`, phone, canonical)
	defer func() {
		_ = st.Redis.Del(context.Background(),
			"auth:sendcode:phone:"+phone, "auth:sendcode:phone:"+canonical,
			"auth:sendcode:ip:unknown", "auth:sendcode:global").Err()
	}()

	sent, ok := callAuthRPC(t, d, &tg.AuthSendCodeRequest{
		PhoneNumber: phone, APIID: 17349, APIHash: "test",
	}).(*tg.AuthSentCode)
	if !ok {
		t.Fatalf("sendCode returned %T", callAuthRPC(t, d, &tg.AuthSendCodeRequest{PhoneNumber: phone}))
	}
	if sent.PhoneCodeHash == "" {
		t.Fatal("empty phone_code_hash")
	}
	if _, ok := sent.Type.(*tg.AuthSentCodeTypeSMS); !ok {
		t.Fatalf("sent code type = %T, want SMS", sent.Type)
	}
	if !strings.Contains(logs.String(), "22222") {
		t.Fatalf("test code was not printed in the log: %s", logs.String())
	}

	//new phone: code is 22222 in test mode, then signup with names
	if _, ok := callAuthRPC(t, d, &tg.AuthSignInRequest{
		PhoneNumber: phone, PhoneCodeHash: sent.PhoneCodeHash, PhoneCode: "22222",
	}).(*tg.AuthAuthorizationSignUpRequired); !ok {
		t.Fatal("new phone should require signUp")
	}

	auth, ok := callAuthRPC(t, d, &tg.AuthSignUpRequest{
		PhoneNumber: phone, PhoneCodeHash: sent.PhoneCodeHash,
		FirstName: "Test", LastName: "User",
	}).(*tg.AuthAuthorization)
	if !ok {
		t.Fatal("signUp should return auth.authorization")
	}
	user, ok := auth.User.(*tg.User)
	if !ok || user.ID <= 0 || user.FirstName != "Test" || user.LastName != "User" {
		t.Fatalf("bad user from signUp: %#v", auth.User)
	}
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(context.Background(), `DELETE FROM revoked_auth_keys WHERE user_id=?`, user.ID)
		_, _ = st.DB.ExecContext(context.Background(), `DELETE FROM authorizations WHERE user_id=?`, user.ID)
		_, _ = st.DB.ExecContext(context.Background(), `DELETE FROM auth_keys WHERE user_id=?`, user.ID)
	})

	//same phone again: direct login without names
	//fix: cooldown blocks a second sendCode, issue this hash directly
	_, secondHash, err := st.SaveCode(context.Background(), phone, true)
	if err != nil {
		t.Fatalf("issue second hash: %v", err)
	}
	auth2, ok := callAuthRPC(t, d, &tg.AuthSignInRequest{
		PhoneNumber: phone, PhoneCodeHash: secondHash, PhoneCode: "22222",
	}).(*tg.AuthAuthorization)
	if !ok {
		t.Fatal("existing phone should log in directly")
	}
	user2, ok := auth2.User.(*tg.User)
	if !ok || user2.ID != user.ID {
		t.Fatalf("login user id = %#v, want %d", auth2.User, user.ID)
	}
}

// fix: desktop sends a normalized phone on signIn/signUp, hash must stay the identity
func TestAuthCodeFlowPhoneFormatMismatch(t *testing.T) {
	st, err := database.Open(testStoreConfig())
	if err != nil {
		t.Skipf("local mysql/redis not available: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	var logs bytes.Buffer
	d := NewDispatcher(slog.New(slog.NewTextHandler(&logs, nil)))
	d.SetStore(st)
	d.SetAPIValidator(nil, func(int32, string) bool { return true })
	SetConfigOverride("127.0.0.1", 9442, true)
	ctx := context.Background()

	phone := fmt.Sprintf("+86 137 %08d", randomPhoneSuffix(t))
	normalized := strings.NewReplacer(" ", "", "+", "").Replace(phone)
	defer st.DB.ExecContext(ctx, `DELETE FROM users WHERE phone IN (?,?)`, phone, normalized)
	defer func() {
		_ = st.Redis.Del(ctx, "auth:sendcode:phone:"+phone, "auth:sendcode:phone:"+normalized,
			"auth:sendcode:ip:unknown", "auth:sendcode:global").Err()
	}()

	sent, ok := callAuthRPC(t, d, &tg.AuthSendCodeRequest{
		PhoneNumber: phone, APIID: 17349, APIHash: "test",
	}).(*tg.AuthSentCode)
	if !ok || sent.PhoneCodeHash == "" {
		t.Fatalf("sendCode failed: %#v", sent)
	}

	if _, ok := callAuthRPC(t, d, &tg.AuthSignInRequest{
		PhoneNumber: normalized, PhoneCodeHash: sent.PhoneCodeHash, PhoneCode: "22222",
	}).(*tg.AuthAuthorizationSignUpRequired); !ok {
		t.Fatal("signIn with normalized phone should require signUp")
	}

	auth, ok := callAuthRPC(t, d, &tg.AuthSignUpRequest{
		PhoneNumber: normalized, PhoneCodeHash: sent.PhoneCodeHash,
		FirstName: "Format", LastName: "Test",
	}).(*tg.AuthAuthorization)
	if !ok {
		t.Fatal("signUp with normalized phone should succeed")
	}
	user, ok := auth.User.(*tg.User)
	if !ok {
		t.Fatalf("bad user from signUp: %#v", auth.User)
	}
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM revoked_auth_keys WHERE user_id=?`, user.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM authorizations WHERE user_id=?`, user.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_keys WHERE user_id=?`, user.ID)
	})
	// Account must be stored under the canonical digits phone regardless of the client's variant.
	got, err := st.GetUserByPhone(ctx, normalized)
	if err != nil || got.ID != user.ID {
		t.Fatalf("canonical phone lookup: got=%v err=%v want id=%d", got, err, user.ID)
	}
	if raw, err := st.GetUserByPhone(ctx, phone); err == nil {
		t.Fatalf("formatted phone alias should not create a separate row: %+v", raw)
	}

	_, secondHash, err := st.SaveCode(ctx, phone, true)
	if err != nil {
		t.Fatalf("issue second hash: %v", err)
	}
	again, ok := callAuthRPC(t, d, &tg.AuthSignInRequest{
		PhoneNumber: normalized, PhoneCodeHash: secondHash, PhoneCode: "22222",
	}).(*tg.AuthAuthorization)
	if !ok {
		t.Fatal("existing phone should log in with normalized phone")
	}
	user2, ok := again.User.(*tg.User)
	if !ok || user2.ID != user.ID {
		t.Fatalf("login user id = %#v, want %d", again.User, user.ID)
	}
	var rows int
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM users
		 WHERE REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(phone,' ',''),'-',''),'(',''),')',''),'+','')=?`,
		normalized).Scan(&rows); err != nil {
		t.Fatalf("count phone variants: %v", err)
	}
	if rows != 1 {
		t.Fatalf("phone variants created %d accounts, want 1", rows)
	}
}

func TestNormalizePhone(t *testing.T) {
	valid := []struct{ in, want string }{
		{"+86 139 1234 5678", "8613912345678"},
		{"+8613912345678", "8613912345678"},
		{"+1 (415) 555-2671", "14155552671"},
		{"+44 20 7946 0958", "442079460958"},
	}
	for _, tc := range valid {// valid phone numbers
		got, ok := normalizePhone(tc.in)// normalizePhone function is called with the input phone number
		if !ok || got != tc.want {// if the normalization fails or the result does not match the expected value
			t.Fatalf("normalizePhone(%q) = %q, %v; want %q, true", tc.in, got, ok, tc.want)
		}
	}
	invalid := []string{
		"+86 7891",       // too short for CN
		"867891",         // 86 country code with 4 digits
		"+86 12345678",   // CN mobile must start with 1 and be 11 digits
		"+86 1391234567", // 10 digits
		"+999 12345678",  // unknown country code
		"abc12345",
		"12345",
		"",// 空
	}
	for _, in := range invalid {// invalid phone numbers
		if got, ok := normalizePhone(in); ok {// if the normalization succeeds for an invalid phone number
			t.Fatalf("normalizePhone(%q) = %q, true; want invalid", in, got)
		}
	}
}
