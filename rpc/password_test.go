package rpc

import (
	"bytes"
	"context"
	"crypto/sha512"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net/url"
	"strings"
	"testing"
	"time"
	"unicode/utf16"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"golang.org/x/crypto/pbkdf2"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

// rawAuthCall serves a request directly on the table and returns the handler error.
func rawAuthCall(t *testing.T, d *Dispatcher, sess *mtp.Session, req bin.Object) (layerx.Out, error) {
	t.Helper()
	var b bin.Buffer
	if err := req.Encode(&b); err != nil {
		t.Fatalf("encode request: %v", err)
	}
	taken, err := d.table.TakeOpt(layerx.L228, &b, layerx.Opts{})
	if err != nil {
		t.Fatalf("take request: %v", err)
	}
	ctx := withRPCSession(context.Background(), sess)
	if key := d.identityKeyHex(sess); key != "" {
		ctx = database.WithMessageAuthKey(ctx, key)
	}
	return d.table.Serve(ctx, taken)
}

func requireAuthRPCError(t *testing.T, err error, code int, msg string) {
	t.Helper()
	var rpcErr *tgerr.Error
	if !errors.As(err, &rpcErr) {
		t.Fatalf("error = %v, want rpc error %d %s", err, code, msg)
	}
	if rpcErr.Code != code || rpcErr.Message != msg {
		t.Fatalf("rpc error = %d %q, want %d %q", rpcErr.Code, rpcErr.Message, code, msg)
	}
}

func bindTestAuthorization(t *testing.T, st *database.Store, sess *mtp.Session, userID int64, pending bool) string {
	t.Helper()
	keyHex := normalizeKeyHex(sess.AuthKey.AuthKeyIDHex())
	sess.SetUserID(userID)
	sess.SetIdentityKeyHex(keyHex)
	if _, err := st.UpsertAuthorization(context.Background(), database.Authorization{
		AuthKeyID:       keyHex,
		UserID:          userID,
		Layer:           int(layerx.L228),
		PasswordPending: pending,
	}); err != nil {
		t.Fatalf("upsert authorization: %v", err)
	}
	return keyHex
}

// testPasswordHash mirrors the client-side SRP password hash derivation.
func testPasswordHash(algo *tg.PasswordKdfAlgoSHA256SHA256PBKDF2HMACSHA512iter100000SHA256ModPow, password string) *big.Int {
	h1 := sha256Bytes(algo.Salt1, []byte(password), algo.Salt1)
	h2 := sha256Bytes(algo.Salt2, h1, algo.Salt2)
	h3 := pbkdf2.Key(h2, algo.Salt1, 100000, 64, sha512.New)
	h4 := sha256Bytes(algo.Salt2, h3, algo.Salt2)
	return new(big.Int).SetBytes(h4)
}

// testPasswordVerifier computes the SRP verifier for a new password.
func testPasswordVerifier(t *testing.T, algo *tg.PasswordKdfAlgoSHA256SHA256PBKDF2HMACSHA512iter100000SHA256ModPow, password string) []byte {
	t.Helper()
	p := new(big.Int).SetBytes(algo.P)
	g := big.NewInt(int64(algo.G))
	v := new(big.Int).Exp(g, testPasswordHash(algo, password), p)
	return padSRP(v.Bytes())
}

// testSRPClientCheck computes the client proof for account.password.
func testSRPClientCheck(t *testing.T, pwd *tg.AccountPassword, password string) *tg.InputCheckPasswordSRP {
	t.Helper()
	algoClass, ok := pwd.GetCurrentAlgo()
	if !ok {
		t.Fatal("account.password has no current_algo")
	}
	algo, ok := algoClass.(*tg.PasswordKdfAlgoSHA256SHA256PBKDF2HMACSHA512iter100000SHA256ModPow)
	if !ok {
		t.Fatalf("current_algo = %T", algoClass)
	}
	b, ok := pwd.GetSRPB()
	if !ok || len(b) == 0 {
		t.Fatal("account.password has no srp_B")
	}
	srpID, ok := pwd.GetSRPID()
	if !ok || srpID == 0 {
		t.Fatal("account.password has no srp_id")
	}
	p := new(big.Int).SetBytes(algo.P)
	g := big.NewInt(int64(algo.G))
	x := testPasswordHash(algo, password)
	B := new(big.Int).SetBytes(b)

	pForHash := padSRP(algo.P)
	gForHash := padSRP(g.Bytes())
	bForHash := padSRP(b)
	k := new(big.Int).SetBytes(sha256Bytes(pForHash, gForHash))
	gX := new(big.Int).Exp(g, x, p)
	kgX := new(big.Int).Mod(new(big.Int).Mul(k, gX), p)

	aBytes, err := randomBytes(256)
	if err != nil {
		t.Fatalf("rand: %v", err)
	}
	a := new(big.Int).SetBytes(aBytes)
	A := new(big.Int).Exp(g, a, p)
	aForHash := padSRP(A.Bytes())
	u := new(big.Int).SetBytes(sha256Bytes(aForHash, bForHash))
	gB := new(big.Int).Mod(new(big.Int).Sub(B, kgX), p)
	ux := new(big.Int).Mul(u, x)
	aUx := new(big.Int).Add(a, ux)
	S := new(big.Int).Exp(gB, aUx, p)
	K := sha256Bytes(padSRP(S.Bytes()))

	pSha := sha256Bytes(pForHash)
	gSha := sha256Bytes(gForHash)
	xor := make([]byte, len(pSha))
	for i := range pSha {
		xor[i] = pSha[i] ^ gSha[i]
	}
	m1 := sha256Bytes(xor, sha256Bytes(algo.Salt1), sha256Bytes(algo.Salt2), aForHash, bForHash, K)
	return &tg.InputCheckPasswordSRP{SRPID: srpID, A: aForHash, M1: m1}
}

func testNewPasswordSettings(t *testing.T, pwd *tg.AccountPassword, password, hint, email string) tg.AccountPasswordInputSettings {
	t.Helper()
	algoClass := pwd.GetNewAlgo()
	base, ok := algoClass.(*tg.PasswordKdfAlgoSHA256SHA256PBKDF2HMACSHA512iter100000SHA256ModPow)
	if !ok {
		t.Fatalf("new_algo = %T", algoClass)
	}
	extra, err := randomBytes(32)
	if err != nil {
		t.Fatalf("rand: %v", err)
	}
	algo := &tg.PasswordKdfAlgoSHA256SHA256PBKDF2HMACSHA512iter100000SHA256ModPow{
		Salt1: append(append([]byte(nil), base.Salt1...), extra...),
		Salt2: append([]byte(nil), base.Salt2...),
		G:     base.G,
		P:     append([]byte(nil), base.P...),
	}
	var in tg.AccountPasswordInputSettings
	in.SetNewAlgo(algo)
	in.SetNewPasswordHash(testPasswordVerifier(t, algo, password))
	if hint != "" {
		in.SetHint(hint)
	}
	if email != "" {
		in.SetEmail(email)
	}
	return in
}

func TestSRPCheckMatchesClientProof(t *testing.T) {
	algo := &tg.PasswordKdfAlgoSHA256SHA256PBKDF2HMACSHA512iter100000SHA256ModPow{
		Salt1: srpBaseSalt1,
		Salt2: srpBaseSalt2,
		G:     srpG,
		P:     srpP,
	}
	verifier := testPasswordVerifier(t, algo, "correct horse")
	secret, err := randomBytes(srpHashSize)
	if err != nil {
		t.Fatalf("rand: %v", err)
	}
	b, err := calcSRPB(secret, verifier)
	if err != nil {
		t.Fatalf("calcSRPB: %v", err)
	}
	pwd := &tg.AccountPassword{SecureRandom: defaultSecureRandom}
	pwd.SetHasPassword(true)
	pwd.SetCurrentAlgo(algo)
	pwd.SetSRPB(b)
	pwd.SetSRPID(12345)

	p := database.UserPassword{
		UserID:       1,
		HasPassword:  true,
		SRPID:        12345,
		SRPVerifier:  verifier,
		SRPB:         b,
		SRPBSecret:   secret,
		CurrentSalt1: algo.Salt1,
		CurrentSalt2: algo.Salt2,
		CurrentG:     algo.G,
		CurrentP:     algo.P,
	}
	check := testSRPClientCheck(t, pwd, "correct horse")
	if err := checkSRP(p, passwordCheckFromTL(check)); err != nil {
		t.Fatalf("correct password proof rejected: %v", err)
	}

	wrong := testSRPClientCheck(t, pwd, "wrong password")
	if err := checkSRP(p, passwordCheckFromTL(wrong)); !errors.Is(err, errSRPHashInvalid) {
		t.Fatalf("wrong password error = %v, want errSRPHashInvalid", err)
	}

	badID := *check
	badID.SRPID = 999
	if err := checkSRP(p, passwordCheckFromTL(&badID)); !errors.Is(err, errSRPIDInvalid) {
		t.Fatalf("wrong srp_id error = %v, want errSRPIDInvalid", err)
	}

	if err := checkSRP(p, passwordCheckFromTL(&tg.InputCheckPasswordEmpty{})); !errors.Is(err, errSRPHashInvalid) {
		t.Fatalf("empty check on password account error = %v, want errSRPHashInvalid", err)
	}
}

func TestGenerateEmailCode(t *testing.T) {
	code, err := database.GenerateEmailCode(true)
	if err != nil || code != "22222" {
		t.Fatalf("test mode code = %q, %v; want 22222", code, err)
	}
	for i := 0; i < 20; i++ {
		code, err := database.GenerateEmailCode(false)
		if err != nil {
			t.Fatalf("generate: %v", err)
		}
		if len(code) != database.EmailCodeLength || strings.Trim(code, "0123456789") != "" {
			t.Fatalf("random code = %q, want %d digits", code, database.EmailCodeLength)
		}
	}
}

func TestTwoFactorLoginAndEmailCodes(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	var logs bytes.Buffer
	log := slog.New(slog.NewTextHandler(&logs, nil))
	d := NewDispatcher(log)
	d.SetStore(st)
	d.SetAPIValidator(nil, func(int32, string) bool { return true })
	d.authzReady.Store(true)
	SetConfigOverride("127.0.0.1", 9442, true)

	u := newTestUser(t, st, "A")
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_passwords WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM authorizations WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM revoked_auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, u.ID)
		_ = st.Redis.Del(ctx,
			"password_email_code:"+fmt.Sprint(u.ID), "password_email_attempts:"+fmt.Sprint(u.ID),
			"password_recovery_code:"+fmt.Sprint(u.ID), "password_recovery_attempts:"+fmt.Sprint(u.ID)).Err()
	})

	sessA := newAuthTestSession(t)
	bindTestAuthorization(t, st, sessA, u.ID, false)

	// A fresh account has no password.
	pwdOut, err := rawAuthCall(t, d, sessA, &tg.AccountGetPasswordRequest{})
	if err != nil {
		t.Fatalf("account.getPassword: %v", err)
	}
	pwd := pwdOut.(*tg.AccountPassword)
	if pwd.HasPassword {
		t.Fatal("new account reported has_password")
	}

	sender := &testEmailSender{}
	d.SetEmailDelivery(EmailDelivery{Sender: sender})
	// Setting a password with a recovery email sends the fixed test code 22222.
	newSettings := testNewPasswordSettings(t, pwd, "secret123", "my hint", "alice@example.com")
	_, err = rawAuthCall(t, d, sessA, &tg.AccountUpdatePasswordSettingsRequest{
		Password:    &tg.InputCheckPasswordEmpty{},
		NewSettings: newSettings,
	})
	requireAuthRPCError(t, err, 400, "EMAIL_UNCONFIRMED_5")
	sender.check(t, "password_email", "alice@example.com", "22222")
	assertNoEmailSecrets(t, logs.String(), sender.last)

	// Wrong email code is rejected with the exact error string.
	_, err = rawAuthCall(t, d, sessA, &tg.AccountConfirmPasswordEmailRequest{Code: "00000"})
	requireAuthRPCError(t, err, 400, "CODE_INVALID")
	// The fixed code confirms the recovery email.
	out, err := rawAuthCall(t, d, sessA, &tg.AccountConfirmPasswordEmailRequest{Code: "22222"})
	if err != nil {
		t.Fatalf("account.confirmPasswordEmail: %v", err)
	}
	if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("confirmPasswordEmail = %T, want BoolTrue", out)
	}

	// account.getPassword now reports the password and confirmed recovery email.
	pwdOut, err = rawAuthCall(t, d, sessA, &tg.AccountGetPasswordRequest{})
	if err != nil {
		t.Fatalf("account.getPassword after set: %v", err)
	}
	pwd = pwdOut.(*tg.AccountPassword)
	if !pwd.HasPassword || !pwd.HasRecovery {
		t.Fatalf("has_password=%v has_recovery=%v, want both true", pwd.HasPassword, pwd.HasRecovery)
	}
	if hint, ok := pwd.GetHint(); !ok || hint != "my hint" {
		t.Fatalf("hint = %q, want my hint", hint)
	}

	// Signing in now stops at SESSION_PASSWORD_NEEDED and binds a pending auth.
	_, hash, err := st.SaveCode(ctx, u.Phone, true)
	if err != nil {
		t.Fatalf("issue login code: %v", err)
	}
	sessB := newAuthTestSession(t)
	_, err = rawAuthCall(t, d, sessB, &tg.AuthSignInRequest{
		PhoneNumber: u.Phone, PhoneCodeHash: hash, PhoneCode: "22222",
	})
	requireAuthRPCError(t, err, 401, "SESSION_PASSWORD_NEEDED")
	keyB := normalizeKeyHex(sessB.AuthKey.AuthKeyIDHex())
	rowB, found, err := st.AuthorizationByKey(ctx, keyB)
	if err != nil || !found || !rowB.PasswordPending || rowB.UserID != u.ID {
		t.Fatalf("pending authorization row = %+v found=%v err=%v", rowB, found, err)
	}
	if d.authorizedSession(sessB) {
		t.Fatal("password_pending session accepted as authorized")
	}
	// Business RPCs stay blocked while password_pending.
	if out := callHandle(t, d, sessB, layerx.SymUpdatesGetState, &tg.UpdatesGetStateRequest{}); rpcErrorCode(out) != 401 {
		t.Fatalf("business rpc while password_pending code = %d, want 401", rpcErrorCode(out))
	} else if msg := rpcErrorMessage(out); msg != "AUTH_KEY_UNREGISTERED" {
		t.Fatalf("business rpc while password_pending message = %q", msg)
	}

	// The pending session may fetch the SRP challenge but not pass a wrong password.
	pwdOut, err = rawAuthCall(t, d, sessB, &tg.AccountGetPasswordRequest{})
	if err != nil {
		t.Fatalf("pending account.getPassword: %v", err)
	}
	pendingPwd := pwdOut.(*tg.AccountPassword)
	_, err = rawAuthCall(t, d, sessB, &tg.AuthCheckPasswordRequest{
		Password: testSRPClientCheck(t, pendingPwd, "wrong password"),
	})
	requireAuthRPCError(t, err, 400, "PASSWORD_HASH_INVALID")
	if row, _, _ := st.AuthorizationByKey(ctx, keyB); !row.PasswordPending {
		t.Fatal("wrong password cleared password_pending")
	}

	// Fresh challenge and the correct password complete the login.
	pwdOut, err = rawAuthCall(t, d, sessB, &tg.AccountGetPasswordRequest{})
	if err != nil {
		t.Fatalf("pending account.getPassword: %v", err)
	}
	out, err = rawAuthCall(t, d, sessB, &tg.AuthCheckPasswordRequest{
		Password: testSRPClientCheck(t, pwdOut.(*tg.AccountPassword), "secret123"),
	})
	if err != nil {
		t.Fatalf("auth.checkPassword: %v", err)
	}
	auth, ok := out.(*tg.AuthAuthorization)
	if !ok {
		t.Fatalf("auth.checkPassword = %T, want auth.authorization", out)
	}
	if user, ok := auth.User.(*tg.User); !ok || user.ID != u.ID {
		t.Fatalf("auth.checkPassword user = %#v, want user %d", auth.User, u.ID)
	}
	if row, _, _ := st.AuthorizationByKey(ctx, keyB); row.PasswordPending {
		t.Fatal("password_pending still set after checkPassword")
	}
	if !d.authorizedSession(sessB) {
		t.Fatal("session not authorized after checkPassword")
	}
	if out := callHandle(t, d, sessB, layerx.SymUpdatesGetState, &tg.UpdatesGetStateRequest{}); rpcErrorCode(out) == 401 {
		t.Fatal("business rpc rejected after checkPassword")
	}

	// Password recovery: request code (22222 in test mode), check, recover.
	sessC := newAuthTestSession(t)
	_, hash, err = st.SaveCode(ctx, u.Phone, true)
	if err != nil {
		t.Fatalf("issue login code: %v", err)
	}
	_, err = rawAuthCall(t, d, sessC, &tg.AuthSignInRequest{
		PhoneNumber: u.Phone, PhoneCodeHash: hash, PhoneCode: "22222",
	})
	requireAuthRPCError(t, err, 401, "SESSION_PASSWORD_NEEDED")

	recOut, err := rawAuthCall(t, d, sessC, &tg.AuthRequestPasswordRecoveryRequest{})
	if err != nil {
		t.Fatalf("auth.requestPasswordRecovery: %v", err)
	}
	recovery := recOut.(*tg.AuthPasswordRecovery)
	if recovery.EmailPattern != "a***@example.com" {
		t.Fatalf("email pattern = %q, want a***@example.com", recovery.EmailPattern)
	}
	sender.check(t, "password_recovery", "alice@example.com", "22222")
	assertNoEmailSecrets(t, logs.String(), sender.last)
	out, err = rawAuthCall(t, d, sessC, &tg.AuthCheckRecoveryPasswordRequest{Code: "22222"})
	if err != nil {
		t.Fatalf("auth.checkRecoveryPassword: %v", err)
	}
	if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("checkRecoveryPassword = %T, want BoolTrue", out)
	}

	pwdOut, err = rawAuthCall(t, d, sessC, &tg.AccountGetPasswordRequest{})
	if err != nil {
		t.Fatalf("pending account.getPassword: %v", err)
	}
	recoverReq := &tg.AuthRecoverPasswordRequest{Code: "22222"}
	recoverReq.SetNewSettings(testNewPasswordSettings(t, pwdOut.(*tg.AccountPassword), "newpass456", "", ""))
	out, err = rawAuthCall(t, d, sessC, recoverReq)
	if err != nil {
		t.Fatalf("auth.recoverPassword: %v", err)
	}
	if _, ok := out.(*tg.AuthAuthorization); !ok {
		t.Fatalf("auth.recoverPassword = %T, want auth.authorization", out)
	}
	if row, _, _ := st.AuthorizationByKey(ctx, normalizeKeyHex(sessC.AuthKey.AuthKeyIDHex())); row.PasswordPending {
		t.Fatal("password_pending still set after recoverPassword")
	}

	// The recovered password is the one that now signs in.
	sessD := newAuthTestSession(t)
	_, hash, err = st.SaveCode(ctx, u.Phone, true)
	if err != nil {
		t.Fatalf("issue login code: %v", err)
	}
	_, err = rawAuthCall(t, d, sessD, &tg.AuthSignInRequest{
		PhoneNumber: u.Phone, PhoneCodeHash: hash, PhoneCode: "22222",
	})
	requireAuthRPCError(t, err, 401, "SESSION_PASSWORD_NEEDED")
	pwdOut, err = rawAuthCall(t, d, sessD, &tg.AccountGetPasswordRequest{})
	if err != nil {
		t.Fatalf("pending account.getPassword: %v", err)
	}
	if _, err := rawAuthCall(t, d, sessD, &tg.AuthCheckPasswordRequest{
		Password: testSRPClientCheck(t, pwdOut.(*tg.AccountPassword), "newpass456"),
	}); err != nil {
		t.Fatalf("auth.checkPassword with recovered password: %v", err)
	}
}

func TestTwoFactorAuthorizationIsolation(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	var logs bytes.Buffer
	log := slog.New(slog.NewTextHandler(&logs, nil))
	d := NewDispatcher(log)
	d.SetStore(st)
	d.SetAPIValidator(nil, func(int32, string) bool { return true })
	d.authzReady.Store(true)
	SetConfigOverride("127.0.0.1", 9442, true)

	uA := newTestUser(t, st, "A")
	uB := newTestUser(t, st, "B")
	t.Cleanup(func() {
		for _, id := range []int64{uA.ID, uB.ID} {
			_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_passwords WHERE user_id=?`, id)
			_, _ = st.DB.ExecContext(ctx, `DELETE FROM authorizations WHERE user_id=?`, id)
			_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_keys WHERE user_id=?`, id)
			_, _ = st.DB.ExecContext(ctx, `DELETE FROM revoked_auth_keys WHERE user_id=?`, id)
			_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, id)
			_ = st.Redis.Del(ctx,
				"password_email_code:"+fmt.Sprint(id), "password_email_attempts:"+fmt.Sprint(id),
				"password_recovery_code:"+fmt.Sprint(id), "password_recovery_attempts:"+fmt.Sprint(id)).Err()
		}
	})

	setPassword := func(userID int64, password, email string) {
		t.Helper()
		sess := newAuthTestSession(t)
		bindTestAuthorization(t, st, sess, userID, false)
		pwdOut, err := rawAuthCall(t, d, sess, &tg.AccountGetPasswordRequest{})
		if err != nil {
			t.Fatalf("account.getPassword: %v", err)
		}
		_, err = rawAuthCall(t, d, sess, &tg.AccountUpdatePasswordSettingsRequest{
			Password:    &tg.InputCheckPasswordEmpty{},
			NewSettings: testNewPasswordSettings(t, pwdOut.(*tg.AccountPassword), password, "", email),
		})
		if email != "" {
			requireAuthRPCError(t, err, 400, "EMAIL_UNCONFIRMED_5")
		} else if err != nil {
			t.Fatalf("set password: %v", err)
		}
	}
	setPassword(uA.ID, "password-a", "")
	setPassword(uB.ID, "password-b", "")

	// An unbound session cannot use any 2FA continuation RPC.
	unbound := newAuthTestSession(t)
	_, err := rawAuthCall(t, d, unbound, &tg.AuthCheckPasswordRequest{Password: &tg.InputCheckPasswordEmpty{}})
	requireAuthRPCError(t, err, 401, "AUTH_KEY_UNREGISTERED")
	_, err = rawAuthCall(t, d, unbound, &tg.AccountGetPasswordRequest{})
	requireAuthRPCError(t, err, 401, "AUTH_KEY_UNREGISTERED")
	_, err = rawAuthCall(t, d, unbound, &tg.AuthRequestPasswordRecoveryRequest{})
	requireAuthRPCError(t, err, 401, "AUTH_KEY_UNREGISTERED")

	// A pending session for B cannot pass A's password.
	sessB := newAuthTestSession(t)
	bindTestAuthorization(t, st, sessB, uB.ID, true)
	pwdOut, err := rawAuthCall(t, d, sessB, &tg.AccountGetPasswordRequest{})
	if err != nil {
		t.Fatalf("pending account.getPassword: %v", err)
	}
	_, err = rawAuthCall(t, d, sessB, &tg.AuthCheckPasswordRequest{
		Password: testSRPClientCheck(t, pwdOut.(*tg.AccountPassword), "password-a"),
	})
	requireAuthRPCError(t, err, 400, "PASSWORD_HASH_INVALID")
	if row, _, _ := st.AuthorizationByKey(ctx, normalizeKeyHex(sessB.AuthKey.AuthKeyIDHex())); !row.PasswordPending {
		t.Fatal("cross-user password proof cleared password_pending")
	}

	// B's authorized session updating its password never touches A's row.
	beforeA, _, err := st.GetUserPassword(ctx, uA.ID)
	if err != nil {
		t.Fatalf("get A password: %v", err)
	}
	sessBAuth := newAuthTestSession(t)
	bindTestAuthorization(t, st, sessBAuth, uB.ID, false)
	pwdOut, err = rawAuthCall(t, d, sessBAuth, &tg.AccountGetPasswordRequest{})
	if err != nil {
		t.Fatalf("account.getPassword: %v", err)
	}
	if _, err := rawAuthCall(t, d, sessBAuth, &tg.AccountUpdatePasswordSettingsRequest{
		Password:    testSRPClientCheck(t, pwdOut.(*tg.AccountPassword), "password-b"),
		NewSettings: testNewPasswordSettings(t, pwdOut.(*tg.AccountPassword), "password-b2", "", ""),
	}); err != nil {
		t.Fatalf("update B password: %v", err)
	}
	afterA, _, err := st.GetUserPassword(ctx, uA.ID)
	if err != nil {
		t.Fatalf("get A password after B update: %v", err)
	}
	if !bytes.Equal(beforeA.SRPVerifier, afterA.SRPVerifier) || beforeA.SRPID != afterA.SRPID {
		t.Fatal("B updating its password changed A's password")
	}
	// A's password still works.
	if err := checkSRP(afterA, passwordCheckFromTL(testSRPClientCheck(t, pwdFromState(t, afterA), "password-a"))); err != nil {
		t.Fatalf("A password broken after B update: %v", err)
	}
}

// pwdFromState builds a minimal account.password from stored state for client proofs.
func pwdFromState(t *testing.T, p database.UserPassword) *tg.AccountPassword {
	t.Helper()
	out := &tg.AccountPassword{SecureRandom: defaultSecureRandom}
	out.SetHasPassword(true)
	out.SetCurrentAlgo(tgPasswordAlgo(p.CurrentSalt1, p.CurrentSalt2, p.CurrentG, p.CurrentP))
	out.SetSRPB(p.SRPB)
	out.SetSRPID(p.SRPID)
	return out
}

func lastOfficialMessage(t *testing.T, st *database.Store, userID int64) *database.Message {
	t.Helper()
	row := st.DB.QueryRowContext(context.Background(),
		`SELECT `+`id`+` FROM messages WHERE from_id=? AND to_id=? ORDER BY id DESC LIMIT 1`, OfficialUserID, userID)
	var id int64
	if err := row.Scan(&id); err != nil {
		t.Fatalf("last official message: %v", err)
	}
	msg, err := st.GetMessageInConv(context.Background(), userID, OfficialUserID, id)
	if err != nil {
		t.Fatalf("load official message %d: %v", id, err)
	}
	return msg
}

func boldTexts(text string, raw []byte) []string {
	ents := decodeMessageEntities(raw)
	units := utf16.Encode([]rune(text))
	var out []string
	for _, e := range ents {
		b, ok := e.(*tg.MessageEntityBold)
		if !ok {
			continue
		}
		start, end := int(b.Offset), int(b.Offset)+int(b.Length)
		if start >= 0 && end <= len(units) && start <= end {
			out = append(out, string(utf16.Decode(units[start:end])))
		}
	}
	return out
}

func hasString(list []string, want string) bool {
	for _, v := range list {
		if v == want {
			return true
		}
	}
	return false
}

func TestTwoStepNoticesAndResetFlow(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	var logs bytes.Buffer
	log := slog.New(slog.NewTextHandler(&logs, nil))
	d := NewDispatcher(log)
	d.SetStore(st)
	d.SetAPIValidator(nil, func(int32, string) bool { return true })
	d.authzReady.Store(true)
	SetConfigOverride("127.0.0.1", 9442, true)

	u := newTestUser(t, st, "Reset")
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=? OR to_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_passwords WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM authorizations WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM revoked_auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, u.ID)
	})

	sess := newAuthTestSession(t)
	keyHex := normalizeKeyHex(sess.AuthKey.AuthKeyIDHex())
	sess.SetUserID(u.ID)
	sess.SetIdentityKeyHex(keyHex)
	if _, err := st.UpsertAuthorization(ctx, database.Authorization{
		AuthKeyID: keyHex, UserID: u.ID, Layer: int(layerx.L228),
		DeviceModel: "MacBook Air M1", SystemVersion: "macOS 15.4.1", AppVersion: "7.2.9", APID: 2040, IP: "127.0.0.1",
	}); err != nil {
		t.Fatalf("upsert authorization: %v", err)
	}

	// Enable 2FA: 777000 sends the enabled notice with a bold title.
	pwdOut, err := rawAuthCall(t, d, sess, &tg.AccountGetPasswordRequest{})
	if err != nil {
		t.Fatalf("account.getPassword: %v", err)
	}
	if _, err := rawAuthCall(t, d, sess, &tg.AccountUpdatePasswordSettingsRequest{
		Password:    &tg.InputCheckPasswordEmpty{},
		NewSettings: testNewPasswordSettings(t, pwdOut.(*tg.AccountPassword), "secret123", "", ""),
	}); err != nil {
		t.Fatalf("enable 2FA: %v", err)
	}
	enabled := lastOfficialMessage(t, st, u.ID)
	if !strings.HasPrefix(enabled.Text, "Two-Step Verification enabled. Dear ") {
		t.Fatalf("enabled notice text = %q", enabled.Text)
	}
	if !strings.Contains(enabled.Text, "Device: ") || !strings.Contains(enabled.Text, "Location: ") {
		t.Fatalf("enabled notice missing device/location: %q", enabled.Text)
	}
	if got := boldTexts(enabled.Text, enabled.Entities); !hasString(got, "Two-Step Verification enabled.") {
		t.Fatalf("enabled notice bold = %v", got)
	}

	// Request the 7-day reset: 777000 message with inline button and bold phrases.
	out, err := rawAuthCall(t, d, sess, &tg.AccountResetPasswordRequest{})
	if err != nil {
		t.Fatalf("account.resetPassword: %v", err)
	}
	wait, ok := out.(*tg.AccountResetPasswordRequestedWait)
	if !ok {
		t.Fatalf("account.resetPassword = %T, want RequestedWait", out)
	}
	if wait.UntilDate <= int(time.Now().Unix())+6*24*3600 {
		t.Fatalf("until_date = %d, want ~7 days ahead", wait.UntilDate)
	}
	reqMsg := lastOfficialMessage(t, st, u.ID)
	if !strings.HasPrefix(reqMsg.Text, "IMPORTANT. Request to reset password.") {
		t.Fatalf("reset request text = %q", reqMsg.Text)
	}
	bold := boldTexts(reqMsg.Text, reqMsg.Entities)
	for _, want := range []string{"IMPORTANT. Request to reset password.", "7 days", "without knowing the current password."} {
		if !hasString(bold, want) {
			t.Fatalf("reset request bold = %v, missing %q", bold, want)
		}
	}
	if !messageHasCallbackData(reqMsg.ReplyMarkup, passwordResetCallbackCancel) {
		t.Fatalf("reset request markup = %q, missing cancel callback", reqMsg.ReplyMarkup)
	}
	if markup := replyMarkupTL(reqMsg.ReplyMarkup); markup == nil {
		t.Fatal("reset request markup did not convert to TL")
	}

	// Cross-user denial: another user cannot press A's button.
	other := newTestUser(t, st, "Other")
	otherSess := newAuthTestSession(t)
	bindTestAuthorization(t, st, otherSess, other.ID, false)
	_, err = rawAuthCall(t, d, otherSess, &tg.MessagesGetBotCallbackAnswerRequest{
		Peer: &tg.InputPeerUser{UserID: OfficialUserID}, MsgID: int(reqMsg.ID), Data: []byte(passwordResetCallbackCancel),
	})
	requireAuthRPCError(t, err, 400, "MESSAGE_ID_INVALID")

	// Wrong callback data is rejected.
	_, err = rawAuthCall(t, d, sess, &tg.MessagesGetBotCallbackAnswerRequest{
		Peer: &tg.InputPeerUser{UserID: OfficialUserID}, MsgID: int(reqMsg.ID), Data: []byte("something_else"),
	})
	requireAuthRPCError(t, err, 400, "DATA_INVALID")

	// Pressing Cancel Reset Request edits the message and returns the popup text.
	cbOut, err := rawAuthCall(t, d, sess, &tg.MessagesGetBotCallbackAnswerRequest{
		Peer: &tg.InputPeerUser{UserID: OfficialUserID}, MsgID: int(reqMsg.ID), Data: []byte(passwordResetCallbackCancel),
	})
	if err != nil {
		t.Fatalf("getBotCallbackAnswer: %v", err)
	}
	answer, ok := cbOut.(*tg.MessagesBotCallbackAnswer)
	if !ok {
		t.Fatalf("getBotCallbackAnswer = %T", cbOut)
	}
	if answer.Message != passwordResetCanceledText || !answer.Alert {
		t.Fatalf("callback answer = %q alert=%v, want %q alert", answer.Message, answer.Alert, passwordResetCanceledText)
	}
	edited := lastOfficialMessage(t, st, u.ID)
	if edited.ID != reqMsg.ID || !strings.HasSuffix(edited.Text, passwordResetCanceledSuffix) {
		t.Fatalf("edited reset message = %q", edited.Text)
	}
	if len(edited.ReplyMarkup) != 0 {
		t.Fatalf("edited reset message still has markup: %q", edited.ReplyMarkup)
	}
	if p, _, _ := st.GetUserPassword(ctx, u.ID); p.PendingResetDate != 0 {
		t.Fatalf("pending_reset_date = %d after cancel, want 0", p.PendingResetDate)
	}
	if bold := boldTexts(edited.Text, edited.Entities); !hasString(bold, "IMPORTANT. Request to reset password.") {
		t.Fatalf("bold entities lost after edit: %v", bold)
	}

	// Cancel again: no reset request is in progress.
	_, err = rawAuthCall(t, d, sess, &tg.AccountDeclinePasswordResetRequest{})
	requireAuthRPCError(t, err, 400, "RESET_REQUEST_MISSING")

	// Request again, then cancel from Settings: same edit behavior.
	out, err = rawAuthCall(t, d, sess, &tg.AccountResetPasswordRequest{})
	if err != nil {
		t.Fatalf("second account.resetPassword: %v", err)
	}
	reqMsg2 := lastOfficialMessage(t, st, u.ID)
	if reqMsg2.ID == reqMsg.ID {
		t.Fatal("second reset request did not send a new message")
	}
	decOut, err := rawAuthCall(t, d, sess, &tg.AccountDeclinePasswordResetRequest{})
	if err != nil {
		t.Fatalf("account.declinePasswordReset: %v", err)
	}
	if _, ok := decOut.(*tg.BoolTrue); !ok {
		t.Fatalf("declinePasswordReset = %T, want BoolTrue", decOut)
	}
	edited2 := lastOfficialMessage(t, st, u.ID)
	if !strings.HasSuffix(edited2.Text, passwordResetCanceledSuffix) || len(edited2.ReplyMarkup) != 0 {
		t.Fatalf("settings cancel did not edit message: %q markup=%q", edited2.Text, edited2.ReplyMarkup)
	}

	// Disable 2FA: 777000 sends the disabled notice.
	pwdOut, err = rawAuthCall(t, d, sess, &tg.AccountGetPasswordRequest{})
	if err != nil {
		t.Fatalf("account.getPassword: %v", err)
	}
	if _, err := rawAuthCall(t, d, sess, &tg.AccountUpdatePasswordSettingsRequest{
		Password:    testSRPClientCheck(t, pwdOut.(*tg.AccountPassword), "secret123"),
		NewSettings: tg.AccountPasswordInputSettings{},
	}); err != nil {
		t.Fatalf("disable 2FA: %v", err)
	}
	disabled := lastOfficialMessage(t, st, u.ID)
	if !strings.HasPrefix(disabled.Text, "Two-Step Verification disabled. Dear ") {
		t.Fatalf("disabled notice text = %q", disabled.Text)
	}
	if got := boldTexts(disabled.Text, disabled.Entities); !hasString(got, "Two-Step Verification disabled.") {
		t.Fatalf("disabled notice bold = %v", got)
	}
}

func TestPasswordResetFromPendingSessionAndSweep(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	var logs bytes.Buffer
	log := slog.New(slog.NewTextHandler(&logs, nil))
	d := NewDispatcher(log)
	d.SetStore(st)
	d.SetAPIValidator(nil, func(int32, string) bool { return true })
	d.authzReady.Store(true)
	SetConfigOverride("127.0.0.1", 9442, true)

	u := newTestUser(t, st, "Sweep")
	oldPhone := u.Phone
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=? OR to_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_passwords WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM authorizations WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM revoked_auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, u.ID)
	})

	// Set a password directly.
	algo := &tg.PasswordKdfAlgoSHA256SHA256PBKDF2HMACSHA512iter100000SHA256ModPow{
		Salt1: append(append([]byte(nil), srpBaseSalt1...), 0x01, 0x02, 0x03, 0x04),
		Salt2: srpBaseSalt2, G: srpG, P: srpP,
	}
	verifier := testPasswordVerifier(t, algo, "secret")
	p := database.UserPassword{
		UserID: u.ID, HasPassword: true, SRPID: 7, SRPVerifier: verifier,
		CurrentSalt1: algo.Salt1, CurrentSalt2: algo.Salt2, CurrentG: algo.G, CurrentP: algo.P,
	}
	secret, err := randomBytes(srpHashSize)
	if err != nil {
		t.Fatalf("rand: %v", err)
	}
	p.SRPBSecret = secret
	p.SRPB, err = calcSRPB(secret, verifier)
	if err != nil {
		t.Fatalf("calcSRPB: %v", err)
	}
	if err := st.SaveUserPassword(ctx, p); err != nil {
		t.Fatalf("save password: %v", err)
	}

	// A password_pending session (login flow) may request the 7-day reset through
	// the pre-login gate, and 777000 sends the notice.
	pending := newAuthTestSession(t)
	bindTestAuthorization(t, st, pending, u.ID, true)
	if out := callHandle(t, d, pending, layerx.SymAccountResetPassword, &tg.AccountResetPasswordRequest{}); rpcErrorCode(out) == 401 {
		t.Fatalf("account.resetPassword rejected for pending session: %s", rpcErrorMessage(out))
	}
	reqMsg := lastOfficialMessage(t, st, u.ID)
	if !strings.HasPrefix(reqMsg.Text, "IMPORTANT. Request to reset password.") {
		t.Fatalf("pending reset notice = %q", reqMsg.Text)
	}
	row, _, _ := st.GetUserPassword(ctx, u.ID)
	if row.PendingResetDate == 0 {
		t.Fatal("pending_reset_date not set")
	}

	// Force the 7-day deadline into the past. A fresh resetPassword request
	// clears 2FA while preserving the account and its data.
	row.PendingResetDate = int(time.Now().Add(-time.Minute).Unix())
	if err := st.SaveUserPassword(ctx, row); err != nil {
		t.Fatalf("save expired reset: %v", err)
	}
	if alive, err := st.GetUserByID(ctx, u.ID); err != nil || alive.FirstName == "Deleted Account" {
		t.Fatalf("account deleted before second request: %+v err=%v", alive, err)
	}
	var closedKeys []string
	d.SetConnCloser(func(keys []string) int {
		closedKeys = append(closedKeys, keys...)
		return len(keys)
	})
	resetOut, err := rawAuthCall(t, d, pending, &tg.AccountResetPasswordRequest{})
	if err != nil {
		t.Fatalf("second account.resetPassword: %v", err)
	}
	if _, ok := resetOut.(*tg.AccountResetPasswordOk); !ok {
		t.Fatalf("second account.resetPassword = %T, want AccountResetPasswordOk", resetOut)
	}
	_ = closedKeys
	user, err := st.GetUserByID(ctx, u.ID)
	if err != nil || user.Deleted || user.Phone != oldPhone {
		t.Fatalf("password reset changed account: %+v err=%v", user, err)
	}
	if _, err := st.FindUserByPhone(ctx, oldPhone); err != nil {
		t.Fatalf("phone no longer belongs to original user: %v", err)
	}
	if row, found, err := st.GetUserPassword(ctx, u.ID); err != nil || !found || row.HasPassword || row.PendingResetDate != 0 {
		t.Fatalf("password reset state=%+v found=%v err=%v", row, found, err)
	}
	if _, found, err := st.AuthorizationByKey(ctx, normalizeKeyHex(pending.AuthKey.AuthKeyIDHex())); err != nil || !found {
		t.Fatalf("password reset revoked authorization found=%v err=%v", found, err)
	}
}

func countOfficialNotices(t *testing.T, st *database.Store, userID int64, prefix string) int {
	t.Helper()
	var n int
	if err := st.DB.QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM messages WHERE from_id=? AND to_id=? AND text LIKE ?`,
		OfficialUserID, userID, prefix+"%").Scan(&n); err != nil {
		t.Fatalf("count official notices: %v", err)
	}
	return n
}

func TestTwoStepEnabledNoticeWaitsForEmailConfirmation(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	var logs bytes.Buffer
	log := slog.New(slog.NewTextHandler(&logs, nil))
	d := NewDispatcher(log)
	d.SetStore(st)
	d.SetAPIValidator(nil, func(int32, string) bool { return true })
	d.authzReady.Store(true)
	SetConfigOverride("127.0.0.1", 9442, true)

	d.SetEmailDelivery(EmailDelivery{Sender: &testEmailSender{}})
	u := newTestUser(t, st, "EmailTiming")
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=? OR to_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_passwords WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM authorizations WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM revoked_auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, u.ID)
		_ = st.Redis.Del(ctx,
			"password_email_code:"+fmt.Sprint(u.ID), "password_email_attempts:"+fmt.Sprint(u.ID),
			"password_recovery_code:"+fmt.Sprint(u.ID), "password_recovery_attempts:"+fmt.Sprint(u.ID)).Err()
	})

	sess := newAuthTestSession(t)
	bindTestAuthorization(t, st, sess, u.ID, false)

	// Setting a password with a recovery email returns EMAIL_UNCONFIRMED and must
	// not send the enabled notice yet.
	pwdOut, err := rawAuthCall(t, d, sess, &tg.AccountGetPasswordRequest{})
	if err != nil {
		t.Fatalf("account.getPassword: %v", err)
	}
	_, err = rawAuthCall(t, d, sess, &tg.AccountUpdatePasswordSettingsRequest{
		Password:    &tg.InputCheckPasswordEmpty{},
		NewSettings: testNewPasswordSettings(t, pwdOut.(*tg.AccountPassword), "secret123", "", "bob@example.com"),
	})
	requireAuthRPCError(t, err, 400, "EMAIL_UNCONFIRMED_5")
	if n := countOfficialNotices(t, st, u.ID, "Two-Step Verification enabled."); n != 0 {
		t.Fatalf("enabled notice sent before email confirmation: count=%d", n)
	}

	// Confirming the email code completes the setup and sends the enabled notice.
	out, err := rawAuthCall(t, d, sess, &tg.AccountConfirmPasswordEmailRequest{Code: "22222"})
	if err != nil {
		t.Fatalf("account.confirmPasswordEmail: %v", err)
	}
	if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("confirmPasswordEmail = %T, want BoolTrue", out)
	}
	if n := countOfficialNotices(t, st, u.ID, "Two-Step Verification enabled."); n != 1 {
		t.Fatalf("enabled notice after confirmation count=%d, want 1", n)
	}

	// With a confirmed recovery email the destructive reset is refused; the
	// user must recover through the recovery email instead.
	_, err = rawAuthCall(t, d, sess, &tg.AccountResetPasswordRequest{})
	requireAuthRPCError(t, err, 400, "PASSWORD_RECOVERY_NA")
	if n := countOfficialNotices(t, st, u.ID, "IMPORTANT. Request to reset password."); n != 0 {
		t.Fatalf("reset request notice count=%d, want 0", n)
	}
}

func seedPasswordDirectly(t *testing.T, st *database.Store, userID int64, password string, changedAt int64) {
	t.Helper()
	ctx := context.Background()
	algo := &tg.PasswordKdfAlgoSHA256SHA256PBKDF2HMACSHA512iter100000SHA256ModPow{
		Salt1: append(append([]byte(nil), srpBaseSalt1...), 0x01, 0x02, 0x03, 0x04),
		Salt2: srpBaseSalt2, G: srpG, P: srpP,
	}
	verifier := testPasswordVerifier(t, algo, password)
	p := database.UserPassword{
		UserID: userID, HasPassword: true, SRPID: 7, SRPVerifier: verifier,
		CurrentSalt1: algo.Salt1, CurrentSalt2: algo.Salt2, CurrentG: algo.G, CurrentP: algo.P,
		PasswordChangedAt: changedAt,
	}
	secret, err := randomBytes(srpHashSize)
	if err != nil {
		t.Fatalf("rand: %v", err)
	}
	p.SRPBSecret = secret
	p.SRPB, err = calcSRPB(secret, verifier)
	if err != nil {
		t.Fatalf("calcSRPB: %v", err)
	}
	if err := st.SaveUserPassword(ctx, p); err != nil {
		t.Fatalf("save password: %v", err)
	}
}

func extractConfirmPhoneToken(t *testing.T, text string) string {
	t.Helper()
	idx := strings.Index(text, "/confirmphone?phone=")
	if idx < 0 {
		t.Fatalf("message missing confirmphone link: %q", text)
	}
	link := text[idx:]
	if sp := strings.IndexAny(link, " \n\r\t"); sp >= 0 {
		link = link[:sp]
	}
	if scheme := strings.LastIndex(text[:idx], "https://"); scheme >= 0 {
		link = text[scheme : idx+len(link)]
	}
	u, err := url.Parse(link)
	if err != nil {
		t.Fatalf("parse confirmphone link %q: %v", link, err)
	}
	token := u.Query().Get("hash")
	if len(token) != 64 {
		t.Fatalf("confirmphone token = %q, want 64 hex chars", token)
	}
	return token
}

func TestAccountDeleteDelayedConfirmPhoneFlow(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	var logs bytes.Buffer
	log := slog.New(slog.NewTextHandler(&logs, nil))
	d := NewDispatcher(log)
	d.SetStore(st)
	d.SetAPIValidator(nil, func(int32, string) bool { return true })
	d.authzReady.Store(true)
	SetConfigOverride("127.0.0.1", 9442, true)

	cleanupUser := func(u *database.User) {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=? OR to_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM account_deletion_requests WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_passwords WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM authorizations WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM revoked_auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, u.ID)
	}

	now := time.Now().UTC()
	u := newTestUser(t, st, "DelConfirm")
	t.Cleanup(func() { cleanupUser(u) })
	// Password older than 7 days and recent activity -> delayed deletion.
	seedPasswordDirectly(t, st, u.ID, "secret", now.Add(-30*24*time.Hour).Unix())
	if _, err := st.DB.ExecContext(ctx,
		`UPDATE users SET last_seen_at=?, created_at=? WHERE id=?`,
		now.Unix(), now.Add(-30*24*time.Hour), u.ID); err != nil {
		t.Fatalf("age user: %v", err)
	}

	// Pending login session triggers the delayed deletion.
	pending := newAuthTestSession(t)
	pendingKey := bindTestAuthorization(t, st, pending, u.ID, true)
	_, err := rawAuthCall(t, d, pending, &tg.AccountDeleteAccountRequest{Reason: "Forgot password"})
	requireAuthRPCError(t, err, 420, "2FA_CONFIRM_WAIT_604800")
	msg := lastOfficialMessage(t, st, u.ID)
	if !strings.HasPrefix(msg.Text, "IMPORTANT. Request to reset account.\n\nDear ") ||
		!strings.Contains(msg.Text, "we received a request to delete your BaiGram account from your number ") ||
		!strings.Contains(msg.Text, "You have 7 days to cancel deletion using the link above. If you don't cancel the process within this period, your chats, media, and contacts will be deleted, and your 2-Step Verification password will be reset.") ||
		!strings.Contains(msg.Text, "Note: If you no longer have access to the phone number connected to your account, please go to BaiGram Settings and change your phone number.") ||
		!strings.HasSuffix(msg.Text, "All the best,\nBaiGram") {
		t.Fatalf("deletion notice = %q", msg.Text)
	}
	if bold := boldTexts(msg.Text, msg.Entities); !hasString(bold, "IMPORTANT. Request to reset account.") {
		t.Fatalf("deletion notice bold = %v", bold)
	}
	linkIdx := strings.Index(msg.Text, "/confirmphone?phone=")
	if linkIdx >= 0 {
		if scheme := strings.LastIndex(msg.Text[:linkIdx], "https://"); scheme >= 0 {
			linkIdx = scheme
		}
	}
	if linkIdx < 0 {
		t.Fatalf("deletion notice missing link: %q", msg.Text)
	}
	link := msg.Text[linkIdx:]
	if nl := strings.IndexByte(link, '\n'); nl >= 0 {
		link = link[:nl]
	}
	hasURLEntity := false
	for _, e := range decodeMessageEntities(msg.Entities) {
		if u, ok := e.(*tg.MessageEntityURL); ok {
			off := u.Offset
			if off == noticeUTF16Len(msg.Text[:linkIdx]) && u.Length == noticeUTF16Len(link) {
				hasURLEntity = true
			}
		}
	}
	if !hasURLEntity {
		t.Fatalf("deletion notice missing URL entity for %q", link)
	}
	token := extractConfirmPhoneToken(t, msg.Text)
	digest := database.ConfirmPhoneDigest(token)
	if _, found, err := st.PendingAccountDeletionByHash(ctx, u.ID, digest); err != nil || !found {
		t.Fatalf("pending deletion request found=%v err=%v", found, err)
	}

	// Repeating reports the remaining wait.
	_, err = rawAuthCall(t, d, pending, &tg.AccountDeleteAccountRequest{Reason: "Forgot password"})
	var rpcErr *tgerr.Error
	if !errors.As(err, &rpcErr) || rpcErr.Code != 420 || !strings.HasPrefix(rpcErr.Message, "2FA_CONFIRM_WAIT_") {
		t.Fatalf("second deleteAccount error = %v, want 420 2FA_CONFIRM_WAIT_*", err)
	}

	authSess := newAuthTestSession(t)
	authKey := bindTestAuthorization(t, st, authSess, u.ID, false)

	// Cross-user denial: another user cannot use A's confirmphone token.
	other := newTestUser(t, st, "DelOther")
	t.Cleanup(func() { cleanupUser(other) })
	otherSess := newAuthTestSession(t)
	bindTestAuthorization(t, st, otherSess, other.ID, false)
	_, err = rawAuthCall(t, d, otherSess, &tg.AccountSendConfirmPhoneCodeRequest{Hash: token})
	requireAuthRPCError(t, err, 400, "HASH_INVALID")

	// Invalid token is rejected.
	_, err = rawAuthCall(t, d, authSess, &tg.AccountSendConfirmPhoneCodeRequest{Hash: strings.Repeat("a", 64)})
	requireAuthRPCError(t, err, 400, "HASH_INVALID")

	// Send the confirmphone SMS code.
	out, err := rawAuthCall(t, d, authSess, &tg.AccountSendConfirmPhoneCodeRequest{Hash: token})
	if err != nil {
		t.Fatalf("account.sendConfirmPhoneCode: %v", err)
	}
	sent, ok := out.(*tg.AuthSentCode)
	if !ok || sent.PhoneCodeHash == "" {
		t.Fatalf("sendConfirmPhoneCode = %T %+v", out, out)
	}
	if _, ok := sent.Type.(*tg.AuthSentCodeTypeSMS); !ok {
		t.Fatalf("sent code type = %T, want SMS", sent.Type)
	}
	if !strings.Contains(logs.String(), "confirm phone code") || !strings.Contains(logs.String(), "code=22222") {
		t.Fatalf("confirm phone code not logged: %s", logs.String())
	}

	// Wrong code is rejected.
	_, err = rawAuthCall(t, d, authSess, &tg.AccountConfirmPhoneRequest{
		PhoneCodeHash: sent.PhoneCodeHash, PhoneCode: "00000",
	})
	requireAuthRPCError(t, err, 400, "PHONE_CODE_INVALID")

	// auth.resendCode and auth.cancelCode handle the confirmphone hash.
	rsOut, err := rawAuthCall(t, d, authSess, &tg.AuthResendCodeRequest{
		PhoneNumber: u.Phone, PhoneCodeHash: sent.PhoneCodeHash,
	})
	if err != nil {
		t.Fatalf("auth.resendCode confirmphone: %v", err)
	}
	if rs, ok := rsOut.(*tg.AuthSentCode); !ok || rs.PhoneCodeHash != sent.PhoneCodeHash {
		t.Fatalf("resendCode = %T %+v", rsOut, rsOut)
	}
	ccOut, err := rawAuthCall(t, d, authSess, &tg.AuthCancelCodeRequest{
		PhoneNumber: u.Phone, PhoneCodeHash: sent.PhoneCodeHash,
	})
	if err != nil {
		t.Fatalf("auth.cancelCode confirmphone: %v", err)
	}
	if _, ok := ccOut.(*tg.BoolTrue); !ok {
		t.Fatalf("cancelCode = %T, want BoolTrue", ccOut)
	}
	_, err = rawAuthCall(t, d, authSess, &tg.AccountConfirmPhoneRequest{
		PhoneCodeHash: sent.PhoneCodeHash, PhoneCode: "22222",
	})
	requireAuthRPCError(t, err, 400, "CODE_HASH_INVALID")

	// Issue a fresh code and cancel the pending deletion.
	out, err = rawAuthCall(t, d, authSess, &tg.AccountSendConfirmPhoneCodeRequest{Hash: token})
	if err != nil {
		t.Fatalf("second sendConfirmPhoneCode: %v", err)
	}
	sent = out.(*tg.AuthSentCode)
	// Another user cannot confirm with A's code hash.
	_, err = rawAuthCall(t, d, otherSess, &tg.AccountConfirmPhoneRequest{
		PhoneCodeHash: sent.PhoneCodeHash, PhoneCode: "22222",
	})
	requireAuthRPCError(t, err, 400, "CODE_HASH_INVALID")

	okOut, err := rawAuthCall(t, d, authSess, &tg.AccountConfirmPhoneRequest{
		PhoneCodeHash: sent.PhoneCodeHash, PhoneCode: "22222",
	})
	if err != nil {
		t.Fatalf("account.confirmPhone: %v", err)
	}
	if _, ok := okOut.(*tg.BoolTrue); !ok {
		t.Fatalf("confirmPhone = %T, want BoolTrue", okOut)
	}
	if _, found, err := st.PendingAccountDeletionByHash(ctx, u.ID, digest); err != nil || found {
		t.Fatalf("pending deletion after cancel found=%v err=%v", found, err)
	}
	// The auth key that requested the deletion was revoked; the confirming
	// session and the account survive.
	if _, found, err := st.AuthorizationByKey(ctx, pendingKey); err != nil || found {
		t.Fatalf("requester authorization after cancel found=%v err=%v", found, err)
	}
	if _, found, err := st.AuthorizationByKey(ctx, authKey); err != nil || !found {
		t.Fatalf("confirming authorization after cancel found=%v err=%v", found, err)
	}
	alive, err := st.GetUserByID(ctx, u.ID)
	if err != nil || alive.FirstName == "Deleted Account" {
		t.Fatalf("account deleted after cancel: %+v err=%v", alive, err)
	}
	// The 777000 reset-account message is edited: "❌ Already Canceled" is
	// appended and the confirmation link is no longer a clickable URL entity.
	edited, err := st.GetMessageInConv(ctx, u.ID, OfficialUserID, msg.ID)
	if err != nil {
		t.Fatalf("load edited deletion notice: %v", err)
	}
	if !strings.HasSuffix(edited.Text, "\n\n❌ Already Canceled") {
		t.Fatalf("edited deletion notice = %q", edited.Text)
	}
	for _, e := range decodeMessageEntities(edited.Entities) {
		if _, isURL := e.(*tg.MessageEntityURL); isURL {
			t.Fatalf("edited deletion notice still has URL entity: %+v", e)
		}
	}
}

func TestAccountDeleteDecisionMatrixAndSweep(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	var logs bytes.Buffer
	log := slog.New(slog.NewTextHandler(&logs, nil))
	d := NewDispatcher(log)
	d.SetStore(st)
	d.SetAPIValidator(nil, func(int32, string) bool { return true })
	d.authzReady.Store(true)
	SetConfigOverride("127.0.0.1", 9442, true)

	cleanupUser := func(u *database.User) {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=? OR to_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM account_deletion_requests WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_passwords WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM authorizations WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM revoked_auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, u.ID)
	}
	setUserAge := func(u *database.User, createdAgo, seenAgo time.Duration) {
		now := time.Now().UTC()
		if _, err := st.DB.ExecContext(ctx,
			`UPDATE users SET created_at=?, last_seen_at=? WHERE id=?`,
			now.Add(-createdAgo), now.Add(-seenAgo).Unix(), u.ID); err != nil {
			t.Fatalf("age user: %v", err)
		}
	}
	deleteCall := func(sess *mtp.Session, req *tg.AccountDeleteAccountRequest) (layerx.Out, error) {
		return rawAuthCall(t, d, sess, req)
	}
	expectDeleted := func(u *database.User, oldPhone string) {
		t.Helper()
		deleted, err := st.GetUserByID(ctx, u.ID)
		if err != nil {
			t.Fatalf("load deleted user: %v", err)
		}
		if deleted.FirstName != "Deleted Account" || deleted.Phone == oldPhone {
			t.Fatalf("deleted user = %+v", deleted)
		}
		if _, err := st.FindUserByPhone(ctx, oldPhone); err == nil {
			t.Fatal("old phone still resolves to deleted account")
		}
		var deletedAt int64
		if err := st.DB.QueryRowContext(ctx, `SELECT deleted_at FROM users WHERE id=?`, u.ID).Scan(&deletedAt); err != nil || deletedAt == 0 {
			t.Fatalf("deleted_at = %d err=%v", deletedAt, err)
		}
	}

	now := time.Now().UTC()

	// 1. No 2FA password -> immediate deletion.
	noPwd := newTestUser(t, st, "DelNoPwd")
	t.Cleanup(func() { cleanupUser(noPwd) })
	oldPhone := noPwd.Phone
	s1 := newAuthTestSession(t)
	bindTestAuthorization(t, st, s1, noPwd.ID, false)
	out, err := deleteCall(s1, &tg.AccountDeleteAccountRequest{Reason: "manual"})
	if err != nil {
		t.Fatalf("deleteAccount without 2FA: %v", err)
	}
	if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("deleteAccount without 2FA = %T, want BoolTrue", out)
	}
	expectDeleted(noPwd, oldPhone)

	// 2. Recent password change (< 7 days) -> immediate even if active.
	recentPwd := newTestUser(t, st, "DelRecentPwd")
	t.Cleanup(func() { cleanupUser(recentPwd) })
	oldPhone = recentPwd.Phone
	seedPasswordDirectly(t, st, recentPwd.ID, "secret", now.Add(-2*24*time.Hour).Unix())
	setUserAge(recentPwd, 30*24*time.Hour, time.Minute)
	s2 := newAuthTestSession(t)
	bindTestAuthorization(t, st, s2, recentPwd.ID, false)
	out, err = deleteCall(s2, &tg.AccountDeleteAccountRequest{Reason: "manual"})
	if err != nil {
		t.Fatalf("deleteAccount recent password: %v", err)
	}
	if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("deleteAccount recent password = %T, want BoolTrue", out)
	}
	expectDeleted(recentPwd, oldPhone)

	// 2b. Password_pending login session ("Reset account" on the 2FA screen)
	// with a recently set password must still be delayed 7 days, never deleted
	// immediately.
	pendingUser := newTestUser(t, st, "DelPendingRecent")
	t.Cleanup(func() { cleanupUser(pendingUser) })
	seedPasswordDirectly(t, st, pendingUser.ID, "secret", now.Unix())
	pendingSess := newAuthTestSession(t)
	bindTestAuthorization(t, st, pendingSess, pendingUser.ID, true)
	_, err = deleteCall(pendingSess, &tg.AccountDeleteAccountRequest{Reason: "Forgot password"})
	requireAuthRPCError(t, err, 420, "2FA_CONFIRM_WAIT_604800")
	if alive, err := st.GetUserByID(ctx, pendingUser.ID); err != nil || alive.FirstName == "Deleted Account" {
		t.Fatalf("pending-session reset deleted account immediately: %+v err=%v", alive, err)
	}
	if msg := lastOfficialMessage(t, st, pendingUser.ID); !strings.HasPrefix(msg.Text, "IMPORTANT. Request to reset account.") {
		t.Fatalf("pending-session reset notice = %q", msg.Text)
	}

	// 3. Inactive account (> 7 days since last seen) -> immediate.
	inactive := newTestUser(t, st, "DelInactive")
	t.Cleanup(func() { cleanupUser(inactive) })
	oldPhone = inactive.Phone
	seedPasswordDirectly(t, st, inactive.ID, "secret", now.Add(-30*24*time.Hour).Unix())
	setUserAge(inactive, 30*24*time.Hour, 8*24*time.Hour)
	s3 := newAuthTestSession(t)
	s3Key := bindTestAuthorization(t, st, s3, inactive.ID, false)
	if _, err := st.DB.ExecContext(ctx,
		`UPDATE authorizations SET created_at=DATE_SUB(NOW(), INTERVAL 30 DAY), active_at=DATE_SUB(NOW(), INTERVAL 8 DAY) WHERE auth_key_id=?`,
		s3Key); err != nil {
		t.Fatalf("age authorization: %v", err)
	}
	out, err = deleteCall(s3, &tg.AccountDeleteAccountRequest{Reason: "manual"})
	if err != nil {
		t.Fatalf("deleteAccount inactive: %v", err)
	}
	if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("deleteAccount inactive = %T, want BoolTrue", out)
	}
	expectDeleted(inactive, oldPhone)

	// 4. Old password + recent activity -> delayed; after 7 days a fresh
	// deleteAccount request performs the deletion.
	delayed := newTestUser(t, st, "DelSweep")
	t.Cleanup(func() { cleanupUser(delayed) })
	oldPhone = delayed.Phone
	seedPasswordDirectly(t, st, delayed.ID, "secret", now.Add(-30*24*time.Hour).Unix())
	setUserAge(delayed, 30*24*time.Hour, time.Minute)
	s4 := newAuthTestSession(t)
	bindTestAuthorization(t, st, s4, delayed.ID, false)
	_, err = deleteCall(s4, &tg.AccountDeleteAccountRequest{Reason: "manual"})
	requireAuthRPCError(t, err, 420, "2FA_CONFIRM_WAIT_604800")
	if _, err := st.DB.ExecContext(ctx,
		`UPDATE account_deletion_requests SET execute_at=? WHERE user_id=? AND state='pending'`,
		time.Now().Add(-time.Minute).Unix(), delayed.ID); err != nil {
		t.Fatalf("expire deletion request: %v", err)
	}
	if alive, err := st.GetUserByID(ctx, delayed.ID); err != nil || alive.FirstName == "Deleted Account" {
		t.Fatalf("account deleted before second request: %+v err=%v", alive, err)
	}
	out, err = deleteCall(s4, &tg.AccountDeleteAccountRequest{Reason: "manual"})
	if err != nil {
		t.Fatalf("second deleteAccount after 7 days: %v", err)
	}
	if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("second deleteAccount = %T, want BoolTrue", out)
	}
	expectDeleted(delayed, oldPhone)
	var state, source string
	if err := st.DB.QueryRowContext(ctx,
		`SELECT state FROM account_deletion_requests WHERE user_id=? ORDER BY id DESC LIMIT 1`, delayed.ID).Scan(&state); err != nil {
		t.Fatalf("load request state: %v", err)
	}
	if state != "executed" {
		t.Fatalf("request state = %q, want executed", state)
	}
	if err := st.DB.QueryRowContext(ctx,
		`SELECT deletion_source FROM users WHERE id=?`, delayed.ID).Scan(&source); err != nil {
		t.Fatalf("load deletion_source: %v", err)
	}
	if source != string(database.AccountDeletionManual) {
		t.Fatalf("deletion_source = %q, want %q", source, database.AccountDeletionManual)
	}

	// 5. Valid SRP proof deletes immediately; a wrong one is rejected.
	srpUser := newTestUser(t, st, "DelSRP")
	t.Cleanup(func() { cleanupUser(srpUser) })
	oldPhone = srpUser.Phone
	seedPasswordDirectly(t, st, srpUser.ID, "secret", now.Add(-30*24*time.Hour).Unix())
	setUserAge(srpUser, 30*24*time.Hour, time.Minute)
	s5 := newAuthTestSession(t)
	bindTestAuthorization(t, st, s5, srpUser.ID, false)
	pwdOut, err := rawAuthCall(t, d, s5, &tg.AccountGetPasswordRequest{})
	if err != nil {
		t.Fatalf("account.getPassword: %v", err)
	}
	pwd := pwdOut.(*tg.AccountPassword)
	_, err = deleteCall(s5, &tg.AccountDeleteAccountRequest{
		Reason:   "manual",
		Password: testSRPClientCheck(t, pwd, "wrong"),
	})
	requireAuthRPCError(t, err, 400, "PASSWORD_HASH_INVALID")
	out, err = deleteCall(s5, &tg.AccountDeleteAccountRequest{
		Reason:   "manual",
		Password: testSRPClientCheck(t, pwd, "secret"),
	})
	if err != nil {
		t.Fatalf("deleteAccount with valid SRP: %v", err)
	}
	if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("deleteAccount with valid SRP = %T, want BoolTrue", out)
	}
	expectDeleted(srpUser, oldPhone)
}

func TestCancelPendingLoginAt2FA(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	var logs bytes.Buffer
	log := slog.New(slog.NewTextHandler(&logs, nil))
	d := NewDispatcher(log)
	d.SetStore(st)
	d.SetAPIValidator(nil, func(int32, string) bool { return true })
	d.authzReady.Store(true)
	SetConfigOverride("127.0.0.1", 9442, true)

	u := newTestUser(t, st, "Cancel2FA")
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=? OR to_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_passwords WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM authorizations WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM revoked_auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, u.ID)
	})
	seedPasswordDirectly(t, st, u.ID, "secret", time.Now().Add(-30*24*time.Hour).Unix())

	otherSess := newAuthTestSession(t)

	sess := newAuthTestSession(t)
	keyHex := normalizeKeyHex(sess.AuthKey.AuthKeyIDHex())

	// signIn stops at 2FA: the session must stay unbound (userID 0) and the
	// authorization row is password_pending.
	_, hash, err := st.SaveCode(ctx, u.Phone, true)
	if err != nil {
		t.Fatalf("save code: %v", err)
	}
	_, err = rawAuthCall(t, d, sess, &tg.AuthSignInRequest{
		PhoneNumber: u.Phone, PhoneCodeHash: hash, PhoneCode: "22222",
	})
	requireAuthRPCError(t, err, 401, "SESSION_PASSWORD_NEEDED")
	if got := sess.UserID(); got != 0 {
		t.Fatalf("pending session userID = %d, want 0", got)
	}
	row, found, err := st.AuthorizationByKey(ctx, keyHex)
	if err != nil || !found || !row.PasswordPending {
		t.Fatalf("pending authorization found=%v pending=%v err=%v", found, row.PasswordPending, err)
	}
	var keyRows int
	if err := st.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM auth_keys WHERE auth_key_id=?`, keyHex).Scan(&keyRows); err != nil || keyRows != 1 {
		t.Fatalf("auth_keys rows = %d err=%v, want 1", keyRows, err)
	}

	otherKey := bindTestAuthorization(t, st, otherSess, u.ID, false)

	// Cancel the login flow: auth.logOut keeps the pending authorization as an
	// incomplete login (device list "Incomplete login" section), keeps the auth
	// key valid for an immediate re-login and notifies the other devices via 777000.
	out, err := rawAuthCall(t, d, sess, &tg.AuthLogOutRequest{})
	if err != nil {
		t.Fatalf("auth.logOut on pending session: %v", err)
	}
	if _, ok := out.(*tg.AuthLoggedOut); !ok {
		t.Fatalf("auth.logOut = %T, want AuthLoggedOut", out)
	}
	row, found, err = st.AuthorizationByKey(ctx, keyHex)
	if err != nil || !found || !row.PasswordPending {
		t.Fatalf("incomplete login after cancel found=%v pending=%v err=%v", found, row.PasswordPending, err)
	}
	if err := st.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM auth_keys WHERE auth_key_id=?`, keyHex).Scan(&keyRows); err != nil || keyRows != 1 {
		t.Fatalf("auth_keys rows after cancel = %d err=%v, want 1", keyRows, err)
	}
	var revoked int
	if err := st.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM revoked_auth_keys WHERE auth_key_id=?`, keyHex).Scan(&revoked); err != nil || revoked != 0 {
		t.Fatalf("revoked_auth_keys rows after cancel = %d err=%v, want 0", revoked, err)
	}
	notice := lastOfficialMessage(t, st, u.ID)
	if !strings.HasPrefix(notice.Text, "Incomplete login attempt. Dear ") ||
		!strings.Contains(notice.Text, "Device: ") || !strings.Contains(notice.Text, "Location: ") ||
		!strings.Contains(notice.Text, "The code was entered correctly, but no correct password was given.") {
		t.Fatalf("incomplete login notice = %q", notice.Text)
	}
	if bold := boldTexts(notice.Text, notice.Entities); !hasString(bold, "Incomplete login attempt.") {
		t.Fatalf("incomplete login notice bold = %v", bold)
	}
	// The other device's device list reports the pending session as an
	// incomplete login (password_pending=true) so the client shows its
	// "Incomplete login" section.
	authzOut, err := rawAuthCall(t, d, otherSess, &tg.AccountGetAuthorizationsRequest{})
	if err != nil {
		t.Fatalf("account.getAuthorizations: %v", err)
	}
	authzList, ok := authzOut.(*tg.AccountAuthorizations)
	if !ok {
		t.Fatalf("account.getAuthorizations = %T", authzOut)
	}
	incomplete := 0
	for _, a := range authzList.Authorizations {
		if a.PasswordPending {
			incomplete++
		}
	}
	if incomplete != 1 {
		t.Fatalf("incomplete login entries = %d, want 1", incomplete)
	}

	// The notice is visible to the other authorized device, not to the pending key.
	if got, err := st.GetHistoryPage(database.WithMessageAuthKey(ctx, otherKey), u.ID, OfficialUserID, 0, 0, 0, 10); err != nil || len(got) != 1 {
		t.Fatalf("other device history = %d msgs err=%v, want 1", len(got), err)
	}
	if got, err := st.GetHistoryPage(database.WithMessageAuthKey(ctx, keyHex), u.ID, OfficialUserID, 0, 0, 0, 10); err != nil || len(got) != 0 {
		t.Fatalf("pending key history = %d msgs err=%v, want 0", len(got), err)
	}
	// Repeated logout is idempotent and does not spam a second notice.
	out, err = rawAuthCall(t, d, sess, &tg.AuthLogOutRequest{})
	if err != nil {
		t.Fatalf("second auth.logOut on pending session: %v", err)
	}
	if _, ok := out.(*tg.AuthLoggedOut); !ok {
		t.Fatalf("second auth.logOut = %T, want AuthLoggedOut", out)
	}
	var notices int
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM messages WHERE from_id=? AND to_id=? AND text LIKE 'Incomplete login attempt.%'`,
		OfficialUserID, u.ID).Scan(&notices); err != nil || notices != 1 {
		t.Fatalf("incomplete login notices = %d err=%v, want 1", notices, err)
	}
	if err := st.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM auth_keys WHERE auth_key_id=?`, keyHex).Scan(&keyRows); err != nil || keyRows != 1 {
		t.Fatalf("auth_keys rows after second cancel = %d err=%v, want 1", keyRows, err)
	}

	// The same auth key can log in again and pass 2FA normally.
	_, hash, err = st.SaveCode(ctx, u.Phone, true)
	if err != nil {
		t.Fatalf("save second code: %v", err)
	}
	_, err = rawAuthCall(t, d, sess, &tg.AuthSignInRequest{
		PhoneNumber: u.Phone, PhoneCodeHash: hash, PhoneCode: "22222",
	})
	requireAuthRPCError(t, err, 401, "SESSION_PASSWORD_NEEDED")
	if got := sess.UserID(); got != 0 {
		t.Fatalf("pending session userID after re-login = %d, want 0", got)
	}
	pwdOut, err := rawAuthCall(t, d, sess, &tg.AccountGetPasswordRequest{})
	if err != nil {
		t.Fatalf("account.getPassword on pending session: %v", err)
	}
	authOut, err := rawAuthCall(t, d, sess, &tg.AuthCheckPasswordRequest{
		Password: testSRPClientCheck(t, pwdOut.(*tg.AccountPassword), "secret"),
	})
	if err != nil {
		t.Fatalf("auth.checkPassword: %v", err)
	}
	if _, ok := authOut.(*tg.AuthAuthorization); !ok {
		t.Fatalf("auth.checkPassword = %T, want AuthAuthorization", authOut)
	}
	if got := sess.UserID(); got != u.ID {
		t.Fatalf("session userID after checkPassword = %d, want %d", got, u.ID)
	}
	row, found, err = st.AuthorizationByKey(ctx, keyHex)
	if err != nil || !found || row.PasswordPending {
		t.Fatalf("authorization after checkPassword found=%v pending=%v err=%v", found, row.PasswordPending, err)
	}
}

// A login abandoned at the 2FA step leaves the auth key password_pending. The
// client reuses that key when the user goes back and logs into another account;
// the new signIn must take over the pending key instead of failing with
// AUTH_KEY_UNREGISTERED, while completed authorizations stay protected.
func TestPendingLoginKeyReusedForAnotherAccount(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	d := NewDispatcher(slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
	d.SetStore(st)
	d.SetAPIValidator(nil, func(int32, string) bool { return true })
	d.authzReady.Store(true)
	SetConfigOverride("127.0.0.1", 9442, true)

	a := newTestUser(t, st, "PendingOwner")
	b := newTestUser(t, st, "PendingNext")
	t.Cleanup(func() {
		for _, id := range []int64{a.ID, b.ID} {
			_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=? OR to_id=?`, id, id)
			_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_passwords WHERE user_id=?`, id)
			_, _ = st.DB.ExecContext(ctx, `DELETE FROM authorizations WHERE user_id=?`, id)
			_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_keys WHERE user_id=?`, id)
			_, _ = st.DB.ExecContext(ctx, `DELETE FROM revoked_auth_keys WHERE user_id=?`, id)
			_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, id)
		}
	})
	seedPasswordDirectly(t, st, a.ID, "secret", time.Now().Add(-30*24*time.Hour).Unix())

	sess := newAuthTestSession(t)
	keyHex := normalizeKeyHex(sess.AuthKey.AuthKeyIDHex())

	_, hash, err := st.SaveCode(ctx, a.Phone, true)
	if err != nil {
		t.Fatalf("save code a: %v", err)
	}
	_, err = rawAuthCall(t, d, sess, &tg.AuthSignInRequest{
		PhoneNumber: a.Phone, PhoneCodeHash: hash, PhoneCode: "22222",
	})
	requireAuthRPCError(t, err, 401, "SESSION_PASSWORD_NEEDED")
	row, found, err := st.AuthorizationByKey(ctx, keyHex)
	if err != nil || !found || row.UserID != a.ID || !row.PasswordPending {
		t.Fatalf("pending row found=%v user=%d pending=%v err=%v", found, row.UserID, row.PasswordPending, err)
	}

	// Same client key, new account, no logout in between.
	_, hash, err = st.SaveCode(ctx, b.Phone, true)
	if err != nil {
		t.Fatalf("save code b: %v", err)
	}
	out, err := rawAuthCall(t, d, sess, &tg.AuthSignInRequest{
		PhoneNumber: b.Phone, PhoneCodeHash: hash, PhoneCode: "22222",
	})
	if err != nil {
		t.Fatalf("signIn b on pending key: %v", err)
	}
	if _, ok := out.(*tg.AuthAuthorization); !ok {
		t.Fatalf("signIn b = %T, want AuthAuthorization", out)
	}
	if got := sess.UserID(); got != b.ID {
		t.Fatalf("session userID = %d, want %d", got, b.ID)
	}
	row, found, err = st.AuthorizationByKey(ctx, keyHex)
	if err != nil || !found || row.UserID != b.ID || row.PasswordPending {
		t.Fatalf("rebound row found=%v user=%d pending=%v err=%v", found, row.UserID, row.PasswordPending, err)
	}
	var keyOwner int64
	if err := st.DB.QueryRowContext(ctx, `SELECT user_id FROM auth_keys WHERE auth_key_id=?`, keyHex).Scan(&keyOwner); err != nil || keyOwner != b.ID {
		t.Fatalf("auth_keys owner = %d err=%v, want %d", keyOwner, err, b.ID)
	}

	// Completed authorization still refuses to rebind to another user.
	if _, hash, err = st.SaveCode(ctx, a.Phone, true); err != nil {
		t.Fatalf("save code a2: %v", err)
	}
	_, err = rawAuthCall(t, d, sess, &tg.AuthSignInRequest{
		PhoneNumber: a.Phone, PhoneCodeHash: hash, PhoneCode: "22222",
	})
	requireAuthRPCError(t, err, 401, "AUTH_KEY_UNREGISTERED")
}

// A pending authorization restored with a non-zero session userID (e.g. from an
// older binding) must still take the pending logout branch: keep the row as an
// incomplete login and notify other devices instead of deleting the auth key.
func TestPendingLogoutBranchesOnStoredRow(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	d := NewDispatcher(slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
	d.SetStore(st)
	d.SetAPIValidator(nil, func(int32, string) bool { return true })
	d.authzReady.Store(true)
	SetConfigOverride("127.0.0.1", 9442, true)

	u := newTestUser(t, st, "PendingLogout")
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=? OR to_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_passwords WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM authorizations WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM revoked_auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, u.ID)
	})
	seedPasswordDirectly(t, st, u.ID, "secret", time.Now().Add(-30*24*time.Hour).Unix())

	otherSess := newAuthTestSession(t)
	bindTestAuthorization(t, st, otherSess, u.ID, false)

	sess := newAuthTestSession(t)
	keyHex := bindTestAuthorization(t, st, sess, u.ID, true)
	// Simulate a stale restore that set the pending session's userID.
	sess.SetUserID(u.ID)

	out, err := rawAuthCall(t, d, sess, &tg.AuthLogOutRequest{})
	if err != nil {
		t.Fatalf("auth.logOut pending row: %v", err)
	}
	if _, ok := out.(*tg.AuthLoggedOut); !ok {
		t.Fatalf("auth.logOut = %T, want AuthLoggedOut", out)
	}
	row, found, err := st.AuthorizationByKey(ctx, keyHex)
	if err != nil || !found || !row.PasswordPending {
		t.Fatalf("pending row after logout found=%v pending=%v err=%v", found, row.PasswordPending, err)
	}
	var revoked int
	if err := st.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM revoked_auth_keys WHERE auth_key_id=?`, keyHex).Scan(&revoked); err != nil || revoked != 0 {
		t.Fatalf("pending key tombstoned on logout: revoked=%d err=%v", revoked, err)
	}
	if notice := lastOfficialMessage(t, st, u.ID); !strings.HasPrefix(notice.Text, "Incomplete login attempt.") {
		t.Fatalf("incomplete login notice = %q", notice.Text)
	}
}

func TestPasswordErrorStringsAndEmailOnly(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	d := NewDispatcher(slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
	d.SetStore(st)
	d.SetAPIValidator(nil, func(int32, string) bool { return true })
	d.authzReady.Store(true)
	SetConfigOverride("127.0.0.1", 9442, true)

	u := newTestUser(t, st, "PwdErrs")
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=? OR to_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_passwords WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM authorizations WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM revoked_auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, u.ID)
	})
	sess := newAuthTestSession(t)
	bindTestAuthorization(t, st, sess, u.ID, false)

	// Email-only settings on a password-less account are rejected.
	var emailOnly tg.AccountPasswordInputSettings
	emailOnly.SetEmail("bob@example.com")
	_, err := rawAuthCall(t, d, sess, &tg.AccountUpdatePasswordSettingsRequest{
		Password:    &tg.InputCheckPasswordEmpty{},
		NewSettings: emailOnly,
	})
	requireAuthRPCError(t, err, 400, "NEW_SETTINGS_EMPTY")

	// Cancelling when no recovery email confirmation is pending.
	_, err = rawAuthCall(t, d, sess, &tg.AccountCancelPasswordEmailRequest{})
	requireAuthRPCError(t, err, 400, "EMAIL_HASH_EXPIRED")

	// Resetting an account without a 2FA password.
	_, err = rawAuthCall(t, d, sess, &tg.AccountResetPasswordRequest{})
	requireAuthRPCError(t, err, 400, "PASSWORD_EMPTY")

	// confirmPhone uses CODE_HASH_INVALID for an unknown code hash.
	_, err = rawAuthCall(t, d, sess, &tg.AccountConfirmPhoneRequest{
		PhoneCodeHash: strings.Repeat("a", 32), PhoneCode: "22222",
	})
	requireAuthRPCError(t, err, 400, "CODE_HASH_INVALID")
	_, err = rawAuthCall(t, d, sess, &tg.AccountConfirmPhoneRequest{
		PhoneCodeHash: strings.Repeat("a", 32), PhoneCode: "",
	})
	requireAuthRPCError(t, err, 400, "PHONE_CODE_EMPTY")
}

func TestSignUpDoesNotBypass2FA(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	d := NewDispatcher(slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
	d.SetStore(st)
	d.SetAPIValidator(nil, func(int32, string) bool { return true })
	d.authzReady.Store(true)
	SetConfigOverride("127.0.0.1", 9442, true)

	phone := fmt.Sprintf("+86138%08d", randomPhoneSuffix(t))
	sess := newAuthTestSession(t)
	sender := &testEmailSender{}
	d.SetEmailDelivery(EmailDelivery{LoginEnabled: true, RequireSetup: true, Sender: sender})
	sign := signupPhoneChallenge(t, d, sess, phone, fmt.Sprintf("race%d@example.invalid", randomPhoneSuffix(t)), func() string { return sender.last.Code })
	out, err := rawAuthCall(t, d, sess, sign)
	if err != nil {
		t.Fatalf("signIn unregistered: %v", err)
	}
	if _, ok := out.(*tg.AuthAuthorizationSignUpRequired); !ok {
		t.Fatalf("signIn unregistered = %T, want SignUpRequired", out)
	}

	// Between signIn and signUp the phone gets registered with 2FA enabled.
	u, err := st.CreateUser(ctx, phone, "Race", "Owner")
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	keyHex := normalizeKeyHex(sess.AuthKey.AuthKeyIDHex())
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=? OR to_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_passwords WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM authorizations WHERE auth_key_id=?`, keyHex)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_keys WHERE auth_key_id=?`, keyHex)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM revoked_auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, u.ID)
	})
	seedPasswordDirectly(t, st, u.ID, "secret", time.Now().Add(-30*24*time.Hour).Unix())

	_, err = rawAuthCall(t, d, sess, &tg.AuthSignUpRequest{
		PhoneNumber: phone, PhoneCodeHash: sign.PhoneCodeHash, FirstName: "Race", LastName: "Owner",
	})
	requireAuthRPCError(t, err, 400, "PHONE_CODE_EXPIRED")
	if got := sess.UserID(); got != 0 {
		t.Fatalf("session userID after signUp on 2FA account = %d, want 0", got)
	}
	if _, found, err := st.AuthorizationByKey(ctx, keyHex); err != nil || found {
		t.Fatal("a signup race must not create any authorization for the existing account")
	}
	if enabled, err := st.HasUserPassword(ctx, u.ID); err != nil || !enabled {
		t.Fatal("signup race changed the existing account's password requirement")
	}
}

func TestDeleteAccountUsesAuthorizationActivity(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	d := NewDispatcher(slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
	d.SetStore(st)
	d.SetAPIValidator(nil, func(int32, string) bool { return true })
	d.authzReady.Store(true)
	SetConfigOverride("127.0.0.1", 9442, true)

	u := newTestUser(t, st, "AuthActive")
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=? OR to_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM account_deletion_requests WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_passwords WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM authorizations WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM revoked_auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, u.ID)
	})
	seedPasswordDirectly(t, st, u.ID, "secret", time.Now().Add(-30*24*time.Hour).Unix())
	// users.last_seen_at is stale, but the live authorization was active now.
	if _, err := st.DB.ExecContext(ctx,
		`UPDATE users SET last_seen_at=?, created_at=? WHERE id=?`,
		time.Now().Add(-8*24*time.Hour).Unix(), time.Now().Add(-30*24*time.Hour), u.ID); err != nil {
		t.Fatalf("age user: %v", err)
	}
	sess := newAuthTestSession(t)
	bindTestAuthorization(t, st, sess, u.ID, false)
	_, err := rawAuthCall(t, d, sess, &tg.AccountDeleteAccountRequest{Reason: "manual"})
	requireAuthRPCError(t, err, 420, "2FA_CONFIRM_WAIT_604800")
	if alive, gerr := st.GetUserByID(ctx, u.ID); gerr != nil || alive.FirstName == "Deleted Account" {
		t.Fatalf("active account deleted immediately: %+v err=%v", alive, gerr)
	}
}

func TestPendingExpiryDefaultTTL(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	d := NewDispatcher(slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
	d.SetStore(st)
	d.SetAPIValidator(nil, func(int32, string) bool { return true })
	d.authzReady.Store(true)
	SetConfigOverride("127.0.0.1", 9442, true)

	u := newTestUser(t, st, "PendTTL")
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=? OR to_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_passwords WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM authorizations WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM revoked_auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, u.ID)
	})
	seedPasswordDirectly(t, st, u.ID, "secret", time.Now().Add(-30*24*time.Hour).Unix())
	sess := newAuthTestSession(t)
	keyHex := bindTestAuthorization(t, st, sess, u.ID, true)
	if _, err := st.DB.ExecContext(ctx,
		`UPDATE authorizations SET created_at=DATE_SUB(NOW(), INTERVAL 25 HOUR) WHERE auth_key_id=?`, keyHex); err != nil {
		t.Fatalf("backdate pending: %v", err)
	}
	_, err := rawAuthCall(t, d, sess, &tg.AccountGetPasswordRequest{})
	requireAuthRPCError(t, err, 401, "AUTH_KEY_UNREGISTERED")
	if _, found, err := st.AuthorizationByKey(ctx, keyHex); err != nil || found {
		t.Fatalf("expired pending row found=%v err=%v, want deleted", found, err)
	}
}

func TestCheckPasswordFlood(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	d := NewDispatcher(slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
	d.SetStore(st)
	d.SetAPIValidator(nil, func(int32, string) bool { return true })
	d.authzReady.Store(true)
	SetConfigOverride("127.0.0.1", 9442, true)

	u := newTestUser(t, st, "PwdFlood")
	sess := newAuthTestSession(t)
	keyHex := normalizeKeyHex(sess.AuthKey.AuthKeyIDHex())
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=? OR to_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_passwords WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM authorizations WHERE auth_key_id=?`, keyHex)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_keys WHERE auth_key_id=?`, keyHex)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM revoked_auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, u.ID)
		_ = st.Redis.Del(ctx, "auth:check_password:key:"+keyHex).Err()
	})
	seedPasswordDirectly(t, st, u.ID, "secret", time.Now().Add(-30*24*time.Hour).Unix())
	bindTestAuthorization(t, st, sess, u.ID, true)

	pwdOut, err := rawAuthCall(t, d, sess, &tg.AccountGetPasswordRequest{})
	if err != nil {
		t.Fatalf("account.getPassword: %v", err)
	}
	wrong := testSRPClientCheck(t, pwdOut.(*tg.AccountPassword), "wrong")
	for i := 0; i < 10; i++ {
		_, err = rawAuthCall(t, d, sess, &tg.AuthCheckPasswordRequest{Password: wrong})
		requireAuthRPCError(t, err, 400, "PASSWORD_HASH_INVALID")
	}
	_, err = rawAuthCall(t, d, sess, &tg.AuthCheckPasswordRequest{Password: wrong})
	requireAuthRPCError(t, err, 429, "FLOOD_WAIT_60")
}

func TestCompletePasswordSignInAlreadyPromoted(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	d := NewDispatcher(slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
	d.SetStore(st)
	d.SetAPIValidator(nil, func(int32, string) bool { return true })
	d.authzReady.Store(true)
	SetConfigOverride("127.0.0.1", 9442, true)

	u := newTestUser(t, st, "Promoted")
	sess := newAuthTestSession(t)
	keyHex := normalizeKeyHex(sess.AuthKey.AuthKeyIDHex())
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=? OR to_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_passwords WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM authorizations WHERE auth_key_id=?`, keyHex)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_keys WHERE auth_key_id=?`, keyHex)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM revoked_auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, u.ID)
	})
	seedPasswordDirectly(t, st, u.ID, "secret", time.Now().Add(-30*24*time.Hour).Unix())
	bindTestAuthorization(t, st, sess, u.ID, true)
	if _, err := st.CompleteAuthorizationPassword(ctx, keyHex, u.ID); err != nil {
		t.Fatalf("winner promote: %v", err)
	}
	ident := passwordFlowIdentity{UserID: u.ID, KeyHex: keyHex, Pending: true}
	if err := d.completePasswordSignIn(ctx, st, ident); err != nil {
		t.Fatalf("loser completePasswordSignIn: %v", err)
	}
	e, ok := d.authzFor(keyHex)
	if !ok || e.userID != u.ID || e.passwordPending {
		t.Fatalf("authz cache after concurrent promotion = %+v ok=%v", e, ok)
	}
}

func TestPendingLogoutBlocksPromotionAndAllowsQRExport(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	d := NewDispatcher(slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
	d.SetStore(st)
	d.SetAPIValidator(nil, func(int32, string) bool { return true })
	d.authzReady.Store(true)
	SetConfigOverride("127.0.0.1", 9442, true)

	u := newTestUser(t, st, "QRCancel")
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=? OR to_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_passwords WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM authorizations WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM revoked_auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, u.ID)
	})
	seedPasswordDirectly(t, st, u.ID, "secret", time.Now().Add(-30*24*time.Hour).Unix())
	requester := newAuthTestSession(t)
	targetKey := normalizeKeyHex(requester.AuthKey.AuthKeyIDHex())
	t.Cleanup(func() { _ = st.Redis.Del(ctx, "auth:export_login_token:"+targetKey).Err() })

	exported, err := rawAuthCall(t, d, requester, &tg.AuthExportLoginTokenRequest{APIID: 2040, APIHash: "test"})
	if err != nil {
		t.Fatalf("exportLoginToken: %v", err)
	}
	tok := exported.(*tg.AuthLoginToken)
	scanner := newAuthTestSession(t)
	scanner.SetUserID(u.ID)
	seedAuthorization(t, st, u.ID, normalizeKeyHex(scanner.AuthKey.AuthKeyIDHex()), "Scanner", 0, false)
	if _, err := rawAuthCall(t, d, scanner, &tg.AuthAcceptLoginTokenRequest{Token: tok.Token}); err != nil {
		t.Fatalf("acceptLoginToken: %v", err)
	}
	// Cancel the pending QR login via auth.logOut.
	out, err := rawAuthCall(t, d, requester, &tg.AuthLogOutRequest{})
	if err != nil {
		t.Fatalf("auth.logOut pending QR: %v", err)
	}
	if _, ok := out.(*tg.AuthLoggedOut); !ok {
		t.Fatalf("auth.logOut = %T", out)
	}
	row, found, err := st.AuthorizationByKey(ctx, targetKey)
	if err != nil || !found || !row.PasswordPending || !row.PendingCancelled {
		t.Fatalf("pending row after cancel found=%v pending=%v cancelled=%v err=%v", found, row.PasswordPending, row.PendingCancelled, err)
	}
	// The cancelled pending login can no longer be promoted.
	_, err = rawAuthCall(t, d, requester, &tg.AccountGetPasswordRequest{})
	requireAuthRPCError(t, err, 401, "AUTH_KEY_UNREGISTERED")
	// A fresh QR login can be exported on the same key.
	fresh, err := rawAuthCall(t, d, requester, &tg.AuthExportLoginTokenRequest{APIID: 2040, APIHash: "test"})
	if err != nil {
		t.Fatalf("fresh exportLoginToken after cancel: %v", err)
	}
	if _, ok := fresh.(*tg.AuthLoginToken); !ok {
		t.Fatalf("fresh exportLoginToken = %T, want AuthLoginToken", fresh)
	}
}

func TestRecoverPasswordEmailOnlyRejected(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	d := NewDispatcher(slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
	d.SetStore(st)
	d.SetAPIValidator(nil, func(int32, string) bool { return true })
	d.authzReady.Store(true)
	SetConfigOverride("127.0.0.1", 9442, true)

	u := newTestUser(t, st, "RecEmail")
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=? OR to_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_passwords WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM authorizations WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM revoked_auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, u.ID)
		_ = st.Redis.Del(ctx, "password_recovery_code:"+fmt.Sprint(u.ID), "password_recovery_attempts:"+fmt.Sprint(u.ID)).Err()
	})
	seedPasswordDirectly(t, st, u.ID, "secret", time.Now().Add(-30*24*time.Hour).Unix())
	p, _, err := st.GetUserPassword(ctx, u.ID)
	if err != nil {
		t.Fatalf("load password: %v", err)
	}
	p.RecoveryEmail = "bob@example.com"
	p.EmailConfirmed = true
	if err := st.SaveUserPassword(ctx, p); err != nil {
		t.Fatalf("save recovery email: %v", err)
	}
	if _, err := st.SavePasswordRecoveryCode(ctx, u.ID, true); err != nil {
		t.Fatalf("save recovery code: %v", err)
	}
	sess := newAuthTestSession(t)
	bindTestAuthorization(t, st, sess, u.ID, false)

	req := &tg.AuthRecoverPasswordRequest{Code: "22222"}
	var settings tg.AccountPasswordInputSettings
	settings.SetEmail("new@example.com")
	req.SetNewSettings(settings)
	_, err = rawAuthCall(t, d, sess, req)
	requireAuthRPCError(t, err, 400, "NEW_SETTINGS_INVALID")
	after, _, err := st.GetUserPassword(ctx, u.ID)
	if err != nil {
		t.Fatalf("reload password: %v", err)
	}
	if !after.HasPassword || after.RecoveryEmail != "bob@example.com" {
		t.Fatalf("email-only recoverPassword changed settings: hasPassword=%v email=%q", after.HasPassword, after.RecoveryEmail)
	}
}

func TestLogoutUnregisteredKeyReturns401(t *testing.T) {
	st := openTestStore(t)
	d := NewDispatcher(slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
	d.SetStore(st)
	d.SetAPIValidator(nil, func(int32, string) bool { return true })
	d.authzReady.Store(true)
	SetConfigOverride("127.0.0.1", 9442, true)
	sess := newAuthTestSession(t)
	_, err := rawAuthCall(t, d, sess, &tg.AuthLogOutRequest{})
	requireAuthRPCError(t, err, 401, "AUTH_KEY_UNREGISTERED")
}

func TestUserTLDeletedFlag(t *testing.T) {
	u := userTLVisible(&database.User{ID: 123, FirstName: "Deleted Account", Deleted: true}, false, false, nil)
	if !u.GetDeleted() {
		t.Fatal("deleted account TL user missing deleted flag")
	}
}

func TestLinkBaseTrimsTrailingPlus(t *testing.T) {
	prev := linkBase()
	SetLinkBase("https://example.org/+/")
	if got := linkBase(); got != "https://example.org" {
		t.Fatalf("linkBase = %q, want https://example.org", got)
	}
	SetLinkBase(prev)
}
