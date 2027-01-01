package rpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
	"github.com/Monster-Box/Baigram/otpdelivery"
)

// Exercise the wire decoder, authorization gate and result encoder together.
// Use explicitly selected loopback test stores and an in-memory email sender.
func emailTestDispatcher(t *testing.T) (*Dispatcher, *testEmailSender, *bytes.Buffer) {
	t.Helper()
	cfg := testStoreConfig()
	if !strings.HasSuffix(os.Getenv("MYSQL_TEST_DATABASE"), "_test") ||
		!net.ParseIP(cfg.MySQLHost).IsLoopback() || !net.ParseIP(cfg.RedisHost).IsLoopback() ||
		os.Getenv("MYSQL_PORT") == "" || os.Getenv("REDIS_PORT") == "" {
		t.Skip("requires isolated loopback MYSQL_TEST_DATABASE, MYSQL_PORT and REDIS_PORT")
	}
	st, err := database.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	logs := new(bytes.Buffer)
	d := NewDispatcher(slog.New(slog.NewTextHandler(logs, nil)))
	t.Cleanup(d.Close)
	d.SetStore(st)
	d.SetAPIValidator(nil, func(int32, string) bool { return true })
	d.authzReady.Store(true)
	sender := &testEmailSender{}
	d.SetEmailDelivery(EmailDelivery{LoginEnabled: true, RequireSetup: true, Sender: sender})
	return d, sender, logs
}

func emailRPC(t *testing.T, d *Dispatcher, sess *mtp.Session, sym layerx.Sym, req bin.Object, result bin.Decoder) {
	t.Helper()
	out := callHandle(t, d, sess, sym, req)
	if len(out) < 16 || rpcErrorCode(out) != 0 {
		t.Fatalf("%s failed: %d %s", layerx.SymName(sym), rpcErrorCode(out), rpcErrorMessage(out))
	}
	if err := result.Decode(&bin.Buffer{Buf: out[12:]}); err != nil {
		t.Fatalf("%s result: %v", layerx.SymName(sym), err)
	}
}

func emailRPCFailure(t *testing.T, d *Dispatcher, sess *mtp.Session, sym layerx.Sym, req bin.Object, code int32, msg string) {
	t.Helper()
	out := callHandle(t, d, sess, sym, req)
	if rpcErrorCode(out) != code || rpcErrorMessage(out) != msg {
		t.Fatalf("%s returned %d %q, want %d %q", layerx.SymName(sym), rpcErrorCode(out), rpcErrorMessage(out), code, msg)
	}
}

func emailSignIn(phone, hash, code string) *tg.AuthSignInRequest {
	req := &tg.AuthSignInRequest{PhoneNumber: phone, PhoneCodeHash: hash}
	req.SetEmailVerification(&tg.EmailVerificationCode{Code: code})
	return req
}

func TestHandleManagedWebhook(t *testing.T) {
	signupTestMode(t, true)
	d, _, logs := emailTestDispatcher(t)
	route := otpdelivery.WebhookConfig{URL: "https://example.test/otp", TimeoutSeconds: 5}
	var loadErr error
	cfg, err := NewManagedEmailDelivery(func(k, fallback string) string {
		if k == "LOGIN_EMAIL_ENABLE" || k == "LOGIN_EMAIL_REQUIRE_SETUP" {
			return "true"
		}
		return fallback
	}, func(context.Context) (otpdelivery.WebhookConfig, error) { return route, loadErr })
	if err != nil || cfg.Sender != nil {
		t.Fatal("expected admin-managed delivery without static SMTP")
	}
	d.SetEmailDelivery(cfg)
	sess := newAuthTestSession(t)
	sess.SetLastIP("192.0.2.16")
	phone := fmt.Sprintf("86139%08d", randomPhoneSuffix(t))
	req := &tg.AuthSendCodeRequest{PhoneNumber: phone, APIID: 2040, APIHash: "test"}
	emailRPCFailure(t, d, sess, layerx.SymAuthSendCode, req, 406, "SEND_CODE_UNAVAILABLE")

	// With setup required, sendCode only issues a marker. It does not make
	// a delivery request. Toggle the route on the same running dispatcher.
	route.Enabled = true
	req.PhoneNumber = fmt.Sprintf("86138%08d", randomPhoneSuffix(t))
	var sent tg.AuthSentCode
	emailRPC(t, d, sess, layerx.SymAuthSendCode, req, &sent)
	if _, ok := sent.Type.(*tg.AuthSentCodeTypeSetUpEmailRequired); !ok {
		t.Fatal("expected a setup marker, never a fallback phone code")
	}
	verify := &tg.AccountSendVerifyEmailCodeRequest{
		Purpose: &tg.EmailVerifyPurposeLoginSetup{PhoneNumber: req.PhoneNumber, PhoneCodeHash: sent.PhoneCodeHash},
		Email:   "setup@example.invalid",
	}
	route.Enabled = false
	emailRPCFailure(t, d, sess, layerx.SymAccountSendVerifyEmailCode, verify, 400, "EMAIL_NOT_ALLOWED")
	loadErr = errors.New("sensitive database details")
	emailRPCFailure(t, d, sess, layerx.SymAccountSendVerifyEmailCode, verify, 400, "EMAIL_NOT_ALLOWED")
	if !strings.Contains(logs.String(), "settings unavailable") || strings.Contains(logs.String(), loadErr.Error()) {
		t.Fatal("settings read failure was not safely reported")
	}
}

func TestHandleLoginEmailSignup(t *testing.T) {
	signupTestMode(t, true)
	for _, api := range []int32{2040, 6} {
		t.Run((mtp.DeviceInfo{APID: api}).ClientType(), func(t *testing.T) {
			d, sender, logs := emailTestDispatcher(t)
			sess := newAuthTestSession(t)
			sess.SetDeviceInfo(mtp.DeviceInfo{APID: api})
			sess.SetLastIP("192.0.2.10")
			suffix := randomPhoneSuffix(t)
			phone := fmt.Sprintf("86139%08d", suffix)
			email := fmt.Sprintf("start%d@example.invalid", suffix)
			var sent tg.AuthSentCode
			emailRPC(t, d, sess, layerx.SymAuthSendCode, &tg.AuthSendCodeRequest{PhoneNumber: phone, APIID: int(api), APIHash: "test"}, &sent)
			if _, ok := sent.Type.(*tg.AuthSentCodeTypeSetUpEmailRequired); !ok || sender.calls != 0 {
				t.Fatalf("unexpected setup response %T", sent.Type)
			}
			purpose := &tg.EmailVerifyPurposeLoginSetup{PhoneNumber: phone, PhoneCodeHash: sent.PhoneCodeHash}
			signup := &tg.AuthSignUpRequest{PhoneNumber: phone, PhoneCodeHash: sent.PhoneCodeHash, FirstName: "Test"}
			emailRPCFailure(t, d, sess, layerx.SymAuthSignUp, signup, 400, "PHONE_CODE_EXPIRED")
			var prompt tg.AccountSentEmailCode
			emailRPC(t, d, sess, layerx.SymAccountSendVerifyEmailCode, &tg.AccountSendVerifyEmailCodeRequest{Purpose: purpose, Email: email}, &prompt)
			if prompt.Length != 6 || prompt.EmailPattern != "s***@example.invalid" || len(sender.last.Code) != 6 {
				t.Fatal("incorrect signup email length or pattern")
			}
			sender.check(t, otpdelivery.PurposeLoginEmailSetup, email, sender.last.Code)
			verify := &tg.AccountVerifyEmailRequest{Purpose: purpose, Verification: &tg.EmailVerificationCode{Code: "wrong"}}
			emailRPCFailure(t, d, sess, layerx.SymAccountVerifyEmail, verify, 400, "CODE_INVALID")
			verify.Verification = &tg.EmailVerificationCode{Code: sender.last.Code}
			var verified tg.AccountEmailVerifiedLogin
			emailRPC(t, d, sess, layerx.SymAccountVerifyEmail, verify, &verified)
			if verified.Email != email {
				t.Fatal("wrong signup recipient")
			}
			code, ok := verified.SentCode.(*tg.AuthSentCode)
			if !ok || code.PhoneCodeHash == sent.PhoneCodeHash {
				t.Fatal("email verification did not issue a separate phone challenge")
			}
			if sms, ok := code.Type.(*tg.AuthSentCodeTypeSMS); !ok || sms.Length != 5 {
				t.Fatal("expected phone verification after email setup")
			}
			emailRPCFailure(t, d, sess, layerx.SymAccountVerifyEmail, verify, 400, "PHONE_CODE_EXPIRED")
			emailRPCFailure(t, d, sess, layerx.SymAuthSignUp, signup, 400, "PHONE_CODE_EXPIRED")
			signup.PhoneCodeHash = code.PhoneCodeHash
			emailRPCFailure(t, d, sess, layerx.SymAuthSignUp, signup, 400, "PHONE_CODE_EXPIRED")
			emailRPCFailure(t, d, sess, layerx.SymAuthSignIn, emailSignIn(phone, code.PhoneCodeHash, sender.last.Code), 400, "PHONE_CODE_EXPIRED")
			sign := &tg.AuthSignInRequest{PhoneNumber: phone, PhoneCodeHash: code.PhoneCodeHash, PhoneCode: sender.last.Code}
			emailRPCFailure(t, d, sess, layerx.SymAuthSignIn, sign, 400, "PHONE_CODE_INVALID")
			sign.PhoneCode = "22222"
			other := newAuthTestSession(t)
			emailRPCFailure(t, d, other, layerx.SymAuthSignIn, sign, 400, "PHONE_CODE_EXPIRED")
			wrong := *sign
			wrong.PhoneNumber = fmt.Sprintf("86138%08d", suffix)
			emailRPCFailure(t, d, sess, layerx.SymAuthSignIn, &wrong, 400, "PHONE_CODE_EXPIRED")
			if sess.UserID() != 0 || d.authorizedSession(sess) {
				t.Fatal("email proof authorized a session")
			}
			emailRPC(t, d, sess, layerx.SymAuthSignIn, sign, &tg.AuthAuthorizationSignUpRequired{})
			emailRPCFailure(t, d, sess, layerx.SymAuthSignIn, sign, 400, "PHONE_CODE_EXPIRED")
			emailRPCFailure(t, d, other, layerx.SymAuthSignUp, signup, 400, "PHONE_CODE_EXPIRED")
			wrongSignup := *signup
			wrongSignup.PhoneNumber = wrong.PhoneNumber
			emailRPCFailure(t, d, sess, layerx.SymAuthSignUp, &wrongSignup, 400, "PHONE_CODE_EXPIRED")
			emailRPC(t, d, sess, layerx.SymAuthSignUp, signup, &tg.AuthAuthorization{})
			id := sess.UserID()
			if id == 0 {
				t.Fatal("signup did not bind session")
			}
			t.Cleanup(func() {
				ctx := context.Background()
				_, _ = d.store.DB.ExecContext(ctx, "DELETE FROM authorizations WHERE user_id=?", id)
				_, _ = d.store.DB.ExecContext(ctx, "DELETE FROM auth_keys WHERE user_id=?", id)
				_, _ = d.store.DB.ExecContext(ctx, "DELETE FROM users WHERE id=? AND phone=?", id, phone)
			})
			if got, err := d.store.LoginEmail(t.Context(), id); err != nil || got != email {
				t.Fatal("signup failed to persist login email")
			}
			emailRPCFailure(t, d, newAuthTestSession(t), layerx.SymAuthSignUp, signup, 400, "PHONE_CODE_EXPIRED")
			assertNoEmailSecrets(t, logs.String(), sender.last)
		})
	}
}

func TestHandleLoginEmailChangeAndSignIn(t *testing.T) {
	original := testModeEnabled()
	t.Cleanup(func() { SetConfigOverride("", 0, original) })
	SetConfigOverride("", 0, false)
	d, sender, logs := emailTestDispatcher(t)
	st := d.store
	u := newTestUser(t, st, "MailChange")
	other := newTestUser(t, st, "MailOther")
	owner := authorizedTestSession(t, d, u.ID)
	owner.SetLastIP("192.0.2.13")
	bindTestAuthorization(t, st, owner, u.ID, false)
	guest := newAuthTestSession(t)
	guest.SetLastIP("192.0.2.14")
	email := fmt.Sprintf("new%d@example.invalid", u.ID)
	if err := st.SetLoginEmail(t.Context(), u.ID, "old"+email); err != nil {
		t.Fatal(err)
	}
	purpose := &tg.EmailVerifyPurposeLoginChange{}
	change := &tg.AccountSendVerifyEmailCodeRequest{Purpose: purpose, Email: email}
	emailRPCFailure(t, d, guest, layerx.SymAccountSendVerifyEmailCode, change, 401, "AUTH_KEY_UNREGISTERED")
	sender.fail = errors.New("provider echoed " + email)
	emailRPCFailure(t, d, owner, layerx.SymAccountSendVerifyEmailCode, change, 500, "INTERNAL")
	assertNoEmailSecrets(t, logs.String(), sender.last)
	if _, err := st.EmailSnapshot(t.Context(), database.ChangeEmailSlot(u.ID)); !errors.Is(err, database.ErrCodeNotFound) {
		t.Fatal("rejected change left a code")
	}
	if got, err := st.LoginEmail(t.Context(), u.ID); err != nil || got != "old"+email {
		t.Fatal("rejected change altered address")
	}
	sender.fail = nil
	emailRPC(t, d, owner, layerx.SymAccountSendVerifyEmailCode, change, &tg.AccountSentEmailCode{})
	sender.check(t, otpdelivery.PurposeLoginEmailChange, email, sender.last.Code)
	verify := &tg.AccountVerifyEmailRequest{Purpose: purpose, Verification: &tg.EmailVerificationCode{Code: sender.last.Code}}
	emailRPCFailure(t, d, authorizedTestSession(t, d, other.ID), layerx.SymAccountVerifyEmail, verify, 400, "EMAIL_VERIFY_EXPIRED")
	emailRPC(t, d, owner, layerx.SymAccountVerifyEmail, verify, &tg.AccountEmailVerified{})
	emailRPCFailure(t, d, owner, layerx.SymAccountVerifyEmail, verify, 400, "EMAIL_VERIFY_EXPIRED")
	seedPasswordDirectly(t, st, u.ID, "email-test", time.Now().Unix())
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(context.Background(), "DELETE FROM user_passwords WHERE user_id=?", u.ID)
	})
	req := &tg.AuthSendCodeRequest{PhoneNumber: u.Phone, APIID: 2040, APIHash: "test"}
	var first, next tg.AuthSentCode
	emailRPC(t, d, guest, layerx.SymAuthSendCode, req, &first)
	kind, ok := first.Type.(*tg.AuthSentCodeTypeEmailCode)
	if !ok || kind.EmailPattern != "n***@example.invalid" || kind.Length != 6 {
		t.Fatal("unexpected login code type")
	}
	if _, ok := kind.GetResetAvailablePeriod(); ok {
		t.Fatal("ordinary mode without a provider must not offer email reset")
	}
	sender.check(t, otpdelivery.PurposeLoginEmail, email, sender.last.Code)
	old := emailSignIn(u.Phone, first.PhoneCodeHash, sender.last.Code)
	emailRPCFailure(t, d, guest, layerx.SymAuthSendCode, req, 429, "FLOOD_WAIT_60")
	emailRPC(t, d, guest, layerx.SymAuthResendCode, &tg.AuthResendCodeRequest{PhoneNumber: u.Phone, PhoneCodeHash: first.PhoneCodeHash}, &next)
	if next.PhoneCodeHash == first.PhoneCodeHash {
		t.Fatal("resend reused hash")
	}
	emailRPCFailure(t, d, guest, layerx.SymAuthSignIn, old, 400, "PHONE_CODE_EXPIRED")
	emailRPCFailure(t, d, guest, layerx.SymAuthSignIn, &tg.AuthSignInRequest{PhoneNumber: u.Phone, PhoneCodeHash: next.PhoneCodeHash, PhoneCode: sender.last.Code}, 400, "PHONE_CODE_EXPIRED")
	signin := emailSignIn(u.Phone, next.PhoneCodeHash, sender.last.Code)
	emailRPCFailure(t, d, guest, layerx.SymAuthSignIn, signin, 401, "SESSION_PASSWORD_NEEDED")
	if guest.UserID() != 0 || d.authorizedSession(guest) {
		t.Fatal("email login bypassed 2FA")
	}
	emailRPCFailure(t, d, guest, layerx.SymAccountSendVerifyEmailCode, change, 401, "AUTH_KEY_UNREGISTERED")
	emailRPCFailure(t, d, guest, layerx.SymAuthSignIn, signin, 400, "PHONE_CODE_EXPIRED")
	assertNoEmailSecrets(t, logs.String(), sender.last)
}

func TestHandlePasswordEmailDelivery(t *testing.T) {
	d, sender, logs := emailTestDispatcher(t)
	st := d.store
	u := newTestUser(t, st, "Recovery")
	sess := authorizedTestSession(t, d, u.ID)
	sess.SetLastIP("192.0.2.15")
	bindTestAuthorization(t, st, sess, u.ID, false)
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(context.Background(), "DELETE FROM user_passwords WHERE user_id=?", u.ID)
	})
	email := fmt.Sprintf("recovery%d@example.invalid", u.ID)
	var pwd tg.AccountPassword
	emailRPC(t, d, sess, layerx.SymAccountGetPassword, &tg.AccountGetPasswordRequest{}, &pwd)
	change := &tg.AccountUpdatePasswordSettingsRequest{Password: &tg.InputCheckPasswordEmpty{}, NewSettings: testNewPasswordSettings(t, &pwd, "test-password", "", email)}
	d.SetEmailDelivery(EmailDelivery{})
	emailRPCFailure(t, d, sess, layerx.SymAccountUpdatePasswordSettings, change, 400, "EMAIL_NOT_ALLOWED")
	d.SetEmailDelivery(EmailDelivery{Sender: sender})
	sender.fail = errors.New("rejected " + email)
	emailRPCFailure(t, d, sess, layerx.SymAccountUpdatePasswordSettings, change, 500, "INTERNAL")
	if has, err := st.HasUserPassword(t.Context(), u.ID); err != nil || has {
		t.Fatal("password changed after failed delivery")
	}
	assertNoEmailSecrets(t, logs.String(), sender.last)
	sender.fail = nil
	emailRPCFailure(t, d, sess, layerx.SymAccountUpdatePasswordSettings, change, 400, "EMAIL_UNCONFIRMED_5")
	original := sender.last.DeliveryID
	emailRPC(t, d, sess, layerx.SymAccountResendPasswordEmail, &tg.AccountResendPasswordEmailRequest{}, &tg.BoolTrue{})
	if original == sender.last.DeliveryID {
		t.Fatal("resend reused delivery id")
	}
	sender.check(t, otpdelivery.PurposePasswordEmail, email, sender.last.Code)
	confirm := &tg.AccountConfirmPasswordEmailRequest{Code: sender.last.Code}
	emailRPC(t, d, sess, layerx.SymAccountConfirmPasswordEmail, confirm, &tg.BoolTrue{})
	emailRPCFailure(t, d, sess, layerx.SymAccountConfirmPasswordEmail, confirm, 400, "EMAIL_HASH_EXPIRED")
	d.SetEmailDelivery(EmailDelivery{})
	request := &tg.AuthRequestPasswordRecoveryRequest{}
	emailRPCFailure(t, d, sess, layerx.SymAuthRequestPasswordRecovery, request, 400, "PASSWORD_RECOVERY_NA")
	d.SetEmailDelivery(EmailDelivery{Sender: sender})
	sender.fail = &otpdelivery.RejectedError{StatusCode: 550}
	emailRPCFailure(t, d, sess, layerx.SymAuthRequestPasswordRecovery, request, 500, "INTERNAL")
	emailRPCFailure(t, d, sess, layerx.SymAuthCheckRecoveryPassword, &tg.AuthCheckRecoveryPasswordRequest{Code: sender.last.Code}, 400, "PASSWORD_RECOVERY_EXPIRED")
	sender.fail = otpdelivery.ErrOutcomeUnknown
	var recovery tg.AuthPasswordRecovery
	emailRPC(t, d, sess, layerx.SymAuthRequestPasswordRecovery, request, &recovery)
	sender.check(t, otpdelivery.PurposePasswordRecovery, email, sender.last.Code)
	if recovery.EmailPattern != "r***@example.invalid" || !strings.Contains(logs.String(), "outcome_unknown=true") {
		t.Fatal("unknown acknowledgement was not reported")
	}
	check := &tg.AuthCheckRecoveryPasswordRequest{Code: sender.last.Code}
	emailRPC(t, d, sess, layerx.SymAuthCheckRecoveryPassword, check, &tg.BoolTrue{})
	emailRPC(t, d, sess, layerx.SymAuthRecoverPassword, &tg.AuthRecoverPasswordRequest{Code: sender.last.Code}, &tg.AuthAuthorization{})
	emailRPCFailure(t, d, sess, layerx.SymAuthCheckRecoveryPassword, check, 400, "PASSWORD_RECOVERY_EXPIRED")
	assertNoEmailSecrets(t, logs.String(), sender.last)
}

func TestHandleLoginEmailDelivery(t *testing.T) {
	for _, scenario := range []string{"accepted", "rejected", "device copy", "cancelled", "expired"} {
		t.Run(scenario, func(t *testing.T) {
			d, sender, logs := emailTestDispatcher(t)
			st := d.store
			u := newTestUser(t, st, "Login")
			email := fmt.Sprintf("user%d@example.invalid", u.ID)
			if err := st.SetLoginEmail(t.Context(), u.ID, email); err != nil {
				t.Fatal(err)
			}
			sess := newAuthTestSession(t)
			sess.SetLastIP("192.0.2.11")
			req := &tg.AuthSendCodeRequest{PhoneNumber: u.Phone, APIID: 2040, APIHash: "test"}
			if scenario == "rejected" || scenario == "device copy" {
				sender.fail = &otpdelivery.RejectedError{StatusCode: 550}
			}
			if scenario == "rejected" {
				emailRPCFailure(t, d, sess, layerx.SymAuthSendCode, req, 500, "INTERNAL")
				sender.check(t, otpdelivery.PurposeLoginEmail, email, sender.last.Code)
				if !strings.Contains(logs.String(), "device_copy=false") {
					t.Fatal("missing rejection diagnostic")
				}
				assertNoEmailSecrets(t, logs.String(), sender.last)
				return
			}
			if scenario == "device copy" {
				bindTestAuthorization(t, st, newAuthTestSession(t), u.ID, false)
			}
			var sent tg.AuthSentCode
			emailRPC(t, d, sess, layerx.SymAuthSendCode, req, &sent)
			sender.check(t, otpdelivery.PurposeLoginEmail, email, sender.last.Code)
			assertNoEmailSecrets(t, logs.String(), sender.last)
			signin := emailSignIn(u.Phone, sent.PhoneCodeHash, sender.last.Code)
			switch scenario {
			case "device copy":
				if !strings.Contains(logs.String(), "device_copy=true") ||
					!strings.Contains(lastOfficialMessage(t, st, u.ID).Text, sender.last.Code) {
					t.Fatal("login did not persist the same code before provider rejection")
				}
			case "cancelled":
				emailRPC(t, d, sess, layerx.SymAuthCancelCode, &tg.AuthCancelCodeRequest{PhoneNumber: u.Phone, PhoneCodeHash: sent.PhoneCodeHash}, &tg.BoolTrue{})
			case "expired":
				if !st.Redis.PExpire(t.Context(), "login_email:"+sent.PhoneCodeHash, 0).Val() {
					t.Fatal("expected a live email code")
				}
			}
			if scenario == "cancelled" || scenario == "expired" {
				emailRPCFailure(t, d, sess, layerx.SymAuthSignIn, signin, 400, "PHONE_CODE_EXPIRED")
				return
			}
			emailRPC(t, d, sess, layerx.SymAuthSignIn, signin, &tg.AuthAuthorization{})
			if sess.UserID() != u.ID || !d.authorizedSession(sess) {
				t.Fatal("wrong account binding after email sign-in")
			}
			emailRPCFailure(t, d, newAuthTestSession(t), layerx.SymAuthSignIn, signin, 400, "PHONE_CODE_EXPIRED")
		})
	}
}

func TestHandleLoginEmailSetupRetry(t *testing.T) {
	signupTestMode(t, true)
	d, sender, _ := emailTestDispatcher(t)
	sess := newAuthTestSession(t)
	sess.SetLastIP("192.0.2.12")
	phone := fmt.Sprintf("86139%08d", randomPhoneSuffix(t))
	var sent tg.AuthSentCode
	emailRPC(t, d, sess, layerx.SymAuthSendCode, &tg.AuthSendCodeRequest{PhoneNumber: phone, APIID: 2040, APIHash: "test"}, &sent)
	key := "login_email:" + sent.PhoneCodeHash
	if !d.store.Redis.Expire(t.Context(), key, time.Minute).Val() {
		t.Fatal("missing signup marker")
	}
	purpose := &tg.EmailVerifyPurposeLoginSetup{PhoneNumber: phone, PhoneCodeHash: sent.PhoneCodeHash}
	req := &tg.AccountSendVerifyEmailCodeRequest{Purpose: purpose, Email: "retry@example.invalid"}
	sender.fail = &otpdelivery.RejectedError{StatusCode: 550}
	emailRPCFailure(t, d, sess, layerx.SymAccountSendVerifyEmailCode, req, 500, "INTERNAL")
	if rec, err := d.store.EmailSnapshot(t.Context(), database.LoginEmailSlot(sent.PhoneCodeHash)); err != nil || rec.Code != "" || rec.Purpose != emailSetupRequired {
		t.Fatal("rejection should keep only the original unverified signup marker")
	}
	verify := &tg.AccountVerifyEmailRequest{Purpose: purpose, Verification: &tg.EmailVerificationCode{Code: sender.last.Code}}
	emailRPCFailure(t, d, sess, layerx.SymAccountVerifyEmail, verify, 400, "EMAIL_VERIFY_EXPIRED")
	sender.fail = nil
	emailRPC(t, d, sess, layerx.SymAccountSendVerifyEmailCode, req, &tg.AccountSentEmailCode{})
	if ttl := d.store.Redis.PTTL(t.Context(), key).Val(); ttl <= 0 || ttl > time.Minute || time.Until(sender.last.ExpiresAt) > time.Minute {
		t.Fatal("retry extended signup lifetime")
	}
	verify.Verification = &tg.EmailVerificationCode{Code: sender.last.Code}
	emailRPC(t, d, sess, layerx.SymAccountVerifyEmail, verify, &tg.AccountEmailVerifiedLogin{})
}
