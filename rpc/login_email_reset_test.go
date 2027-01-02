package rpc

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

type resetFixture struct {
	d            *Dispatcher
	sender       *testEmailSender
	logs         *bytes.Buffer
	user         *database.User
	phone, email string
	sess         *mtp.Session
}

func newResetFixture(t *testing.T, premium, testMode bool) *resetFixture {
	t.Helper()
	d, sender, logs := emailTestDispatcher(t)
	original := testModeEnabled()
	t.Cleanup(func() { SetConfigOverride("", 0, original) })
	SetConfigOverride("", 0, testMode)
	u := newTestUser(t, d.store, "Reset")
	email := fmt.Sprintf("reset%d@example.invalid", u.ID)
	if err := d.store.SetLoginEmail(t.Context(), u.ID, email); err != nil {
		t.Fatal(err)
	}
	if err := d.store.SetUserPremium(t.Context(), u.ID, premium); err != nil {
		t.Fatal(err)
	}
	sess := newAuthTestSession(t)
	sess.SetLastIP("192.0.2.21")
	phone, _ := normalizePhone(u.Phone)
	return &resetFixture{d, sender, logs, u, phone, email, sess}
}

func (f *resetFixture) send(t *testing.T) (*tg.AuthResetLoginEmailRequest, *tg.AuthSentCodeTypeEmailCode) {
	t.Helper()
	var sent tg.AuthSentCode
	emailRPC(t, f.d, f.sess, layerx.SymAuthSendCode, &tg.AuthSendCodeRequest{PhoneNumber: f.user.Phone, APIID: 2040, APIHash: "test"}, &sent)
	kind, ok := sent.Type.(*tg.AuthSentCodeTypeEmailCode)
	if !ok {
		t.Fatalf("expected email, got %T", sent.Type)
	}
	return &tg.AuthResetLoginEmailRequest{PhoneNumber: f.phone, PhoneCodeHash: sent.PhoneCodeHash}, kind
}

func (f *resetFixture) state(t *testing.T) database.LoginEmailState {
	t.Helper()
	state, err := f.d.store.LoginEmailState(t.Context(), f.user.ID)
	if err != nil {
		t.Fatal(err)
	}
	return state
}

// Advance only this fixture's MySQL session clock. Keep the persisted
// deadline unchanged, and make equality deterministic without sleeping.
func (f *resetFixture) setResetTime(t *testing.T, now int64) {
	t.Helper()
	db := f.d.store.DB
	db.SetMaxOpenConns(1)
	if _, err := db.ExecContext(t.Context(), "SET SESSION timestamp = ?", now); err != nil {
		t.Fatal(err)
	}
	if f.state(t).Now != now {
		t.Fatal("test session clock did not advance")
	}
}

func (f *resetFixture) sms(t *testing.T, req *tg.AuthResetLoginEmailRequest) *tg.AuthSignInRequest {
	t.Helper()
	var sent tg.AuthSentCode
	emailRPC(t, f.d, f.sess, layerx.SymAuthResetLoginEmail, req, &sent)
	sms, ok := sent.Type.(*tg.AuthSentCodeTypeSMS)
	if !ok || sms.Length != 5 || sent.PhoneCodeHash == req.PhoneCodeHash || f.state(t).Email != f.email {
		t.Fatal("reset must require a separate phone proof before clearing the address")
	}
	return &tg.AuthSignInRequest{PhoneNumber: f.user.Phone, PhoneCodeHash: sent.PhoneCodeHash, PhoneCode: "22222"}
}

func TestHandleLoginEmailResetWait(t *testing.T) {
	f := newResetFixture(t, false, true)
	st := f.d.store
	req, kind := f.send(t)
	if period, ok := kind.GetResetAvailablePeriod(); !ok || period != 604800 {
		t.Fatal("missing default seven day wait")
	}
	other := newTestUser(t, st, "Other")
	emailRPCFailure(t, f.d, f.sess, layerx.SymAuthResetLoginEmail, &tg.AuthResetLoginEmailRequest{PhoneNumber: other.Phone, PhoneCodeHash: req.PhoneCodeHash}, 400, "PHONE_CODE_EXPIRED")
	if f.state(t).ResetAt != 0 {
		t.Fatal("wrong phone created a task")
	}
	// Two callers may enter the RPC at once. Exactly one creates the task.
	before := f.state(t).Now
	start, replies := make(chan struct{}), make(chan []byte, 2)
	for _, sess := range []*mtp.Session{f.sess, newAuthTestSession(t)} {
		copyReq := *req
		go func() {
			var out []byte
			defer func() { replies <- out }()
			<-start
			out = callHandle(t, f.d, sess, layerx.SymAuthResetLoginEmail, &copyReq)
		}()
	}
	close(start)
	ok, duplicate := <-replies, <-replies
	if rpcErrorCode(ok) != 0 {
		ok, duplicate = duplicate, ok
	}
	var scheduled tg.AuthSentCode
	if len(ok) < 16 || scheduled.Decode(&bin.Buffer{Buf: ok[12:]}) != nil || rpcErrorCode(duplicate) != 400 || rpcErrorMessage(duplicate) != "TASK_ALREADY_EXISTS" {
		t.Fatal("concurrent requests did not produce one task and one duplicate")
	}
	pending, isEmail := scheduled.Type.(*tg.AuthSentCodeTypeEmailCode)
	if !isEmail || scheduled.PhoneCodeHash != req.PhoneCodeHash {
		t.Fatal("the scheduled task lost its email challenge")
	}
	state := f.state(t)
	at, hasDate := pending.GetResetPendingDate()
	_, available := pending.GetResetAvailablePeriod()
	if !hasDate || available || int64(at) != state.ResetAt || state.ResetAt < before+604800 || state.ResetAt > state.Now+604800 {
		t.Fatal("incorrect pending deadline or flags")
	}
	// Expire just the test challenge and phone cooldown, as if time passed.
	if !st.Redis.PExpire(t.Context(), "login_email:"+req.PhoneCodeHash, 0).Val() {
		t.Fatal("email challenge missing")
	}
	emailRPCFailure(t, f.d, f.sess, layerx.SymAuthResetLoginEmail, req, 400, "PHONE_CODE_EXPIRED")
	if err := st.Redis.Del(t.Context(), "auth:sendcode:phone:"+f.phone).Err(); err != nil {
		t.Fatal(err)
	}
	f.sess = newAuthTestSession(t)
	f.d.email.ResetWaitSeconds = 60
	req, kind = f.send(t)
	if date, ok := kind.GetResetPendingDate(); !ok || date != at {
		t.Fatal("fresh session/config changed the deadline")
	}
	f.setResetTime(t, int64(at)-1)
	emailRPCFailure(t, f.d, f.sess, layerx.SymAuthResetLoginEmail, req, 400, "TASK_ALREADY_EXISTS")
	if current := f.state(t); current.ResetAt != int64(at) || current.ResetReady() {
		t.Fatal("duplicate request changed or shortened the original wait")
	}
	f.setResetTime(t, int64(at))
	old := emailSignIn(f.phone, req.PhoneCodeHash, f.sender.last.Code)
	sign := f.sms(t, req)
	if current := f.state(t); current.ResetAt != int64(at) || current.Now != current.ResetAt {
		t.Fatal("phone proof was not issued at the original deadline")
	}
	emailRPCFailure(t, f.d, f.sess, layerx.SymAuthSignIn, old, 400, "PHONE_CODE_EXPIRED")
	emailRPCFailure(t, f.d, f.sess, layerx.SymAuthSignIn, emailSignIn(f.phone, sign.PhoneCodeHash, sign.PhoneCode), 400, "PHONE_CODE_EXPIRED")
	wrong := *sign
	wrong.PhoneNumber = other.Phone
	emailRPCFailure(t, f.d, f.sess, layerx.SymAuthSignIn, &wrong, 400, "PHONE_CODE_EXPIRED")
	wrong.PhoneNumber, wrong.PhoneCode = f.phone, "11111"
	emailRPCFailure(t, f.d, f.sess, layerx.SymAuthSignIn, &wrong, 400, "PHONE_CODE_INVALID")
	var again tg.AuthSentCode
	resend := &tg.AuthResendCodeRequest{PhoneNumber: f.phone, PhoneCodeHash: sign.PhoneCodeHash}
	emailRPC(t, f.d, f.sess, layerx.SymAuthResendCode, resend, &again)
	emailRPCFailure(t, f.d, f.sess, layerx.SymAuthSignIn, sign, 400, "PHONE_CODE_EXPIRED")
	sign.PhoneCodeHash, resend.PhoneCodeHash = again.PhoneCodeHash, again.PhoneCodeHash
	emailRPCFailure(t, f.d, f.sess, layerx.SymAuthResendCode, resend, 429, "FLOOD_WAIT_60")
	emailRPC(t, f.d, f.sess, layerx.SymAuthSignIn, sign, &tg.AuthAuthorization{})
	if state := f.state(t); state.Email != "" || state.ResetAt != 0 || f.sess.UserID() != f.user.ID {
		t.Fatal("verified phone did not finish reset and login")
	}
	emailRPCFailure(t, f.d, newAuthTestSession(t), layerx.SymAuthSignIn, sign, 400, "PHONE_CODE_EXPIRED")
}

func TestHandleLoginEmailResetPremium2FA(t *testing.T) {
	f := newResetFixture(t, true, true)
	st, uid := f.d.store, f.user.ID
	owner := authorizedTestSession(t, f.d, uid)
	key := bindTestAuthorization(t, st, owner, uid, false)
	seedPasswordDirectly(t, st, uid, "test-password", time.Now().Unix())
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(context.Background(), "DELETE FROM user_passwords WHERE user_id=?", uid)
	})
	password, found, err := st.GetUserPassword(t.Context(), uid)
	if err != nil || !found {
		t.Fatal("missing 2FA fixture")
	}
	password.EmailConfirmed, password.RecoveryEmail = true, "recovery-"+f.email
	if err := st.SaveUserPassword(t.Context(), password); err != nil {
		t.Fatal(err)
	}
	change := &tg.AccountSendVerifyEmailCodeRequest{Purpose: &tg.EmailVerifyPurposeLoginChange{}, Email: "new-" + f.email}
	emailRPC(t, f.d, owner, layerx.SymAccountSendVerifyEmailCode, change, &tg.AccountSentEmailCode{})
	verify := &tg.AccountVerifyEmailRequest{Purpose: change.Purpose, Verification: &tg.EmailVerificationCode{Code: f.sender.last.Code}}
	req, kind := f.send(t)
	if period, ok := kind.GetResetAvailablePeriod(); !ok || period != 0 {
		t.Fatal("premium must explicitly receive reset_available_period=0")
	}
	before := lastOfficialMessage(t, st, uid).Text
	sign := f.sms(t, req)
	if lastOfficialMessage(t, st, uid).Text != before || f.sender.calls != 2 {
		t.Fatal("reset challenge reached an email or device")
	}
	emailRPCFailure(t, f.d, f.sess, layerx.SymAuthSignIn, sign, 401, "SESSION_PASSWORD_NEEDED")
	after, found, err := st.GetUserPassword(t.Context(), uid)
	if err != nil || !found || !after.HasPassword || !after.EmailConfirmed || after.RecoveryEmail != password.RecoveryEmail ||
		!bytes.Equal(after.SRPVerifier, password.SRPVerifier) || f.state(t).Email != "" || f.d.authorizedSession(f.sess) {
		t.Fatal("reset bypassed or changed 2FA or recovery")
	}
	if a, ok, err := st.AuthorizationByKey(t.Context(), key); err != nil || !ok || a.PasswordPending || a.UserID != uid || !f.d.authorizedSession(owner) {
		t.Fatal("existing authorization changed")
	}
	emailRPCFailure(t, f.d, owner, layerx.SymAccountVerifyEmail, verify, 400, "EMAIL_VERIFY_EXPIRED")
	emailRPCFailure(t, f.d, f.sess, layerx.SymAccountSendVerifyEmailCode, change, 401, "AUTH_KEY_UNREGISTERED")
	var pwd tg.AccountPassword
	emailRPC(t, f.d, f.sess, layerx.SymAccountGetPassword, &tg.AccountGetPasswordRequest{}, &pwd)
	emailRPC(t, f.d, f.sess, layerx.SymAuthCheckPassword, &tg.AuthCheckPasswordRequest{Password: testSRPClientCheck(t, &pwd, "test-password")}, &tg.AuthAuthorization{})
	emailRPC(t, f.d, f.sess, layerx.SymAccountSendVerifyEmailCode, change, &tg.AccountSentEmailCode{})
	verify.Verification = &tg.EmailVerificationCode{Code: f.sender.last.Code}
	emailRPC(t, f.d, f.sess, layerx.SymAccountVerifyEmail, verify, &tg.AccountEmailVerified{})
	if f.state(t).Email != change.Email {
		t.Fatal("could not rebind after 2FA")
	}
}

func TestHandleLoginEmailResetCompetingChange(t *testing.T) {
	f := newResetFixture(t, true, true)
	req, _ := f.send(t)
	sign := f.sms(t, req)
	owner := authorizedTestSession(t, f.d, f.user.ID)
	bindTestAuthorization(t, f.d.store, owner, f.user.ID, false)
	change := &tg.AccountSendVerifyEmailCodeRequest{Purpose: &tg.EmailVerifyPurposeLoginChange{}, Email: "other-" + f.email}
	emailRPC(t, f.d, owner, layerx.SymAccountSendVerifyEmailCode, change, &tg.AccountSentEmailCode{})
	verify := &tg.AccountVerifyEmailRequest{Purpose: change.Purpose, Verification: &tg.EmailVerificationCode{Code: f.sender.last.Code}}
	result := make(chan []byte, 1)
	go func() {
		var out []byte
		defer func() { result <- out }()
		out = callHandle(t, f.d, owner, layerx.SymAccountVerifyEmail, verify)
	}()
	login := callHandle(t, f.d, f.sess, layerx.SymAuthSignIn, sign)
	bind := <-result
	state := f.state(t)
	switch {
	case rpcErrorMessage(bind) == "EMAIL_VERIFY_EXPIRED" && rpcErrorCode(login) == 0 && state.Email == "" && f.sess.UserID() == f.user.ID:
	case rpcErrorMessage(login) == "PHONE_CODE_EXPIRED" && rpcErrorCode(bind) == 0 && state.Email == change.Email && f.sess.UserID() == 0:
	default:
		t.Fatalf("expected one winner, got login=%s change=%s", rpcErrorMessage(login), rpcErrorMessage(bind))
	}
}

func TestHandleLoginEmailResetDeliveryGate(t *testing.T) {
	f := newResetFixture(t, true, false)
	f.d.SetLocalTestSMSLog(true)
	req, kind := f.send(t)
	if _, ok := kind.GetResetAvailablePeriod(); ok {
		t.Fatal("remote client was offered a reset")
	}
	emailRPCFailure(t, f.d, f.sess, layerx.SymAuthResetLoginEmail, req, 406, "SEND_CODE_UNAVAILABLE")
	f.sess.SetLastIP("127.0.0.1")
	emailRPCFailure(t, f.d, f.sess, layerx.SymAuthResetLoginEmail, req, 400, "PHONE_CODE_EXPIRED")
	if err := f.d.store.Redis.Del(t.Context(), "auth:sendcode:phone:"+f.phone).Err(); err != nil {
		t.Fatal(err)
	}
	req, _ = f.send(t)
	sign := f.sms(t, req)
	rec, err := f.d.store.EmailSnapshot(t.Context(), database.LoginEmailResetSlot(f.phone))
	if err != nil || rec.ResetDelivery != string(smsDeliveryLocalTest) || len(rec.Code) != 5 || !strings.Contains(f.logs.String(), "code="+rec.Code) ||
		strings.Contains(f.logs.String(), f.phone) || strings.Contains(f.logs.String(), rec.DeliveryID) {
		t.Fatal("incorrect or unredacted local-only SMS simulation")
	}
	assertNoEmailSecrets(t, f.logs.String(), f.sender.last)
	sign.PhoneCode = rec.Code
	f.sess.SetLastIP("192.0.2.23")
	emailRPCFailure(t, f.d, f.sess, layerx.SymAuthSignIn, sign, 406, "SEND_CODE_UNAVAILABLE")
	emailRPCFailure(t, f.d, f.sess, layerx.SymAuthResendCode, &tg.AuthResendCodeRequest{PhoneNumber: f.phone, PhoneCodeHash: sign.PhoneCodeHash}, 406, "SEND_CODE_UNAVAILABLE")
	f.sess.SetLastIP("127.0.0.1")
	f.d.SetLocalTestSMSLog(false)
	emailRPCFailure(t, f.d, f.sess, layerx.SymAuthSignIn, sign, 406, "SEND_CODE_UNAVAILABLE")
	if f.state(t).Email != f.email {
		t.Fatal("disabled reset modified the address")
	}
	f.d.SetLocalTestSMSLog(true)
	emailRPC(t, f.d, f.sess, layerx.SymAuthSignIn, sign, &tg.AuthAuthorization{})
}

func TestHandleLoginEmailResetBindFailure(t *testing.T) {
	f := newResetFixture(t, false, true)
	req, _ := f.send(t)
	var scheduled tg.AuthSentCode
	emailRPC(t, f.d, f.sess, layerx.SymAuthResetLoginEmail, req, &scheduled)
	before := f.state(t)
	if before.ResetAt <= before.Now {
		t.Fatal("expected a pending wait before testing recovery")
	}
	f.setResetTime(t, before.ResetAt+1)
	sign := f.sms(t, req)
	other := newTestUser(t, f.d.store, "Other")
	key := f.sess.AuthKey
	if err := f.d.store.SaveAuthKey(t.Context(), key.AuthKeyIDHex(), key.AuthKey, other.ID, key.AuthKeyType, 1, 0, 0); err != nil {
		t.Fatal(err)
	}
	emailRPCFailure(t, f.d, f.sess, layerx.SymAuthSignIn, sign, 401, "AUTH_KEY_UNREGISTERED")
	if state := f.state(t); state.LoginEmailBinding != before.LoginEmailBinding || state.ResetAt != before.ResetAt ||
		!state.ResetReady() || f.d.authorizedSession(f.sess) {
		t.Fatal("failed authorization did not roll back the reset")
	}
	f.sess = newAuthTestSession(t)
	emailRPCFailure(t, f.d, f.sess, layerx.SymAuthSignIn, sign, 400, "PHONE_CODE_EXPIRED")
	emailRPCFailure(t, f.d, f.sess, layerx.SymAuthResetLoginEmail, req, 400, "PHONE_CODE_EXPIRED")

	// Recovery starts with a fresh sendCode after the normal phone cooldown.
	// Only expire this fixture's cooldown. Keep the per-user/IP limits intact.
	emailRPCFailure(t, f.d, f.sess, layerx.SymAuthSendCode, &tg.AuthSendCodeRequest{
		PhoneNumber: f.phone, APIID: 2040, APIHash: "test",
	}, 429, "FLOOD_WAIT_60")
	if !f.d.store.Redis.PExpire(t.Context(), "auth:sendcode:phone:"+f.phone, 0).Val() {
		t.Fatal("missing test phone cooldown")
	}
	fresh, kind := f.send(t)
	date, pending := kind.GetResetPendingDate()
	_, available := kind.GetResetAvailablePeriod()
	if !pending || available || int64(date) != before.ResetAt || int64(date) >= f.state(t).Now || fresh.PhoneCodeHash == req.PhoneCodeHash {
		t.Fatal("fresh challenge lost the elapsed deadline or reused the old hash")
	}
	retry := f.sms(t, fresh)
	if retry.PhoneCodeHash == sign.PhoneCodeHash {
		t.Fatal("retry reused the consumed phone challenge")
	}
	emailRPCFailure(t, f.d, f.sess, layerx.SymAuthSignIn, sign, 400, "PHONE_CODE_EXPIRED")
	emailRPC(t, f.d, f.sess, layerx.SymAuthSignIn, retry, &tg.AuthAuthorization{})
	if state := f.state(t); state.Email != "" || state.ResetAt != 0 || f.sess.UserID() != f.user.ID {
		t.Fatal("new phone proof did not complete the original reset")
	}
}
