package rpc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"net/textproto"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

func signupTestMode(t *testing.T, enabled bool) {
	t.Helper()
	old := testModeEnabled()
	t.Cleanup(func() { SetConfigOverride("", 0, old) })
	SetConfigOverride("", 0, enabled)
}

func signupPhoneChallenge(t *testing.T, d *Dispatcher, sess *mtp.Session, phone, email string, readCode func() string) *tg.AuthSignInRequest {
	t.Helper()
	var first tg.AuthSentCode
	emailRPC(t, d, sess, layerx.SymAuthSendCode, &tg.AuthSendCodeRequest{PhoneNumber: phone, APIID: 2040, APIHash: "test"}, &first)
	purpose := &tg.EmailVerifyPurposeLoginSetup{PhoneNumber: phone, PhoneCodeHash: first.PhoneCodeHash}
	emailRPC(t, d, sess, layerx.SymAccountSendVerifyEmailCode, &tg.AccountSendVerifyEmailCodeRequest{Purpose: purpose, Email: email}, &tg.AccountSentEmailCode{})
	var verified tg.AccountEmailVerifiedLogin
	emailRPC(t, d, sess, layerx.SymAccountVerifyEmail, &tg.AccountVerifyEmailRequest{
		Purpose: purpose, Verification: &tg.EmailVerificationCode{Code: readCode()},
	}, &verified)
	next, ok := verified.SentCode.(*tg.AuthSentCode)
	if !ok || next.PhoneCodeHash == first.PhoneCodeHash || verified.Email != email {
		t.Fatal("missing independent phone challenge")
	}
	if _, ok := next.Type.(*tg.AuthSentCodeTypeSMS); !ok {
		t.Fatal("expected SMS code")
	}
	return &tg.AuthSignInRequest{PhoneNumber: phone, PhoneCodeHash: next.PhoneCodeHash, PhoneCode: "22222"}
}

func TestSignupPhoneLifecycle(t *testing.T) {
	signupTestMode(t, true)
	d, sender, _ := emailTestDispatcher(t)
	sess := newAuthTestSession(t)
	sess.SetLastIP("192.0.2.44")
	phone := fmt.Sprintf("86139%08d", randomPhoneSuffix(t))
	sign := signupPhoneChallenge(t, d, sess, phone, "resend@example.invalid", func() string { return sender.last.Code })
	key := "login_email:" + sign.PhoneCodeHash
	if !d.store.Redis.PExpire(t.Context(), key, time.Minute).Val() {
		t.Fatal("missing phone challenge")
	}
	resend := &tg.AuthResendCodeRequest{PhoneNumber: phone, PhoneCodeHash: sign.PhoneCodeHash}
	emailRPCFailure(t, d, newAuthTestSession(t), layerx.SymAuthResendCode, resend, 400, "PHONE_CODE_EXPIRED")
	var fresh tg.AuthSentCode
	emailRPC(t, d, sess, layerx.SymAuthResendCode, resend, &fresh)
	if _, ok := fresh.Type.(*tg.AuthSentCodeTypeSMS); !ok || fresh.PhoneCodeHash == sign.PhoneCodeHash || sender.calls != 1 {
		t.Fatal("resend did not rotate only the phone challenge")
	}
	emailRPCFailure(t, d, sess, layerx.SymAuthSignIn, sign, 400, "PHONE_CODE_EXPIRED")
	sign.PhoneCodeHash, resend.PhoneCodeHash = fresh.PhoneCodeHash, fresh.PhoneCodeHash
	emailRPCFailure(t, d, sess, layerx.SymAuthResendCode, resend, 429, "FLOOD_WAIT_60")
	key = "login_email:" + fresh.PhoneCodeHash
	if ttl := d.store.Redis.PTTL(t.Context(), key).Val(); ttl <= 0 || ttl > time.Minute {
		t.Fatal("resend extended the email proof")
	}
	// Exactly one concurrent request can advance the same SMS snapshot.
	start, replies := make(chan struct{}), make(chan []byte, 2)
	for range 2 {
		copyReq := *sign
		go func() {
			var out []byte
			defer func() { replies <- out }()
			<-start
			out = callHandle(t, d, sess, layerx.SymAuthSignIn, &copyReq)
		}()
	}
	close(start)
	ok, duplicate := <-replies, <-replies
	if rpcErrorCode(ok) != 0 {
		ok, duplicate = duplicate, ok
	}
	if len(ok) < 16 || rpcErrorCode(ok) != 0 || rpcErrorMessage(duplicate) != "PHONE_CODE_EXPIRED" {
		t.Fatal("concurrent phone proof was not single use")
	}
	if ttl := d.store.Redis.PTTL(t.Context(), key).Val(); ttl <= 0 || ttl > time.Minute {
		t.Fatal("verification extended the evidence lifetime")
	}
	if !d.store.Redis.PExpire(t.Context(), key, 0).Val() {
		t.Fatal("missing verified signup")
	}
	emailRPCFailure(t, d, sess, layerx.SymAuthSignUp, &tg.AuthSignUpRequest{PhoneNumber: phone, PhoneCodeHash: fresh.PhoneCodeHash, FirstName: "Expired"}, 400, "PHONE_CODE_EXPIRED")
}

func TestSignupPhoneUnavailableAndLegacy(t *testing.T) {
	d, sender, _ := emailTestDispatcher(t)
	signupTestMode(t, false)
	sess := newAuthTestSession(t)
	sess.SetLastIP("192.0.2.45")
	d.SetLocalTestSMSLog(true)
	phone := fmt.Sprintf("86137%08d", randomPhoneSuffix(t))
	send := &tg.AuthSendCodeRequest{PhoneNumber: phone, APIID: 2040, APIHash: "test"}
	emailRPCFailure(t, d, sess, layerx.SymAuthSendCode, send, 406, "SEND_CODE_UNAVAILABLE")
	if sender.calls != 0 {
		t.Fatal("email was sent without a phone route")
	}
	signupTestMode(t, true)
	hash, err := randomConfirmPhoneHash()
	if err != nil {
		t.Fatal(err)
	}
	legacy := database.EmailCode{Phone: phone, Email: "legacy@example.invalid", DeliveryID: hash, Purpose: "signup_ready"}
	if err := d.store.UpdateEmailCode(t.Context(), database.LoginEmailSlot(hash), nil, &legacy, true); err != nil {
		t.Fatal(err)
	}
	signup := &tg.AuthSignUpRequest{PhoneNumber: phone, PhoneCodeHash: hash, FirstName: "Legacy"}
	emailRPCFailure(t, d, sess, layerx.SymAuthSignUp, signup, 400, "PHONE_CODE_EXPIRED")
	d.SetEmailDelivery(EmailDelivery{})
	phone = fmt.Sprintf("86138%08d", randomPhoneSuffix(t))
	send.PhoneNumber = phone
	emailRPCFailure(t, d, sess, layerx.SymAuthSendCode, send, 406, "SEND_CODE_UNAVAILABLE")
	code, hash, err := d.store.SaveCode(t.Context(), phone, true)
	if err != nil {
		t.Fatal(err)
	}
	emailRPCFailure(t, d, sess, layerx.SymAuthSignIn, &tg.AuthSignInRequest{PhoneNumber: phone, PhoneCodeHash: hash, PhoneCode: code}, 400, "PHONE_CODE_EXPIRED")
	if err := d.store.MarkPendingSignup(t.Context(), hash, phone); err != nil {
		t.Fatal(err)
	}
	signup.PhoneNumber, signup.PhoneCodeHash = phone, hash
	emailRPCFailure(t, d, sess, layerx.SymAuthSignUp, signup, 400, "PHONE_CODE_EXPIRED")
	if _, err := d.store.FindUserByPhone(t.Context(), phone); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("legacy phone-only proof created an account")
	}
}

func TestSignupPhoneCancelAndAttempts(t *testing.T) {
	signupTestMode(t, true)
	d, sender, _ := emailTestDispatcher(t)
	sess := newAuthTestSession(t)
	sess.SetLastIP("192.0.2.46")
	for _, cancel := range []bool{true, false} {
		phone := fmt.Sprintf("86139%08d", randomPhoneSuffix(t))
		sign := signupPhoneChallenge(t, d, sess, phone, phone+"@example.invalid", func() string { return sender.last.Code })
		if cancel {
			req := &tg.AuthCancelCodeRequest{PhoneNumber: phone, PhoneCodeHash: sign.PhoneCodeHash}
			emailRPCFailure(t, d, newAuthTestSession(t), layerx.SymAuthCancelCode, req, 400, "PHONE_CODE_EXPIRED")
			emailRPC(t, d, sess, layerx.SymAuthCancelCode, req, &tg.BoolTrue{})
		} else {
			wrong := *sign
			wrong.PhoneCode = "11111"
			for range 4 {
				emailRPCFailure(t, d, sess, layerx.SymAuthSignIn, &wrong, 400, "PHONE_CODE_INVALID")
			}
			emailRPCFailure(t, d, sess, layerx.SymAuthSignIn, &wrong, 429, "FLOOD_WAIT_60")
		}
		emailRPCFailure(t, d, sess, layerx.SymAuthSignIn, sign, 400, "PHONE_CODE_EXPIRED")
	}
}

// A single-use mock SMTP listener on an ephemeral loopback port. No Mailpit,
// external network, credentials or environment-based SMTP settings.
func TestSignupLocalSMTP(t *testing.T) {
	signupTestMode(t, false)
	d, _, logs := emailTestDispatcher(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	mail := make(chan string, 1)
	go func() {
		defer close(mail)
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(4 * time.Second))
		c := textproto.NewConn(conn)
		_ = c.PrintfLine("220 mock SMTP")
		for {
			line, err := c.ReadLine()
			if err != nil {
				return
			}
			switch {
			case strings.HasPrefix(line, "EHLO "), strings.HasPrefix(line, "MAIL FROM:"), line == "RCPT TO:<local@example.invalid>":
				_ = c.PrintfLine("250 ok")
			case line == "DATA":
				_ = c.PrintfLine("354 send")
				body, err := c.ReadDotBytes()
				if err == nil {
					mail <- string(body)
					_ = c.PrintfLine("250 accepted")
				}
				return
			default:
				return
			}
		}
	}()
	settings := map[string]string{"SMTP_HOST": "127.0.0.1", "SMTP_PORT": strconv.Itoa(listener.Addr().(*net.TCPAddr).Port),
		"SMTP_FROM": "mock@example.invalid", "SMTP_TLS": "none", "LOGIN_EMAIL_ENABLE": "true", "LOGIN_EMAIL_REQUIRE_SETUP": "true"}
	cfg, err := NewEmailDelivery(func(key, def string) string {
		if value, ok := settings[key]; ok {
			return value
		}
		return def
	})
	if err != nil {
		t.Fatal(err)
	}
	d.SetEmailDelivery(cfg)
	d.SetLocalTestSMSLog(true)
	sess := newAuthTestSession(t)
	sess.SetLastIP("127.0.0.1")
	phone := fmt.Sprintf("86135%08d", randomPhoneSuffix(t))
	var emailCode string
	sign := signupPhoneChallenge(t, d, sess, phone, "local@example.invalid", func() string {
		match := regexp.MustCompile(`login email setup code is ([0-9]{6})\.`).FindStringSubmatch(<-mail)
		if len(match) != 2 {
			t.Fatal("mock SMTP did not receive the setup code")
		}
		emailCode = match[1]
		return emailCode
	})
	match := regexp.MustCompile(`delivery=LocalTest resend=false code=([0-9]{5})\b`).FindStringSubmatch(logs.String())
	if len(match) != 2 || strings.Contains(logs.String(), emailCode) || strings.Contains(logs.String(), "local@example.invalid") ||
		strings.Contains(logs.String(), phone) || strings.Contains(logs.String(), sign.PhoneCodeHash) {
		t.Fatal("expected a redacted local-only phone delivery")
	}
	sign.PhoneCode = match[1]
	sess.SetLastIP("192.0.2.47")
	emailRPCFailure(t, d, sess, layerx.SymAuthSignIn, sign, 406, "SEND_CODE_UNAVAILABLE")
	sess.SetLastIP("127.0.0.1")
	emailRPC(t, d, sess, layerx.SymAuthSignIn, sign, &tg.AuthAuthorizationSignUpRequired{})
	signup := &tg.AuthSignUpRequest{PhoneNumber: phone, PhoneCodeHash: sign.PhoneCodeHash, FirstName: "Local"}
	d.SetLocalTestSMSLog(false)
	emailRPCFailure(t, d, sess, layerx.SymAuthSignUp, signup, 406, "SEND_CODE_UNAVAILABLE")
	d.SetLocalTestSMSLog(true)
	emailRPC(t, d, sess, layerx.SymAuthSignUp, signup, &tg.AuthAuthorization{})
	id := sess.UserID()
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = d.store.DB.ExecContext(ctx, "DELETE FROM authorizations WHERE user_id=?", id)
		_, _ = d.store.DB.ExecContext(ctx, "DELETE FROM auth_keys WHERE user_id=?", id)
		_, _ = d.store.DB.ExecContext(ctx, "DELETE FROM users WHERE id=? AND phone=?", id, phone)
	})
	if email, err := d.store.LoginEmail(t.Context(), id); err != nil || email != "local@example.invalid" {
		t.Fatal("verified email was not bound to the new account")
	}
}
