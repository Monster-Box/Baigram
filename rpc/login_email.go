package rpc

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/otpdelivery"
)

const (
	emailSetupRequired = "setup_required"
	signupPhonePending = "signup_phone_pending"
	// Never accept legacy "signup_ready" records, which proved only email.
	emailSignupReady = "signup_email_and_phone_verified"
)

// Only the setup variant may cross the pre-login gate. LoginChange still
// requires the ordinary authorization cache check and the current user.
func isLoginEmailSetup(mark *layerx.Mark) bool {
	if mark.Sym() != layerx.SymAccountSendVerifyEmailCode && mark.Sym() != layerx.SymAccountVerifyEmail {
		return false
	}
	var purpose tg.EmailVerifyPurposeClass
	switch req := mark.Obj().(type) {
	case *tg.AccountSendVerifyEmailCodeRequest:
		purpose = req.Purpose
	case *tg.AccountVerifyEmailRequest:
		purpose = req.Purpose
	default:
		return false
	}
	_, ok := purpose.(*tg.EmailVerifyPurposeLoginSetup)
	return ok
}

func registerLoginEmailHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymAuthResetLoginEmail, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AuthResetLoginEmailRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.resetLoginEmail(ctx, req)
	}); err != nil {
		d.log.Warn("rpc: register resetLoginEmail", "err", err)
	}
	if err := d.table.Add(layerx.SymAccountSendVerifyEmailCode, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AccountSendVerifyEmailCodeRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.sendVerifyEmail(ctx, req)
	}); err != nil {
		d.log.Warn("rpc: register sendVerifyEmailCode", "err", err)
	}
	if err := d.table.Add(layerx.SymAccountVerifyEmail, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AccountVerifyEmailRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.verifyLoginEmail(ctx, req)
	}); err != nil {
		d.log.Warn("rpc: register verifyEmail", "err", err)
	}
}

func emailRPCError(err error) error {
	switch {
	case errors.Is(err, database.ErrLoginEmailTaken):
		return authErr(400, "EMAIL_NOT_ALLOWED")
	case errors.Is(err, database.ErrCodeMismatch):
		return authErr(400, "CODE_INVALID")
	case errors.Is(err, database.ErrCodeNotFound), errors.Is(err, database.ErrCodeTooManyAttempts):
		return authErr(400, "EMAIL_VERIFY_EXPIRED")
	case errors.Is(err, database.ErrPhoneTaken):
		return errPhoneCodeExpired()
	default:
		return authErr(500, "INTERNAL")
	}
}

func emailSentCode(hash string, rec database.EmailCode) *tg.AuthSentCode {
	return &tg.AuthSentCode{PhoneCodeHash: hash, Type: &tg.AuthSentCodeTypeEmailCode{
		EmailPattern: emailPattern(rec.Email), Length: len(rec.Code),
	}}
}

// An address set for recovery is never a login destination.
func (d *Dispatcher) loginDestination(ctx context.Context, u *database.User) (database.LoginEmailState, error) {
	if u == nil {
		return database.LoginEmailState{}, nil
	}
	state, err := d.store.LoginEmailState(ctx, u.ID)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && state.Phone != u.Phone) {
		return state, errPhoneCodeExpired()
	}
	if err != nil {
		return state, authErr(500, "INTERNAL")
	}
	if state.Email != "" && (!d.email.LoginEnabled || !d.emailAvailable(ctx)) {
		return state, authErr(406, "SEND_CODE_UNAVAILABLE")
	}
	return state, nil
}

func (d *Dispatcher) issueLoginEmail(ctx context.Context, phone string, u *database.User, state database.LoginEmailState) (*tg.AuthSentCode, error) {
	hash, err := randomConfirmPhoneHash()
	if err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	slot := database.LoginEmailSlot(hash)
	if u == nil {
		mode := d.currentSMSDelivery(ctx)
		if mode == smsDeliveryUnavailable || !d.emailAvailable(ctx) {
			return nil, authErr(406, "SEND_CODE_UNAVAILABLE")
		}
		marker := database.EmailCode{Phone: phone, Purpose: emailSetupRequired, DeliveryID: hash,
			Binding: d.sessionIdentityKey(ctx), SignupDelivery: string(mode)}
		if err := d.checkSignupSession(ctx, marker); err != nil {
			return nil, err
		}
		if err := d.store.UpdateEmailCode(ctx, slot, nil, &marker, true); err != nil {
			return nil, emailRPCError(err)
		}
		return &tg.AuthSentCode{PhoneCodeHash: hash, Type: &tg.AuthSentCodeTypeSetUpEmailRequired{}}, nil
	}
	rec := database.EmailCode{Phone: phone, Email: state.Email, UserID: u.ID, LoginVersion: state.Version}
	if delivery := d.loginResetDelivery(ctx); delivery != smsDeliveryUnavailable {
		rec.ResetDelivery = string(delivery)
	}
	rec, err = d.deliverEmail(ctx, slot, nil, rec, otpdelivery.PurposeLoginEmail)
	if err != nil {
		return nil, err
	}
	_, state, err = d.emailOwner(ctx, rec)
	if err != nil {
		d.discardEmail(ctx, slot, rec)
		return nil, err
	}
	return d.loginEmailSentCode(hash, rec, state), nil
}

// Check both phone ownership and the exact address at each transition.
// A setup marker may only ever refer to an unregistered phone.
func (d *Dispatcher) emailOwner(ctx context.Context, rec database.EmailCode) (*database.User, database.LoginEmailState, error) {
	var state database.LoginEmailState
	u, err := d.store.FindUserByPhone(ctx, rec.Phone)
	if errors.Is(err, sql.ErrNoRows) {
		if rec.UserID == 0 && d.email.RequireSetup {
			return nil, state, d.checkSignupSession(ctx, rec)
		}
		return nil, state, errPhoneCodeExpired()
	}
	if err != nil {
		return nil, state, authErr(500, "INTERNAL")
	}
	if u.ID != rec.UserID || u.Deleted {
		return nil, state, errPhoneCodeExpired()
	}
	state, err = d.loginDestination(ctx, u)
	if err != nil {
		return nil, state, err
	}
	if state.Email == "" || state.Email != rec.Email || state.Version != rec.LoginVersion {
		return nil, state, errPhoneCodeExpired()
	}
	return u, state, nil
}

func (d *Dispatcher) tryManageLoginEmail(ctx context.Context, phone, hash string, resend bool) (bool, layerx.Out, error) {
	slot := database.LoginEmailSlot(hash)
	rec, err := d.store.EmailSnapshot(ctx, slot)
	if errors.Is(err, database.ErrCodeNotFound) {
		return d.tryManageLoginEmailReset(ctx, phone, hash, resend)
	}
	if err != nil {
		return true, nil, emailRPCError(err)
	}
	if rec.Phone != phone {
		return true, nil, errPhoneCodeExpired()
	}
	if rec.UserID == 0 {
		if err := d.checkSignupSession(ctx, rec); err != nil {
			return true, nil, err
		}
	}
	if !resend {
		if err := d.store.UpdateEmailCode(ctx, slot, &rec, nil, false); err != nil {
			return true, nil, errPhoneCodeExpired()
		}
		return true, &tg.BoolTrue{}, nil
	}
	if rec.Pending || !d.email.LoginEnabled || (rec.UserID == 0 && rec.Purpose != emailSetupRequired &&
		rec.Purpose != string(otpdelivery.PurposeLoginEmailSetup) && rec.Purpose != signupPhonePending) {
		return true, nil, errPhoneCodeExpired()
	}
	u, state, err := d.emailOwner(ctx, rec)
	if err != nil {
		return true, nil, err
	}
	if err := d.store.AllowResendCode(ctx, phone, emailIP(ctx)); err != nil {
		return true, nil, emailLimitError(err)
	}
	if rec.Purpose == signupPhonePending {
		out, err := d.issueSignupPhone(ctx, slot, rec, true)
		return true, out, err
	}
	// Consume the exact old hash first. Never fall through to SMS on failure.
	if err := d.store.UpdateEmailCode(ctx, slot, &rec, nil, false); err != nil {
		return true, nil, errPhoneCodeExpired()
	}
	out, err := d.issueLoginEmail(ctx, phone, u, state)
	return true, out, err
}

func (d *Dispatcher) loginEmailScope(ctx context.Context, purpose tg.EmailVerifyPurposeClass) (database.EmailSlot, database.EmailCode, error) {
	var slot database.EmailSlot
	var rec database.EmailCode
	if _, err := authStore(d); err != nil {
		return slot, rec, err
	}
	if !d.email.LoginEnabled || !d.emailAvailable(ctx) {
		return slot, rec, authErr(400, "EMAIL_NOT_ALLOWED")
	}
	switch p := purpose.(type) {
	case *tg.EmailVerifyPurposeLoginChange:
		uid, err := requireUser(ctx)
		if err != nil {
			return slot, rec, err
		}
		if !d.authorizedSession(rpcSession(ctx)) {
			return slot, rec, authErr(401, "AUTH_KEY_UNREGISTERED")
		}
		rec.UserID = uid
		return database.ChangeEmailSlot(uid), rec, nil
	case *tg.EmailVerifyPurposeLoginSetup:
		phone, ok := normalizePhone(p.PhoneNumber)
		if !ok {
			return slot, rec, authErr(400, "PHONE_NUMBER_INVALID")
		}
		if !d.email.RequireSetup || !validCodeHash(p.PhoneCodeHash) {
			return slot, rec, errPhoneCodeExpired()
		}
		slot = database.LoginEmailSlot(p.PhoneCodeHash)
		current, err := d.store.EmailSnapshot(ctx, slot)
		if err != nil && !errors.Is(err, database.ErrCodeNotFound) {
			return slot, rec, emailRPCError(err)
		}
		if err != nil || current.UserID != 0 || current.Phone != phone ||
			(current.Purpose != emailSetupRequired && current.Purpose != string(otpdelivery.PurposeLoginEmailSetup)) {
			return slot, rec, errPhoneCodeExpired()
		}
		_, _, err = d.emailOwner(ctx, current)
		return slot, current, err
	default:
		return slot, rec, authErr(400, "EMAIL_INVALID")
	}
}

func (d *Dispatcher) sendVerifyEmail(ctx context.Context, req *tg.AccountSendVerifyEmailCodeRequest) (layerx.Out, error) {
	slot, scope, err := d.loginEmailScope(ctx, req.Purpose)
	if err != nil {
		return nil, err
	}
	email := strings.ToLower(strings.TrimSpace(req.Email))
	if !otpdelivery.ValidEmail(email) {
		return nil, authErr(400, "EMAIL_INVALID")
	}
	ok, err := d.store.LoginEmailAvailable(ctx, scope.UserID, email)
	if err != nil {
		return nil, emailRPCError(err)
	}
	if !ok {
		return nil, authErr(400, "EMAIL_NOT_ALLOWED")
	}
	var previous *database.EmailCode
	purpose := otpdelivery.PurposeLoginEmailChange
	if scope.UserID == 0 {
		previous = &scope
		purpose = otpdelivery.PurposeLoginEmailSetup
	} else {
		state, err := d.store.LoginEmailState(ctx, scope.UserID)
		if err != nil {
			return nil, emailRPCError(err)
		}
		scope.LoginVersion = state.Version
	}
	rec, err := d.deliverEmail(ctx, slot, previous, database.EmailCode{UserID: scope.UserID, Phone: scope.Phone, Email: email,
		LoginVersion: scope.LoginVersion, Binding: scope.Binding, SignupDelivery: scope.SignupDelivery}, purpose)
	if err != nil {
		return nil, err
	}
	return &tg.AccountSentEmailCode{EmailPattern: emailPattern(rec.Email), Length: len(rec.Code)}, nil
}

func emailVerificationDigits(v tg.EmailVerificationClass) string {
	if code, ok := v.(*tg.EmailVerificationCode); ok && code != nil {
		return strings.TrimSpace(code.Code)
	}
	return ""
}

func (d *Dispatcher) verifyLoginEmail(ctx context.Context, req *tg.AccountVerifyEmailRequest) (layerx.Out, error) {
	slot, scope, err := d.loginEmailScope(ctx, req.Purpose)
	if err != nil {
		return nil, err
	}
	code := emailVerificationDigits(req.Verification)
	if code == "" {
		return nil, authErr(400, "CODE_INVALID")
	}
	if scope.UserID != 0 {
		rec, err := d.store.EmailSnapshot(ctx, slot)
		if err != nil {
			return nil, emailRPCError(err)
		}
		if rec.UserID != scope.UserID || rec.Purpose != string(otpdelivery.PurposeLoginEmailChange) {
			return nil, authErr(400, "EMAIL_VERIFY_EXPIRED")
		}
		if err := d.store.VerifyEmailCode(ctx, slot, rec, code, true); err != nil {
			return nil, emailRPCError(err)
		}
		if err := d.store.ChangeLoginEmail(ctx, scope.UserID, rec.Email, rec.LoginVersion); err != nil {
			return nil, emailRPCError(err)
		}
		return &tg.AccountEmailVerified{Email: rec.Email}, nil
	}
	if scope.Purpose != string(otpdelivery.PurposeLoginEmailSetup) {
		return nil, authErr(400, "EMAIL_VERIFY_EXPIRED")
	}
	if err := d.store.VerifyEmailCode(ctx, slot, scope, code, false); err != nil {
		return nil, emailRPCError(err)
	}
	if _, _, err := d.emailOwner(ctx, scope); err != nil {
		return nil, err
	}
	ok, err := d.store.LoginEmailAvailable(ctx, 0, scope.Email)
	if err != nil {
		return nil, emailRPCError(err)
	}
	if !ok {
		return nil, authErr(400, "EMAIL_NOT_ALLOWED")
	}
	// Both Desktop and Android follow the nested auth.sentCode and its
	// new phone_code_hash. Email verification alone cannot authorize signup.
	sent, err := d.issueSignupPhone(ctx, slot, scope, false)
	if err != nil {
		return nil, err
	}
	return &tg.AccountEmailVerifiedLogin{Email: scope.Email, SentCode: sent}, nil
}

func (d *Dispatcher) signInEmail(ctx context.Context, phone, hash, code string) (layerx.Out, error) {
	if code == "" {
		return nil, authErr(400, "PHONE_CODE_INVALID")
	}
	if !d.email.LoginEnabled {
		return nil, errPhoneCodeExpired()
	}
	slot := database.LoginEmailSlot(hash)
	rec, err := d.store.EmailSnapshot(ctx, slot)
	if err != nil && !errors.Is(err, database.ErrCodeNotFound) {
		return nil, emailRPCError(err)
	}
	if err != nil || rec.UserID == 0 || rec.Phone != phone || rec.Purpose != string(otpdelivery.PurposeLoginEmail) {
		return nil, errPhoneCodeExpired()
	}
	if _, _, err := d.emailOwner(ctx, rec); err != nil {
		return nil, err
	}
	if err := d.store.VerifyEmailCode(ctx, slot, rec, code, true); err != nil {
		switch {
		case errors.Is(err, database.ErrCodeTooManyAttempts):
			return nil, authErr(429, "FLOOD_WAIT_60")
		case errors.Is(err, database.ErrCodeMismatch):
			return nil, authErr(400, "PHONE_CODE_INVALID")
		case errors.Is(err, database.ErrCodeNotFound):
			return nil, errPhoneCodeExpired()
		default:
			return nil, authErr(500, "INTERNAL")
		}
	}
	u, state, err := d.emailOwner(ctx, rec)
	if err != nil {
		return nil, err
	}
	if u == nil {
		return nil, errPhoneCodeExpired()
	}
	return d.finishVerifiedLogin(ctx, d.store, u, &database.LoginEmailProof{LoginEmailBinding: state.LoginEmailBinding})
}

func (d *Dispatcher) signupWithEmail(ctx context.Context, phone, hash, first, last string) (layerx.Out, error) {
	slot := database.LoginEmailSlot(hash)
	rec, err := d.store.EmailSnapshot(ctx, slot)
	if err != nil && !errors.Is(err, database.ErrCodeNotFound) {
		return nil, emailRPCError(err)
	}
	if err != nil || rec.Purpose != emailSignupReady || rec.UserID != 0 || rec.Phone != phone ||
		rec.DeliveryID != hash || rec.Pending || rec.Code != "" || rec.Email == "" {
		return nil, errPhoneCodeExpired()
	}
	if _, _, err := d.emailOwner(ctx, rec); err != nil {
		return nil, err
	}
	if err := d.store.UpdateEmailCode(ctx, slot, &rec, nil, false); err != nil {
		return nil, errPhoneCodeExpired()
	}
	u, err := d.store.CreateUserWithLoginEmail(ctx, phone, first, last, rec.Email)
	if err != nil {
		return nil, emailRPCError(err)
	}
	return d.finishCodeLogin(ctx, d.store, u)
}
