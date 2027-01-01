package rpc

import (
	"context"
	"errors"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/otpdelivery"
)

// Use the permanent identity behind bound temporary keys so a new connection
// can resume the flow, but another authorization cannot borrow either proof.
func (d *Dispatcher) checkSignupSession(ctx context.Context, rec database.EmailCode) error {
	sess := rpcSession(ctx)
	if !d.email.LoginEnabled || !d.email.RequireSetup || sess == nil || sess.UserID() != 0 ||
		rec.UserID != 0 || rec.Binding == "" || rec.Binding != d.sessionIdentityKey(ctx) {
		return errPhoneCodeExpired()
	}
	if mode := d.currentSMSDelivery(ctx); mode == smsDeliveryUnavailable || rec.SignupDelivery != string(mode) {
		return authErr(406, "SEND_CODE_UNAVAILABLE")
	}
	return nil
}

func (d *Dispatcher) issueSignupPhone(ctx context.Context, slot database.EmailSlot, rec database.EmailCode, resend bool) (*tg.AuthSentCode, error) {
	if err := d.checkSignupSession(ctx, rec); err != nil {
		return nil, err
	}
	if rec.Pending || rec.Email == "" || (resend && rec.Purpose != signupPhonePending) ||
		(!resend && rec.Purpose != string(otpdelivery.PurposeLoginEmailSetup)) {
		return nil, errPhoneCodeExpired()
	}
	mode := smsDelivery(rec.SignupDelivery)
	hash, err := randomConfirmPhoneHash()
	if err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	code, err := database.GenerateEmailCode(mode == smsDeliveryTest)
	if err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	next := rec
	next.DeliveryID, next.Purpose, next.Code = hash, signupPhonePending, code
	if err := d.store.RotateSignupPhone(ctx, slot, rec, next); err != nil {
		return nil, loginResetError(err)
	}
	mode.logCode(d.log, "signup", code, resend)
	out := &tg.AuthSentCode{PhoneCodeHash: hash, Type: &tg.AuthSentCodeTypeSMS{Length: len(code)}}
	out.SetNextType(&tg.AuthCodeTypeSMS{})
	out.SetTimeout(60)
	return out, nil
}

// The phone proof for a signup lives only in the signup flow, never in the
// ordinary phone-login namespace or the email-reset slot.
func (d *Dispatcher) signInSignupPhone(ctx context.Context, phone, hash, code string) (layerx.Out, error) {
	slot := database.LoginEmailSlot(hash)
	rec, err := d.store.EmailSnapshot(ctx, slot)
	if errors.Is(err, database.ErrCodeNotFound) {
		return d.signInLoginEmailReset(ctx, phone, hash, code)
	}
	if err != nil {
		return nil, loginResetError(err)
	}
	if rec.UserID != 0 || rec.Purpose != signupPhonePending || rec.Phone != phone || rec.DeliveryID != hash || rec.Email == "" {
		return nil, errPhoneCodeExpired()
	}
	if _, _, err := d.emailOwner(ctx, rec); err != nil {
		return nil, err
	}
	if err := d.store.VerifyEmailCode(ctx, slot, rec, code, false); err != nil {
		return nil, loginResetError(err)
	}
	next := rec
	next.Purpose, next.Code = emailSignupReady, ""
	// This exact snapshot can transition only once. Cancel, resend and a
	// competing sign-in cannot turn an old successful comparison into proof.
	if err := d.store.UpdateEmailCode(ctx, slot, &rec, &next, false); err != nil {
		return nil, loginResetError(err)
	}
	return &tg.AuthAuthorizationSignUpRequired{}, nil
}
