package rpc

import (
	"context"
	"errors"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/otpdelivery"
)

const loginEmailResetSMS = "login_email_reset_sms"

// No real SMS provider is installed. Require the same explicit test route
// when advertising, issuing, resending and consuming a reset challenge.
func (d *Dispatcher) loginResetDelivery(ctx context.Context) smsDelivery {
	mode := d.currentSMSDelivery(ctx)
	if mode == smsDeliveryUnavailable || !d.email.LoginEnabled || rpcSession(ctx) == nil || rpcSession(ctx).UserID() != 0 || !d.emailAvailable(ctx) {
		return smsDeliveryUnavailable
	}
	return mode
}

func (d *Dispatcher) loginEmailSentCode(hash string, rec database.EmailCode, state database.LoginEmailState) *tg.AuthSentCode {
	out := emailSentCode(hash, rec)
	if rec.ResetDelivery == "" {
		return out
	}
	kind := out.Type.(*tg.AuthSentCodeTypeEmailCode)
	switch {
	case state.Premium:
		kind.SetResetAvailablePeriod(0) // Explicitly set the flag for zero.
	case state.ResetAt != 0:
		// Also return an elapsed date so the client can retry resetLoginEmail
		// with a fresh challenge after the original five-minute code expired.
		kind.SetResetPendingDate(int(state.ResetAt))
	default:
		kind.SetResetAvailablePeriod(d.email.ResetWaitSeconds)
	}
	return out
}

func loginResetError(err error) error {
	switch {
	case errors.Is(err, database.ErrLoginEmailResetPending):
		return authErr(400, "TASK_ALREADY_EXISTS")
	case errors.Is(err, database.ErrCodeNotFound):
		return errPhoneCodeExpired()
	case errors.Is(err, database.ErrCodeMismatch):
		return authErr(400, "PHONE_CODE_INVALID")
	case errors.Is(err, database.ErrCodeTooManyAttempts), errors.Is(err, database.ErrSendCodeFlood):
		return authErr(429, "FLOOD_WAIT_60")
	default:
		return authErr(500, "INTERNAL")
	}
}

func (d *Dispatcher) resetLoginEmail(ctx context.Context, req *tg.AuthResetLoginEmailRequest) (layerx.Out, error) {
	phone, ok := normalizePhone(req.PhoneNumber)
	if !ok {
		return nil, authErr(400, "PHONE_NUMBER_INVALID")
	}
	hash := req.PhoneCodeHash
	if !validCodeHash(hash) {
		return nil, errPhoneCodeExpired()
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	delivery := d.loginResetDelivery(ctx)
	if delivery == smsDeliveryUnavailable {
		return nil, authErr(406, "SEND_CODE_UNAVAILABLE")
	}
	slot := database.LoginEmailSlot(hash)
	rec, err := st.EmailSnapshot(ctx, slot)
	if err != nil {
		return nil, loginResetError(err)
	}
	if rec.Phone != phone || rec.Pending {
		return nil, errPhoneCodeExpired()
	}
	if rec.UserID == 0 {
		return nil, authErr(400, "EMAIL_INSTALL_MISSING")
	}
	if rec.Purpose != string(otpdelivery.PurposeLoginEmail) || rec.Code == "" || rec.ResetDelivery != string(delivery) {
		return nil, errPhoneCodeExpired()
	}
	_, state, err := d.emailOwner(ctx, rec)
	if err != nil {
		return nil, err
	}
	at, err := st.RequestLoginEmailReset(ctx, rec.UserID, state.LoginEmailBinding, d.email.ResetWaitSeconds)
	if err != nil {
		return nil, loginResetError(err)
	}
	if at != 0 {
		state.ResetAt = at
		state.Premium = false
		return d.loginEmailSentCode(hash, rec, state), nil
	}
	return d.sendLoginResetSMS(ctx, slot, rec, false)
}

func (d *Dispatcher) sendLoginResetSMS(ctx context.Context, slot database.EmailSlot, rec database.EmailCode, resend bool) (*tg.AuthSentCode, error) {
	delivery := d.loginResetDelivery(ctx)
	if delivery == smsDeliveryUnavailable || rec.ResetDelivery != string(delivery) {
		return nil, authErr(406, "SEND_CODE_UNAVAILABLE")
	}
	if resend {
		if err := d.store.AllowResendCode(ctx, rec.Phone, emailIP(ctx)); err != nil {
			return nil, loginResetError(err)
		}
	}
	next := rec
	next.Purpose = loginEmailResetSMS
	var err error
	next.DeliveryID, err = randomConfirmPhoneHash()
	if err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	next.Code, err = database.GenerateEmailCode(delivery == smsDeliveryTest)
	if err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	if err := d.store.RotateLoginResetCode(ctx, slot, rec, next, emailIP(ctx)); err != nil {
		return nil, loginResetError(err)
	}
	// Never send a reset code to the old mailbox or an existing device.
	delivery.logCode(d.log, "login email reset", next.Code, resend)
	out := &tg.AuthSentCode{PhoneCodeHash: next.DeliveryID, Type: &tg.AuthSentCodeTypeSMS{Length: len(next.Code)}}
	out.SetNextType(&tg.AuthCodeTypeSMS{})
	out.SetTimeout(60)
	return out, nil
}

func (d *Dispatcher) loginResetSnapshot(ctx context.Context, phone, hash string) (database.EmailCode, error) {
	rec, err := d.store.EmailSnapshot(ctx, database.LoginEmailResetSlot(phone))
	if err != nil {
		return rec, err
	}
	if rec.Phone != phone || rec.DeliveryID != hash || rec.UserID == 0 || rec.Purpose != loginEmailResetSMS || rec.Pending {
		return rec, database.ErrCodeNotFound
	}
	return rec, nil
}

func (d *Dispatcher) tryManageLoginEmailReset(ctx context.Context, phone, hash string, resend bool) (bool, layerx.Out, error) {
	rec, err := d.loginResetSnapshot(ctx, phone, hash)
	if errors.Is(err, database.ErrCodeNotFound) {
		return false, nil, nil
	}
	if err != nil {
		return true, nil, loginResetError(err)
	}
	slot := database.LoginEmailResetSlot(phone)
	if !resend {
		if err := d.store.UpdateEmailCode(ctx, slot, &rec, nil, false); err != nil {
			return true, nil, loginResetError(err)
		}
		return true, &tg.BoolTrue{}, nil
	}
	_, state, err := d.emailOwner(ctx, rec)
	if err != nil {
		return true, nil, err
	}
	if !state.ResetReady() {
		return true, nil, errPhoneCodeExpired()
	}
	out, err := d.sendLoginResetSMS(ctx, slot, rec, true)
	return true, out, err
}

func (d *Dispatcher) signInLoginEmailReset(ctx context.Context, phone, hash, code string) (layerx.Out, error) {
	rec, err := d.loginResetSnapshot(ctx, phone, hash)
	if err != nil {
		return nil, loginResetError(err)
	}
	if mode := d.loginResetDelivery(ctx); mode == smsDeliveryUnavailable || rec.ResetDelivery != string(mode) {
		return nil, authErr(406, "SEND_CODE_UNAVAILABLE")
	}
	u, state, err := d.emailOwner(ctx, rec)
	if err != nil {
		return nil, err
	}
	if !state.ResetReady() {
		return nil, errPhoneCodeExpired()
	}
	if err := d.store.VerifyEmailCode(ctx, database.LoginEmailResetSlot(phone), rec, code, true); err != nil {
		return nil, loginResetError(err)
	}
	return d.finishVerifiedLogin(ctx, d.store, u, &database.LoginEmailProof{LoginEmailBinding: state.LoginEmailBinding, Reset: true})
}
