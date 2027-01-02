package rpc

import (
	"context"
	"crypto/rand"
	"errors"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/otpdelivery"
)

// SMTP and login policy are fixed at startup. The optional Webhook loader
// reads the latest committed route without mutating the dispatcher.
type EmailDelivery struct {
	Sender                     otpdelivery.Sender
	LoadWebhook                otpdelivery.WebhookLoader
	LoginEnabled, RequireSetup bool
	CodeLength                 int
	ResetWaitSeconds           int
}

func NewEmailDelivery(get func(string, string) string) (EmailDelivery, error) {
	return NewManagedEmailDelivery(get, nil)
}

func NewManagedEmailDelivery(get func(string, string) string, load otpdelivery.WebhookLoader) (EmailDelivery, error) {
	cfg := EmailDelivery{LoadWebhook: load}
	var err error
	cfg.Sender, err = otpdelivery.New(get)
	if err != nil {
		return cfg, err
	}
	if cfg.LoginEnabled, err = strconv.ParseBool(get("LOGIN_EMAIL_ENABLE", "false")); err != nil {
		return cfg, errors.New("invalid LOGIN_EMAIL_ENABLE")
	}
	if cfg.RequireSetup, err = strconv.ParseBool(get("LOGIN_EMAIL_REQUIRE_SETUP", "false")); err != nil {
		return cfg, errors.New("invalid LOGIN_EMAIL_REQUIRE_SETUP")
	}
	cfg.CodeLength, err = strconv.Atoi(get("LOGIN_EMAIL_CODE_LENGTH", "6"))
	if err != nil || cfg.CodeLength < 4 || cfg.CodeLength > 10 {
		return cfg, errors.New("LOGIN_EMAIL_CODE_LENGTH must be between 4 and 10")
	}
	cfg.ResetWaitSeconds, err = strconv.Atoi(get("LOGIN_EMAIL_RESET_WAIT_SECONDS", "604800"))
	if err != nil || cfg.ResetWaitSeconds < 1 || cfg.ResetWaitSeconds > 365*86400 {
		return cfg, errors.New("LOGIN_EMAIL_RESET_WAIT_SECONDS must be between 1 and 31536000")
	}
	if cfg.RequireSetup && !cfg.LoginEnabled {
		return cfg, errors.New("LOGIN_EMAIL_REQUIRE_SETUP requires LOGIN_EMAIL_ENABLE")
	}
	// Allow a fresh installation to start the admin panel before its first
	// Webhook is saved. The RPC gates below still require a usable route.
	if cfg.LoginEnabled && cfg.Sender == nil && load == nil {
		return cfg, errors.New("LOGIN_EMAIL_ENABLE requires a configured email sender")
	}
	return cfg, nil
}

func (d *Dispatcher) emailSender(ctx context.Context) (otpdelivery.Sender, error) {
	sender, err := otpdelivery.Resolve(ctx, d.email.Sender, d.email.LoadWebhook)
	if err != nil {
		d.log.Error("auth: email delivery settings unavailable")
		return nil, authErr(500, "INTERNAL")
	}
	return sender, nil
}

func (d *Dispatcher) emailAvailable(ctx context.Context) bool {
	sender, err := d.emailSender(ctx)
	return err == nil && sender != nil
}

func (d *Dispatcher) SetEmailDelivery(cfg EmailDelivery) {
	if cfg.CodeLength == 0 {
		cfg.CodeLength = 6
	}
	if cfg.ResetWaitSeconds == 0 {
		cfg.ResetWaitSeconds = 7 * 86400
	}
	d.email = cfg
}

func (d *Dispatcher) emailDigits(purpose otpdelivery.Purpose) (string, error) {
	if purpose == otpdelivery.PurposePasswordEmail || purpose == otpdelivery.PurposePasswordRecovery {
		return database.GenerateEmailCode(testModeEnabled())
	}
	// Login emails use random digits, independent of the phone test code.
	var out strings.Builder
	for i := 0; i < d.email.CodeLength; i++ {
		digit, err := rand.Int(rand.Reader, big.NewInt(10))
		if err != nil {
			return "", err
		}
		out.WriteByte('0' + byte(digit.Int64()))
	}
	return out.String(), nil
}

func emailLimitError(err error) error {
	if errors.Is(err, database.ErrSendCodeFlood) {
		return authErr(429, "FLOOD_WAIT_60")
	}
	return authErr(500, "INTERNAL")
}

func emailIP(ctx context.Context) string {
	if sess := rpcSession(ctx); sess != nil && sess.LastIP() != "" {
		return sess.LastIP()
	}
	return "unknown"
}

// Stage a versioned, unusable code before sending. Only its own delivery
// acknowledgement can activate it, even if another resend wins meanwhile.
func (d *Dispatcher) deliverEmail(ctx context.Context, slot database.EmailSlot, previous *database.EmailCode, rec database.EmailCode, purpose otpdelivery.Purpose) (database.EmailCode, error) {
	sender, err := d.emailSender(ctx)
	if err != nil {
		return rec, err
	}
	if sender == nil {
		if purpose == otpdelivery.PurposePasswordRecovery {
			return rec, authErr(400, "PASSWORD_RECOVERY_NA")
		}
		return rec, authErr(400, "EMAIL_NOT_ALLOWED")
	}
	if !otpdelivery.ValidEmail(rec.Email) {
		return rec, authErr(400, "EMAIL_INVALID")
	}
	st := d.store
	if purpose != otpdelivery.PurposePasswordRecovery {
		if err := st.AllowEmailCode(ctx, rec.UserID, emailIP(ctx), strings.ToLower(rec.Email)); err != nil {
			return rec, emailLimitError(err)
		}
	}
	id, err := otpdelivery.NewDeliveryID()
	if err != nil {
		return rec, authErr(500, "INTERNAL")
	}
	code, err := d.emailDigits(purpose)
	if err != nil {
		return rec, authErr(500, "INTERNAL")
	}
	rec.DeliveryID, rec.Purpose, rec.Code, rec.Pending = id, string(purpose), code, true
	started := time.Now()
	ttl, err := st.StageEmailCode(ctx, slot, previous, rec)
	if err != nil {
		if errors.Is(err, database.ErrCodeNotFound) {
			return rec, authErr(400, "EMAIL_VERIFY_EXPIRED")
		}
		return rec, authErr(500, "INTERNAL")
	}

	// A device copy is only a usable fallback when an authorized device
	// exists and the same 777000 message has actually been persisted.
	mirrored := false
	if purpose == otpdelivery.PurposeLoginEmail {
		auths, err := st.ListAuthorizations(ctx, rec.UserID, 0)
		if err != nil {
			d.discardEmail(ctx, slot, rec)
			return rec, authErr(500, "INTERNAL")
		}
		for _, a := range auths {
			if !a.PasswordPending && !d.authorizationExpired(a, time.Now()) {
				if err := d.sendLoginCodeNotice(ctx, st, rec.UserID, code); err != nil {
					d.discardEmail(ctx, slot, rec)
					return rec, authErr(500, "INTERNAL")
				}
				mirrored = true
				break
			}
		}
	}
	_, err = sender.Deliver(ctx, otpdelivery.Request{
		DeliveryID: id, Channel: otpdelivery.ChannelEmail, Purpose: purpose,
		Recipient: rec.Email, Code: code, ExpiresAt: started.Add(ttl),
	})
	if err != nil {
		unknown := errors.Is(err, otpdelivery.ErrOutcomeUnknown)
		var rejected *otpdelivery.RejectedError
		status := 0
		if errors.As(err, &rejected) {
			status = rejected.StatusCode
		}
		// Provider errors may contain the full recipient, body or endpoint.
		d.log.Warn("auth: email delivery failed or unacknowledged", "purpose", purpose,
			"status", status, "outcome_unknown", unknown, "device_copy", mirrored)
		if !unknown && !mirrored {
			d.discardEmail(ctx, slot, rec)
			return rec, authErr(500, "INTERNAL")
		}
	}
	active := rec
	active.Pending = false
	finish, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if err := st.UpdateEmailCode(finish, slot, &rec, &active, false); err != nil {
		if errors.Is(err, database.ErrCodeNotFound) {
			return rec, authErr(400, "EMAIL_VERIFY_EXPIRED")
		}
		return rec, authErr(500, "INTERNAL")
	}
	return active, nil
}

func (d *Dispatcher) discardEmail(ctx context.Context, slot database.EmailSlot, rec database.EmailCode) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	var marker *database.EmailCode
	if rec.Purpose == string(otpdelivery.PurposeLoginEmailSetup) {
		// Keep the unverified phone challenge for retry. Neither the rejected
		// code nor an earlier recipient's code may become valid again.
		marker = &database.EmailCode{DeliveryID: rec.DeliveryID, Phone: rec.Phone, Purpose: emailSetupRequired,
			Binding: rec.Binding, SignupDelivery: rec.SignupDelivery}
	}
	if err := d.store.UpdateEmailCode(cleanup, slot, &rec, marker, false); err != nil && !errors.Is(err, database.ErrCodeNotFound) {
		d.log.Error("auth: email code cleanup failed", "purpose", rec.Purpose)
	}
}

func (d *Dispatcher) sendPasswordEmail(ctx context.Context, p database.UserPassword, recovery bool) (database.EmailCode, error) {
	purpose := otpdelivery.PurposePasswordEmail
	if recovery {
		purpose = otpdelivery.PurposePasswordRecovery
	}
	rec := database.EmailCode{UserID: p.UserID, Email: p.RecoveryEmail, Binding: database.PasswordEmailBinding(p)}
	return d.deliverEmail(ctx, database.PasswordEmailSlot(p.UserID, recovery), nil, rec, purpose)
}
