// Package otpdelivery delivers existing email codes. The caller owns issuance,
// expiry, rate limits and conditional cleanup of rejected deliveries.
package otpdelivery

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/mail"
	"strings"
	"time"
	"unicode"
)

type Channel string

const ChannelEmail Channel = "email"

type Purpose string

const (
	PurposeLoginEmail       Purpose = "login_email"
	PurposeLoginEmailSetup  Purpose = "login_email_setup"
	PurposeLoginEmailChange Purpose = "login_email_change"
	PurposePasswordEmail    Purpose = "password_email"
	PurposePasswordRecovery Purpose = "password_recovery"
)

type Request struct {
	DeliveryID string
	Purpose    Purpose
	Channel    Channel
	Recipient  string
	Code       string
	ExpiresAt  time.Time
	Locale     string
}

type Result struct {
	ProviderMessageID string
}

type Sender interface {
	Deliver(context.Context, Request) (Result, error)
}

// ErrOutcomeUnknown signals that the provider may have accepted the code.
// A caller can distinguish a missing acknowledgement from a definite rejection.
var ErrOutcomeUnknown = errors.New("email delivery outcome unknown")

type RejectedError struct {
	StatusCode int
	Code       string
	Retryable  bool
}

func (e *RejectedError) Error() string {
	// The provider can echo addresses, credentials or codes in its response.
	return fmt.Sprintf("email delivery rejected (status %d, retryable %t)", e.StatusCode, e.Retryable)
}

func NewDeliveryID() (string, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", err
	}
	return "otp_" + hex.EncodeToString(id[:]), nil
}

// ValidEmail requires one bare mailbox for both the envelope and To header.
func ValidEmail(address string) bool {
	if len(address) == 0 || len(address) > 255 || strings.IndexFunc(address, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	}) >= 0 {
		return false
	}
	a, err := mail.ParseAddress(address)
	return err == nil && a.Name == "" && a.Address == address && strings.IndexByte(address, '@') > 0
}

func (r Request) Validate(now time.Time) error {
	if r.Channel != ChannelEmail || !ValidEmail(r.Recipient) || len(r.Locale) > 32 {
		return errors.New("invalid email delivery request")
	}
	switch r.Purpose {
	case PurposeLoginEmail, PurposeLoginEmailSetup, PurposeLoginEmailChange, PurposePasswordEmail, PurposePasswordRecovery:
	default:
		return errors.New("unsupported email delivery purpose")
	}
	if len(r.DeliveryID) == 0 || len(r.DeliveryID) > 128 || strings.ContainsAny(r.DeliveryID, " \t\r\n") {
		return errors.New("invalid delivery ID")
	}
	if len(r.Code) < 4 || len(r.Code) > 10 || strings.Trim(r.Code, "0123456789") != "" {
		return errors.New("invalid email verification code")
	}
	if !r.ExpiresAt.After(now) {
		return errors.New("email verification code expired")
	}
	return nil
}

// New reads only SMTP settings. Webhook routing belongs to the admin database.
func New(get func(string, string) string) (Sender, error) {
	return newSMTP(get)
}
