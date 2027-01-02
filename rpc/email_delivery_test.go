package rpc

import (
	"cmp"
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Monster-Box/Baigram/otpdelivery"
)

type testEmailSender struct {
	last  otpdelivery.Request
	calls int
	fail  error
}

func (s *testEmailSender) Deliver(_ context.Context, r otpdelivery.Request) (otpdelivery.Result, error) {
	s.last = r
	s.calls++
	return otpdelivery.Result{}, s.fail
}

func (s *testEmailSender) check(t *testing.T, purpose otpdelivery.Purpose, email, code string) {
	t.Helper()
	r := s.last
	if r.Purpose != purpose || r.Recipient != email || r.Code != code || r.Validate(time.Now()) != nil {
		t.Fatal("unexpected email delivery")
	}
}

func assertNoEmailSecrets(t *testing.T, logs string, req otpdelivery.Request) {
	t.Helper()
	for _, value := range []string{req.Recipient, req.Code, req.DeliveryID} {
		if value != "" && strings.Contains(logs, value) {
			t.Fatal("email delivery leaked a private value into logs")
		}
	}
}

func TestEmailDeliveryConfig(t *testing.T) {
	for _, tc := range []struct {
		env map[string]string
		bad bool
	}{
		{nil, false},
		{map[string]string{"LOGIN_EMAIL_ENABLE": "true"}, true},
		{map[string]string{"LOGIN_EMAIL_REQUIRE_SETUP": "true"}, true},
		{map[string]string{"LOGIN_EMAIL_CODE_LENGTH": "11"}, true},
		{map[string]string{"LOGIN_EMAIL_RESET_WAIT_SECONDS": "0"}, true},
		{map[string]string{"LOGIN_EMAIL_RESET_WAIT_SECONDS": "31536001"}, true},
		{map[string]string{"LOGIN_EMAIL_RESET_WAIT_SECONDS": "7d"}, true},
		{map[string]string{"LOGIN_EMAIL_RESET_WAIT_SECONDS": "1"}, false},
		{map[string]string{"LOGIN_EMAIL_ENABLE": "true", "SMTP_HOST": "127.0.0.1", "SMTP_FROM": "code@example.invalid"}, false},
	} {
		cfg, err := NewEmailDelivery(func(k, def string) string {
			if v, ok := tc.env[k]; ok {
				return v
			}
			return def
		})
		if (err != nil) != tc.bad {
			t.Fatalf("config validation error = %v", err)
		}
		if !tc.bad && (cfg.CodeLength != 6 || (cfg.Sender != nil) != cfg.LoginEnabled) {
			t.Fatal("unexpected defaults")
		}
		if !tc.bad && strconv.Itoa(cfg.ResetWaitSeconds) != cmp.Or(tc.env["LOGIN_EMAIL_RESET_WAIT_SECONDS"], "604800") {
			t.Fatal("unexpected login email reset interval")
		}
	}
}
