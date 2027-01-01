package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/Monster-Box/Baigram/mtp"
)

func TestSMSDeliveryModes(t *testing.T) {
	original := testModeEnabled()
	t.Cleanup(func() { SetConfigOverride("", 0, original) })
	for _, tc := range []struct {
		name      string
		testMode  bool
		localTest bool
		ip        string
		want      smsDelivery
	}{
		{"fixed test code", true, false, "", smsDeliveryTest},
		{"test mode wins", true, true, "127.0.0.1", smsDeliveryTest},
		{"default off", false, false, "127.0.0.1", smsDeliveryUnavailable},
		{"explicit local IPv4", false, true, "127.0.0.1", smsDeliveryLocalTest},
		{"explicit local IPv6", false, true, "::1", smsDeliveryLocalTest},
		{"remote", false, true, "203.0.113.12", smsDeliveryUnavailable},
		{"private network", false, true, "192.168.0.1", smsDeliveryUnavailable},
		{"invalid IP", false, true, "invalid", smsDeliveryUnavailable},
		{"missing session", false, true, "", smsDeliveryUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			SetConfigOverride("", 0, tc.testMode)
			var d Dispatcher
			d.SetLocalTestSMSLog(tc.localTest)
			ctx := context.Background()
			if tc.ip != "" {
				sess := &mtp.Session{}
				sess.SetLastIP(tc.ip)
				ctx = withRPCSession(ctx, sess)
			}
			delivery := d.currentSMSDelivery(ctx)
			if delivery != tc.want {
				t.Fatalf("delivery = %s, want %s", delivery, tc.want)
			}
			var logs bytes.Buffer
			log := slog.New(slog.NewJSONHandler(&logs, nil))
			code := "01234"
			if tc.testMode {
				code = "22222"
			}
			delivery.logCode(log, "login", code, true)
			var entry map[string]any
			if err := json.Unmarshal(logs.Bytes(), &entry); err != nil {
				t.Fatal(err)
			}
			msg, _ := entry["msg"].(string)
			if entry["delivery"] != string(tc.want) || entry["resend"] != true || !strings.Contains(msg, "SMS not sent") {
				t.Fatal("missing delivery diagnostics")
			}
			if tc.want == smsDeliveryUnavailable {
				if _, found := entry["code"]; found || strings.Contains(msg, code) {
					t.Fatal("unexpected verification code in logs")
				}
			} else if entry["code"] != code {
				t.Fatal("missing local test code")
			}
			for k := range entry {
				switch k {
				case "time", "level", "msg", "delivery", "resend", "code":
				default:
					t.Fatalf("unexpected SMS log field %q", k)
				}
			}
		})
	}
}
