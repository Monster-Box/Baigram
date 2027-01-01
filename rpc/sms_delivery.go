package rpc

import (
	"context"
	"log/slog"
	"net"
)

// The pinned TL schema has no auth.sentCodeTypeTest. Delivery types are
// internal only. Clients still get auth.sentCodeTypeSms.
type smsDelivery string

const (
	smsDeliveryTest        smsDelivery = "Test"
	smsDeliveryLocalTest   smsDelivery = "LocalTest"
	smsDeliveryUnavailable smsDelivery = "Unavailable"
)

// SetLocalTestSMSLog allows local SMS simulation when testing random codes.
// Only enable at startup on a loopback listener with LOCAL_TEST_SMS_LOG=true.
func (d *Dispatcher) SetLocalTestSMSLog(enabled bool) { d.localTestSMSLog = enabled }

func (d *Dispatcher) currentSMSDelivery(ctx context.Context) smsDelivery {
	if testModeEnabled() {
		return smsDeliveryTest
	}
	if d.localTestSMSLog {
		if sess := rpcSession(ctx); sess != nil && net.ParseIP(sess.LastIP()).IsLoopback() {
			return smsDeliveryLocalTest
		}
	}
	return smsDeliveryUnavailable
}

// Temporary until an SMS provider is connected. Only call this for the SMS
// route, after the code was saved. Keep identifiers and hashes out of logs.
func (delivery smsDelivery) logCode(log *slog.Logger, purpose, code string, resend bool) {
	if delivery != smsDeliveryTest && delivery != smsDeliveryLocalTest {
		log.Warn("auth: "+purpose+" code (SMS not sent)", "delivery", delivery, "resend", resend)
		return
	}
	log.Info("auth: "+purpose+" code (local only, SMS not sent)", "delivery", delivery, "resend", resend, "code", code)
}
