package rpc

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func TestReportMissingCodeRecordsDiagnostics(t *testing.T) {
	if !isPreLogin(layerx.SymAuthReportMissingCode) {
		t.Fatal("reportMissingCode must be a pre-login method")
	}
	st := openTestStore(t)
	d := newAuthFlowDispatcher(t, st)
	ctx := context.Background()
	u := newTestUser(t, st, "RepM")
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_delivery_reports WHERE issued_user_id=?`, u.ID)
		canonical, _ := normalizePhone(u.Phone)
		_ = st.Redis.Del(ctx, "auth:sendcode:phone:"+canonical, "auth:sendcode:ip:unknown", "auth:sendcode:global").Err()
	})
	oldKey := normalizeKeyHex(newAuthTestSession(t).AuthKey.AuthKeyIDHex())
	seedAuthorization(t, st, u.ID, oldKey, "Old Device", 0, false)

	sent := callAuthRPC(t, d, &tg.AuthSendCodeRequest{
		PhoneNumber: u.Phone, APIID: 2040, APIHash: "test",
	}).(*tg.AuthSentCode)
	if _, ok := sent.Type.(*tg.AuthSentCodeTypeApp); !ok {
		t.Fatalf("sendCode type = %T, want App", sent.Type)
	}
	sess := newAuthTestSession(t)
	sess.ID = 4242
	sess.SetDeviceInfo(mtp.DeviceInfo{APID: 2040})
	req := &tg.AuthReportMissingCodeRequest{
		PhoneNumber: u.Phone, PhoneCodeHash: sent.PhoneCodeHash, Mnc: "46000",
	}
	out, err := callRPCAsErr(t, d, sess, req)
	if err != nil {
		t.Fatalf("reportMissingCode: %v", err)
	}
	if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("reportMissingCode returned %T, want BoolTrue", out)
	}

	canonical, ok := normalizePhone(u.Phone)
	if !ok {
		t.Fatalf("normalizePhone(%q)", u.Phone)
	}
	phoneHash := sha256Hex(canonical)
	codeHash := sha256Hex(sent.PhoneCodeHash)
	var authKeyID, clientType, channel, mnc string
	var sessionID, issuedUserID int64
	if err := st.DB.QueryRowContext(ctx,
		`SELECT auth_key_id, session_id, client_type, channel, mnc, issued_user_id
		 FROM auth_delivery_reports WHERE phone_hash=? AND code_hash=?`,
		phoneHash, codeHash).Scan(&authKeyID, &sessionID, &clientType, &channel, &mnc, &issuedUserID); err != nil {
		t.Fatalf("query report: %v", err)
	}
	if authKeyID != normalizeKeyHex(sess.AuthKey.AuthKeyIDHex()) || sessionID != 4242 ||
		clientType != "desktop" || channel != "device" || mnc != "46000" || issuedUserID != u.ID {
		t.Fatalf("report row = %s/%d/%s/%s/%s/%d", authKeyID, sessionID, clientType, channel, mnc, issuedUserID)
	}

	// Same report again is deduplicated.
	if _, err := callRPCAsErr(t, d, sess, req); err != nil {
		t.Fatalf("duplicate report: %v", err)
	}
	var count int
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM auth_delivery_reports WHERE phone_hash=? AND code_hash=?`,
		phoneHash, codeHash).Scan(&count); err != nil {
		t.Fatalf("count reports: %v", err)
	}
	if count != 1 {
		t.Fatalf("deduped report count = %d, want 1", count)
	}

	// Unknown hash -> expired.
	_, err = callRPCAsErr(t, d, sess, &tg.AuthReportMissingCodeRequest{
		PhoneNumber: u.Phone, PhoneCodeHash: strings.Repeat("0", 32), Mnc: "46000",
	})
	requireRPCError(t, err, "PHONE_CODE_EXPIRED")

	// Mismatched phone -> invalid.
	other := newTestUser(t, st, "RepO")
	_, err = callRPCAsErr(t, d, sess, &tg.AuthReportMissingCodeRequest{
		PhoneNumber: other.Phone, PhoneCodeHash: sent.PhoneCodeHash, Mnc: "46000",
	})
	requireRPCError(t, err, "PHONE_CODE_INVALID")

	// Invalid MNC -> invalid.
	_, err = callRPCAsErr(t, d, sess, &tg.AuthReportMissingCodeRequest{
		PhoneNumber: u.Phone, PhoneCodeHash: sent.PhoneCodeHash, Mnc: "abc",
	})
	requireRPCError(t, err, "PHONE_CODE_INVALID")

	// A code that was already verified is no longer reportable.
	issuedCode, err := st.Redis.Get(ctx, "phone_code:"+sent.PhoneCodeHash).Result()
	if err != nil {
		t.Fatalf("read issued code: %v", err)
	}
	if err := st.VerifyCode(ctx, sent.PhoneCodeHash, issuedCode); err != nil {
		t.Fatalf("verify code: %v", err)
	}
	_, err = callRPCAsErr(t, d, sess, &tg.AuthReportMissingCodeRequest{
		PhoneNumber: u.Phone, PhoneCodeHash: sent.PhoneCodeHash, Mnc: "46000",
	})
	requireRPCError(t, err, "PHONE_CODE_EXPIRED")

	// Missing session id -> internal.
	noSession := newAuthTestSession(t)
	noSession.ID = 0
	_, err = callRPCAsErr(t, d, noSession, req)
	requireRPCError(t, err, "INTERNAL")
}

func TestReportMissingCodeRecordsPermanentAuthKey(t *testing.T) {
	st := openTestStore(t)
	d := newAuthFlowDispatcher(t, st)
	ctx := context.Background()
	u := newTestUser(t, st, "RepK")
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_delivery_reports WHERE issued_user_id=?`, u.ID)
		canonical, _ := normalizePhone(u.Phone)
		_ = st.Redis.Del(ctx, "auth:sendcode:phone:"+canonical, "auth:sendcode:ip:unknown", "auth:sendcode:global").Err()
	})
	oldKey := normalizeKeyHex(newAuthTestSession(t).AuthKey.AuthKeyIDHex())
	seedAuthorization(t, st, u.ID, oldKey, "Old Device", 0, false)
	sent := callAuthRPC(t, d, &tg.AuthSendCodeRequest{
		PhoneNumber: u.Phone, APIID: 2040, APIHash: "test",
	}).(*tg.AuthSentCode)

	// A temp-key session carries the permanent key as its identity.
	permKey := normalizeKeyHex(newAuthTestSession(t).AuthKey.AuthKeyIDHex())
	sess := newAuthTestSession(t)
	sess.ID = 4343
	sess.SetIdentityKeyHex(permKey)
	sess.SetDeviceInfo(mtp.DeviceInfo{APID: 2040})
	if _, err := callRPCAsErr(t, d, sess, &tg.AuthReportMissingCodeRequest{
		PhoneNumber: u.Phone, PhoneCodeHash: sent.PhoneCodeHash, Mnc: "46000",
	}); err != nil {
		t.Fatalf("reportMissingCode: %v", err)
	}
	var authKeyID string
	if err := st.DB.QueryRowContext(ctx,
		`SELECT auth_key_id FROM auth_delivery_reports WHERE issued_user_id=?`, u.ID).Scan(&authKeyID); err != nil {
		t.Fatalf("query report: %v", err)
	}
	if authKeyID != permKey {
		t.Fatalf("auth_key_id = %s, want permanent key %s", authKeyID, permKey)
	}
}

func TestReportMissingCodeRateLimited(t *testing.T) {
	st := openTestStore(t)
	d := newAuthFlowDispatcher(t, st)
	ctx := context.Background()
	u := newTestUser(t, st, "RepR")
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_delivery_reports WHERE issued_user_id=?`, u.ID)
		canonical, _ := normalizePhone(u.Phone)
		_ = st.Redis.Del(ctx, "auth:sendcode:phone:"+canonical, "auth:sendcode:ip:unknown", "auth:sendcode:global").Err()
	})
	oldKey := normalizeKeyHex(newAuthTestSession(t).AuthKey.AuthKeyIDHex())
	seedAuthorization(t, st, u.ID, oldKey, "Old Device", 0, false)
	sent := callAuthRPC(t, d, &tg.AuthSendCodeRequest{
		PhoneNumber: u.Phone, APIID: 2040, APIHash: "test",
	}).(*tg.AuthSentCode)

	sess := newAuthTestSession(t)
	sess.SetDeviceInfo(mtp.DeviceInfo{APID: 2040})
	req := &tg.AuthReportMissingCodeRequest{
		PhoneNumber: u.Phone, PhoneCodeHash: sent.PhoneCodeHash, Mnc: "46000",
	}
	for i := 0; i < database.MaxAuthDeliveryReportsPerHour; i++ {
		sess.ID = int64(5000 + i)
		if _, err := callRPCAsErr(t, d, sess, req); err != nil {
			t.Fatalf("report %d: %v", i, err)
		}
	}
	sess.ID = 9999
	_, err := callRPCAsErr(t, d, sess, req)
	requireRPCError(t, err, "FLOOD_WAIT_60")
}
