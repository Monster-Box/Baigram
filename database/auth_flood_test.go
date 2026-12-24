package database

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestAllowSendCodeFlood(t *testing.T) {
	ctx := context.Background()
	cfg := testStoreConfig()
	cfg.SendCodeCooldown = 60 * time.Second
	cfg.MaxSendCodePerIP = 2
	cfg.MaxSendCodeGlobal = 4
	st, err := Open(cfg)
	if err != nil {
		t.Skipf("local mysql/redis not available: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	phone := fmt.Sprintf("+86137%08d", time.Now().UnixNano()%100000000)
	ip := fmt.Sprintf("10.9.%d.%d", time.Now().UnixNano()%255, time.Now().UnixNano()/1000%255)
	keys := []string{
		"auth:sendcode:phone:" + phone,
		"auth:sendcode:ip:" + ip,
		"auth:sendcode:global",
	}
	_ = st.Redis.Del(ctx, keys...).Err()
	//fix: defer runs before st.Close, t.Cleanup runs after and would fail
	defer func() { _ = st.Redis.Del(context.Background(), keys...).Err() }()

	if err := st.AllowSendCode(ctx, phone, ip); err != nil {
		t.Fatalf("first code request: %v", err)
	}
	if err := st.AllowSendCode(ctx, phone, ip); !errors.Is(err, ErrSendCodeFlood) {
		t.Fatalf("same phone within cooldown: got %v", err)
	}
	phone2 := phone + "1"
	if err := st.AllowSendCode(ctx, phone2, ip); err != nil {
		t.Fatalf("different phone same ip: %v", err)
	}
	phone3 := phone + "2"
	if err := st.AllowSendCode(ctx, phone3, ip); !errors.Is(err, ErrSendCodeFlood) {
		t.Fatalf("per-ip cap: got %v", err)
	}
	_ = st.Redis.Del(ctx, "auth:sendcode:phone:"+phone2, "auth:sendcode:phone:"+phone3).Err()
}

func TestVerifyCodeAttemptLimit(t *testing.T) {
	ctx := context.Background()
	st, err := Open(testStoreConfig())
	if err != nil {
		t.Skipf("local mysql/redis not available: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	phone := fmt.Sprintf("+86137%08d", time.Now().UnixNano()%100000000)
	_, hash, err := st.SaveCode(ctx, phone, true)
	if err != nil {
		t.Fatalf("save code: %v", err)
	}
	attemptKey := "phone_attempts:" + hash
	defer func() {
		_ = st.Redis.Del(context.Background(),
			"phone_code:"+hash, "phone_hash:"+hash, attemptKey).Err()
	}()

	for i := 0; i < maxCodeAttempts; i++ {
		if err := st.VerifyCode(ctx, hash, "00000"); !errors.Is(err, ErrCodeMismatch) {
			t.Fatalf("attempt %d: got %v, want mismatch", i+1, err)
		}
	}
	if err := st.VerifyCode(ctx, hash, "00000"); !errors.Is(err, ErrCodeTooManyAttempts) {
		t.Fatalf("attempt %d: got %v, want too many attempts", maxCodeAttempts+1, err)
	}
	if err := st.VerifyCode(ctx, hash, "22222"); !errors.Is(err, ErrCodeNotFound) {
		t.Fatalf("code after lockout: got %v, want not found", err)
	}
}

func TestAllowResendCodeIgnoresInitialPhoneCooldown(t *testing.T) {
	ctx := context.Background()
	cfg := testStoreConfig()
	cfg.SendCodeCooldown = 60 * time.Second
	cfg.MaxSendCodePerIP = 7
	cfg.MaxSendCodeGlobal = 0
	st, err := Open(cfg)
	if err != nil {
		t.Skipf("local mysql/redis not available: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	phone := fmt.Sprintf("+86139%08d", time.Now().UnixNano()%100000000)
	ip := fmt.Sprintf("10.8.%d.%d", time.Now().UnixNano()%255, time.Now().UnixNano()/1000%255)
	keys := []string{
		"auth:sendcode:phone:" + phone,
		"auth:sendcode:resend:" + phone,
		"auth:sendcode:ip:" + ip,
	}
	_ = st.Redis.Del(ctx, keys...).Err()
	defer func() { _ = st.Redis.Del(context.Background(), keys...).Err() }()

	if err := st.AllowSendCode(ctx, phone, ip); err != nil {
		t.Fatalf("sendCode: %v", err)
	}
	// Immediate resend is allowed despite the initial phone cooldown.
	if err := st.AllowResendCode(ctx, phone, ip); err != nil {
		t.Fatalf("first resend: %v", err)
	}
	// A second immediate resend is blocked by the resend cooldown.
	if err := st.AllowResendCode(ctx, phone, ip); !errors.Is(err, ErrSendCodeFlood) {
		t.Fatalf("second resend: got %v, want flood", err)
	}
	// Resends share the per-IP counter.
	if n, err := st.Redis.Get(ctx, "auth:sendcode:ip:"+ip).Int(); err != nil || n != 2 {
		t.Fatalf("per-ip counter = %d, err=%v; want 2", n, err)
	}
}

func TestReleaseSendCodeRefundsCooldown(t *testing.T) {
	ctx := context.Background()
	cfg := testStoreConfig()
	cfg.SendCodeCooldown = 60 * time.Second
	cfg.MaxSendCodePerIP = 2
	cfg.MaxSendCodeGlobal = 0
	st, err := Open(cfg)
	if err != nil {
		t.Skipf("local mysql/redis not available: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	phone := fmt.Sprintf("+86135%08d", time.Now().UnixNano()%100000000)
	ip := fmt.Sprintf("10.7.%d.%d", time.Now().UnixNano()%255, time.Now().UnixNano()/1000%255)
	keys := []string{
		"auth:sendcode:phone:" + phone,
		"auth:sendcode:resend:" + phone,
		"auth:sendcode:ip:" + ip,
	}
	_ = st.Redis.Del(ctx, keys...).Err()
	defer func() { _ = st.Redis.Del(context.Background(), keys...).Err() }()

	if err := st.AllowSendCode(ctx, phone, ip); err != nil {
		t.Fatalf("first sendCode: %v", err)
	}
	// Failed delivery releases the phone cooldown and refunds the IP slot.
	if err := st.ReleaseSendCode(ctx, phone, ip); err != nil {
		t.Fatalf("release: %v", err)
	}
	if err := st.AllowSendCode(ctx, phone, ip); err != nil {
		t.Fatalf("retry after release: %v", err)
	}
	if err := st.AllowResendCode(ctx, phone, ip); err != nil {
		t.Fatalf("resend after sendCode: %v", err)
	}
	if err := st.AllowResendCode(ctx, phone, ip); !errors.Is(err, ErrSendCodeFlood) {
		t.Fatalf("second immediate resend: got %v, want flood", err)
	}
	if err := st.ReleaseResendCode(ctx, phone, ip); err != nil {
		t.Fatalf("release resend: %v", err)
	}
	if err := st.AllowResendCode(ctx, phone, ip); err != nil {
		t.Fatalf("resend retry after release: %v", err)
	}
	if n, err := st.Redis.Get(ctx, "auth:sendcode:ip:"+ip).Int(); err != nil || n != 2 {
		t.Fatalf("per-ip counter = %d, err=%v; want 2", n, err)
	}
}

func TestRestoreResendCodeRollsBack(t *testing.T) {
	ctx := context.Background()
	st, err := Open(testStoreConfig())
	if err != nil {
		t.Skipf("local mysql/redis not available: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	phone := fmt.Sprintf("+86136%08d", time.Now().UnixNano()%100000000)
	code1, hash, err := st.SaveCode(ctx, phone, false)
	if err != nil {
		t.Fatalf("save code: %v", err)
	}
	defer func() {
		_ = st.Redis.Del(context.Background(),
			"phone_code:"+hash, "phone_hash:"+hash, "phone_attempts:"+hash, "phone_channel:"+hash).Err()
	}()

	res, err := st.ResendCode(ctx, hash, phone, false)
	if err != nil {
		t.Fatalf("resend: %v", err)
	}
	if res.Previous != code1 || res.PreviousPTL <= 0 {
		t.Fatalf("resend previous = %q ttl=%v, want %q with positive ttl", res.Previous, res.PreviousPTL, code1)
	}
	// Failed delivery rolls back to the previously delivered code.
	if err := st.RestoreResendCode(ctx, hash, res); err != nil {
		t.Fatalf("restore: %v", err)
	}
	if err := st.VerifyCode(ctx, hash, code1); err != nil {
		t.Fatalf("previous code unusable after restore: %v", err)
	}
}

func TestCodeReportable(t *testing.T) {
	ctx := context.Background()
	st, err := Open(testStoreConfig())
	if err != nil {
		t.Skipf("local mysql/redis not available: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	phone := fmt.Sprintf("+86134%08d", time.Now().UnixNano()%100000000)
	code, hash, err := st.SaveCode(ctx, phone, false)
	if err != nil {
		t.Fatalf("save code: %v", err)
	}
	defer func() {
		_ = st.Redis.Del(context.Background(),
			"phone_code:"+hash, "phone_hash:"+hash, "phone_attempts:"+hash, "phone_channel:"+hash).Err()
	}()

	if _, ok, err := st.CodeReportable(ctx, hash); err != nil || ok {
		t.Fatalf("code without channel reportable=%v err=%v, want false", ok, err)
	}
	if err := st.SetCodeChannel(ctx, hash, "device"); err != nil {
		t.Fatalf("set channel: %v", err)
	}
	if channel, ok, err := st.CodeReportable(ctx, hash); err != nil || !ok || channel != "device" {
		t.Fatalf("live code reportable=%v channel=%q err=%v", ok, channel, err)
	}
	if err := st.VerifyCode(ctx, hash, code); err != nil {
		t.Fatalf("verify: %v", err)
	}
	if _, ok, err := st.CodeReportable(ctx, hash); err != nil || ok {
		t.Fatalf("verified code reportable=%v err=%v, want false", ok, err)
	}

	_, hash2, err := st.SaveCode(ctx, phone, false)
	if err != nil {
		t.Fatalf("save code 2: %v", err)
	}
	defer func() {
		_ = st.Redis.Del(context.Background(),
			"phone_code:"+hash2, "phone_hash:"+hash2, "phone_attempts:"+hash2, "phone_channel:"+hash2).Err()
	}()
	if err := st.SetCodeChannel(ctx, hash2, "sms"); err != nil {
		t.Fatalf("set channel 2: %v", err)
	}
	if err := st.CancelCode(ctx, hash2, phone); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if _, ok, err := st.CodeReportable(ctx, hash2); err != nil || ok {
		t.Fatalf("cancelled code reportable=%v err=%v, want false", ok, err)
	}
}
