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
	st, err := Open(Config{
		MySQLHost: "127.0.0.1", MySQLPort: 3306, MySQLUser: "root",
		MySQLDatabase: "baigram_test", RedisHost: "127.0.0.1", RedisPort: 6380, RedisDB: 9,
		SendCodeCooldown: 60 * time.Second, MaxSendCodePerIP: 2, MaxSendCodeGlobal: 4,
	})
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
	st, err := Open(Config{
		MySQLHost: "127.0.0.1", MySQLPort: 3306, MySQLUser: "root",
		MySQLDatabase: "baigram_test", RedisHost: "127.0.0.1", RedisPort: 6380, RedisDB: 9,
	})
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
