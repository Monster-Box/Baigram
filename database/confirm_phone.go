package database

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	// ConfirmPhoneCodeTTL is how long a confirmphone SMS code stays valid.
	ConfirmPhoneCodeTTL  = 5 * time.Minute
	confirmPhoneMaxTries = 4
)

// ConfirmPhoneCode is the scoped OTP record for cancelling a pending account
// deletion through account.confirmPhone. It binds the code to the user, the
// auth key that requested it and the account phone number.
type ConfirmPhoneCode struct {
	Code      string `json:"code"`
	UserID    int64  `json:"user_id"`
	AuthKeyID string `json:"auth_key_id"`
	Phone     string `json:"phone"`
	DigestHex string `json:"digest_hex"`
}

const verifyConfirmPhoneCodeLua = `
local v = redis.call('GET', KEYS[1])
if not v then return 0 end
if v ~= ARGV[1] or ARGV[4] ~= ARGV[5] then
  local tries = redis.call('INCR', KEYS[2])
  if tries == 1 then redis.call('EXPIRE', KEYS[2], ARGV[3]) end
  if tries > tonumber(ARGV[2]) then
    redis.call('DEL', KEYS[1])
    redis.call('DEL', KEYS[2])
    return -2
  end
  return -1
end
redis.call('DEL', KEYS[1])
redis.call('DEL', KEYS[2])
return 1
`

func confirmPhoneCodeKey(hash string) string     { return "confirm_phone_code:" + hash }
func confirmPhoneAttemptsKey(hash string) string { return "confirm_phone_attempts:" + hash }

// SaveConfirmPhoneCode stores a confirmphone OTP record keyed by phone_code_hash.
func (s *Store) SaveConfirmPhoneCode(ctx context.Context, hash string, rec ConfirmPhoneCode, ttl time.Duration) error {
	if hash == "" || ttl <= 0 {
		return fmt.Errorf("confirm phone code: invalid hash or ttl")
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if err := s.Redis.Set(ctx, confirmPhoneCodeKey(hash), raw, ttl).Err(); err != nil {
		return fmt.Errorf("redis save confirm phone code: %w", err)
	}
	return nil
}

// GetConfirmPhoneCode returns the record and its raw stored JSON.
func (s *Store) GetConfirmPhoneCode(ctx context.Context, hash string) (ConfirmPhoneCode, string, bool, error) {
	raw, err := s.Redis.Get(ctx, confirmPhoneCodeKey(hash)).Result()
	if errors.Is(err, redis.Nil) {
		return ConfirmPhoneCode{}, "", false, nil
	}
	if err != nil {
		return ConfirmPhoneCode{}, "", false, fmt.Errorf("redis get confirm phone code: %w", err)
	}
	var rec ConfirmPhoneCode
	if err := json.Unmarshal([]byte(raw), &rec); err != nil {
		return ConfirmPhoneCode{}, "", false, fmt.Errorf("decode confirm phone code: %w", err)
	}
	return rec, raw, true, nil
}

// RotateConfirmPhoneCode replaces the code of an existing record (same hash and
// scope) and clears failed attempts. found is false when the record is gone.
func (s *Store) RotateConfirmPhoneCode(ctx context.Context, hash string, rec ConfirmPhoneCode, ttl time.Duration) (bool, error) {
	raw, err := json.Marshal(rec)
	if err != nil {
		return false, err
	}
	ok, err := s.Redis.SetXX(ctx, confirmPhoneCodeKey(hash), raw, ttl).Result()
	if err != nil {
		return false, fmt.Errorf("redis rotate confirm phone code: %w", err)
	}
	if !ok {
		return false, nil
	}
	if err := s.Redis.Del(ctx, confirmPhoneAttemptsKey(hash)).Err(); err != nil {
		return false, fmt.Errorf("redis reset confirm phone attempts: %w", err)
	}
	return true, nil
}

// VerifyConfirmPhoneCode atomically checks code against the exact stored record
// (expectedRaw must match byte for byte) and consumes it on success.
func (s *Store) VerifyConfirmPhoneCode(ctx context.Context, hash, expectedRaw, storedCode, code string) error {
	ttl := int64(ConfirmPhoneCodeTTL / time.Second)
	v, err := redis.NewScript(verifyConfirmPhoneCodeLua).Run(ctx, s.Redis,
		[]string{confirmPhoneCodeKey(hash), confirmPhoneAttemptsKey(hash)},
		expectedRaw, confirmPhoneMaxTries, ttl, storedCode, code).Int()
	if err != nil {
		return fmt.Errorf("redis verify confirm phone code: %w", err)
	}
	switch v {
	case 1:
		return nil
	case -1:
		return ErrCodeMismatch
	case -2:
		return ErrCodeTooManyAttempts
	default:
		return ErrCodeNotFound
	}
}

// CancelConfirmPhoneCode deletes a live confirmphone code record.
func (s *Store) CancelConfirmPhoneCode(ctx context.Context, hash string) error {
	n, err := s.Redis.Del(ctx, confirmPhoneCodeKey(hash), confirmPhoneAttemptsKey(hash)).Result()
	if err != nil {
		return fmt.Errorf("redis cancel confirm phone code: %w", err)
	}
	if n == 0 {
		return ErrCodeNotFound
	}
	return nil
}
