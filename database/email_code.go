package database

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// EmailSlot separates email flows from ordinary phone login. A signup can
// accept a phone code only after rotating to its dedicated phone stage.
type EmailSlot struct {
	key, attempts string
	TTL           time.Duration
}

func LoginEmailSlot(hash string) EmailSlot {
	return EmailSlot{"login_email:" + hash, "login_email_attempts:" + hash, codeTTL}
}

// Keep only the latest reset SMS for this phone. A reset credential must
// never be usable as an ordinary login, signup or change-email code.
func LoginEmailResetSlot(phone string) EmailSlot {
	id := fmt.Sprintf("%x", sha256.Sum256([]byte(phone)))
	return EmailSlot{"login_reset:" + id, "login_reset_attempts:" + id, codeTTL}
}

func ChangeEmailSlot(userID int64) EmailSlot {
	id := fmt.Sprint(userID)
	return EmailSlot{"change_email:" + id, "change_email_attempts:" + id, codeTTL}
}

func PasswordEmailSlot(userID int64, recovery bool) EmailSlot {
	id := fmt.Sprint(userID)
	if recovery {
		return EmailSlot{passwordRecoveryCodeKey(userID), "password_recovery_attempts:" + id, passwordRecoveryCodeTTL}
	}
	return EmailSlot{passwordEmailCodeKey(userID), "password_email_attempts:" + id, passwordEmailCodeTTL}
}

// EmailCode is an immutable snapshot. DeliveryID distinguishes resends even
// when the digits are identical. Pending codes can never be verified.
type EmailCode struct {
	DeliveryID, Purpose         string
	UserID                      int64
	Phone, Email, Code, Binding string
	Pending                     bool
	LoginVersion                int64  `json:",omitempty"`
	ResetDelivery               string `json:",omitempty"`
	SignupDelivery              string `json:",omitempty"`
}

// SRP challenges change on account.getPassword. Only stable password state
// and the recovery address belong in a code's binding.
func PasswordEmailBinding(p UserPassword) string {
	h := sha256.New()
	fmt.Fprintf(h, "%d:%d:%t:%s\x00", p.UserID, p.PasswordChangedAt, p.EmailConfirmed, p.RecoveryEmail)
	h.Write(p.SRPVerifier)
	return fmt.Sprintf("%x", h.Sum(nil))
}

func (s *Store) EmailSnapshot(ctx context.Context, slot EmailSlot) (EmailCode, error) {
	var rec EmailCode
	if s.Redis == nil {
		return rec, errors.New("email verification: redis unavailable")
	}
	raw, err := s.Redis.Get(ctx, slot.key).Bytes()
	if errors.Is(err, redis.Nil) {
		return rec, ErrCodeNotFound
	}
	if err != nil {
		return rec, err
	}
	// Legacy, unbound 2FA codes must expire rather than authorize a new address.
	if json.Unmarshal(raw, &rec) != nil || rec.DeliveryID == "" {
		return EmailCode{}, ErrCodeNotFound
	}
	return rec, nil
}

// Signup binds both proofs to one expiring flow. Rotate the public hash
// without extending the original deadline or reviving a consumed challenge.
const rotateSignupPhoneLua = `
if redis.call('GET', KEYS[1]) ~= ARGV[1] or redis.call('EXISTS', KEYS[3]) ~= 0 then return 0 end
local ttl = redis.call('PTTL', KEYS[1])
if ttl <= 0 then return 0 end
redis.call('SET', KEYS[3], ARGV[2], 'PX', ttl)
redis.call('DEL', KEYS[1], KEYS[2], KEYS[4])
return 1
`

func (s *Store) RotateSignupPhone(ctx context.Context, from EmailSlot, old, next EmailCode) error {
	to := LoginEmailSlot(next.DeliveryID)
	before, _ := json.Marshal(old)
	after, _ := json.Marshal(next)
	n, err := redis.NewScript(rotateSignupPhoneLua).Run(ctx, s.Redis,
		[]string{from.key, from.attempts, to.key, to.attempts}, before, after).Int()
	if err == nil && n != 1 {
		return ErrCodeNotFound
	}
	return err
}

// Atomically retire the email challenge (or the previous SMS on resend)
// and replace the one live reset code. A concurrent cancel or sign-in wins
// if and only if it consumes the exact snapshot first.
const rotateLoginResetLua = `
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
redis.call('DEL', KEYS[1], KEYS[2], KEYS[4])
redis.call('SET', KEYS[3], ARGV[2], 'PX', ARGV[3])
return 1
`

func (s *Store) RotateLoginResetCode(ctx context.Context, from EmailSlot, old, next EmailCode, ip string) error {
	if err := s.allowScopedCode(ctx, "login_email_reset", old.UserID, ip, 5, 10); err != nil {
		return err
	}
	to := LoginEmailResetSlot(old.Phone)
	before, _ := json.Marshal(old)
	after, _ := json.Marshal(next)
	n, err := redis.NewScript(rotateLoginResetLua).Run(ctx, s.Redis,
		[]string{from.key, from.attempts, to.key, to.attempts}, before, after, to.TTL.Milliseconds()).Int()
	if err == nil && n != 1 {
		return ErrCodeNotFound
	}
	return err
}

// A pending send supersedes all previous attempts. Its completion, cancellation,
// verification and rollback may only affect the exact snapshot read by the caller.
// In-place transitions never extend the original expiry.
const updateEmailCodeLua = `
local old = redis.call('GET', KEYS[1])
if ARGV[1] ~= '' and old ~= ARGV[1] then return 0 end
local ttl = tonumber(ARGV[3])
if ARGV[2] == '' then
  redis.call('DEL', KEYS[1], KEYS[2])
  return 1
end
if ttl <= 0 then
  ttl = redis.call('PTTL', KEYS[1])
  if ttl <= 0 then return 0 end
end
redis.call('SET', KEYS[1], ARGV[2], 'PX', ttl)
if ARGV[4] == '1' then redis.call('DEL', KEYS[2]) end
return ttl
`

func (s *Store) UpdateEmailCode(ctx context.Context, slot EmailSlot, old, next *EmailCode, renew bool) error {
	_, err := s.updateEmailCode(ctx, slot, old, next, renew)
	return err
}

// StageEmailCode starts a fresh attempt budget. A signup code replaces an
// existing setup marker and must expire no later than that marker.
func (s *Store) StageEmailCode(ctx context.Context, slot EmailSlot, old *EmailCode, next EmailCode) (time.Duration, error) {
	return s.updateEmailCode(ctx, slot, old, &next, old == nil)
}

func (s *Store) updateEmailCode(ctx context.Context, slot EmailSlot, old, next *EmailCode, renew bool) (time.Duration, error) {
	if s.Redis == nil || slot.key == "" {
		return 0, errors.New("invalid email code store or slot")
	}
	var expected, replacement []byte
	if old != nil {
		expected, _ = json.Marshal(old)
	}
	if next != nil {
		replacement, _ = json.Marshal(next)
	}
	var ttl int64
	if renew {
		ttl = slot.TTL.Milliseconds()
	}
	resetAttempts := renew || (next != nil && next.Pending)
	n, err := redis.NewScript(updateEmailCodeLua).Run(ctx, s.Redis, []string{slot.key, slot.attempts},
		string(expected), string(replacement), ttl, boolInt(resetAttempts)).Int64()
	if err != nil {
		return 0, err
	}
	if n == 0 {
		return 0, ErrCodeNotFound
	}
	return time.Duration(n) * time.Millisecond, nil
}

const verifyEmailCodeLua = `
local v = redis.call('GET', KEYS[1])
if not v or v ~= ARGV[1] then return 0 end
if ARGV[2] ~= '1' then
  local tries = redis.call('INCR', KEYS[2])
  if tries == 1 then redis.call('PEXPIRE', KEYS[2], ARGV[3]) end
  if tries > tonumber(ARGV[4]) then
    redis.call('DEL', KEYS[1], KEYS[2])
    return -2
  end
  return -1
end
if ARGV[5] == '1' then redis.call('DEL', KEYS[1], KEYS[2]) end
return 1
`

func (s *Store) VerifyEmailCode(ctx context.Context, slot EmailSlot, rec EmailCode, code string, consume bool) error {
	if rec.Pending || rec.Code == "" || rec.DeliveryID == "" {
		return ErrCodeNotFound
	}
	raw, _ := json.Marshal(rec)
	match := subtle.ConstantTimeCompare([]byte(rec.Code), []byte(code))
	v, err := redis.NewScript(verifyEmailCodeLua).Run(ctx, s.Redis, []string{slot.key, slot.attempts},
		raw, match, slot.TTL.Milliseconds(), passwordCodeMaxAttempts, boolInt(consume)).Int()
	if err != nil {
		return err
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

// AllowEmailCode limits setup and change by user/IP and all sends by recipient.
// Never put a raw email address in a rate-limit key.
func (s *Store) AllowEmailCode(ctx context.Context, userID int64, ip, email string) error {
	if s.Redis == nil {
		return errors.New("email verification: redis unavailable")
	}
	if err := s.allowScopedCode(ctx, "email_code", userID, ip, 5, 10); err != nil {
		return err
	}
	key := fmt.Sprintf("auth:email_code:recipient:%x", sha256.Sum256([]byte(email)))
	n, err := redis.NewScript(incrWithTTLLua).Run(ctx, s.Redis, []string{key}, 3600).Int()
	if err != nil {
		return err
	}
	if n > 5 {
		return ErrSendCodeFlood
	}
	return nil
}
