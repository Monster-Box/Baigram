package database

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// code ttl 5mins
const codeTTL = 5 * time.Minute

// max tries
const maxCodeAttempts = 4

// redis lua
const verifyCodeLua = `
local v = redis.call('GET', KEYS[1])
if not v then return 0 end
local tries = redis.call('INCR', KEYS[3])
if tries == 1 then redis.call('EXPIRE', KEYS[3], ARGV[3]) end
if tries > tonumber(ARGV[2]) then
  redis.call('DEL', KEYS[1])
  redis.call('DEL', KEYS[2])
  redis.call('DEL', KEYS[3])
  return -2
end
if v ~= ARGV[1] then return -1 end
redis.call('DEL', KEYS[1])
redis.call('DEL', KEYS[2])
redis.call('DEL', KEYS[3])
return 1
`

// with ttl lua
const incrWithTTLLua = `
local n = redis.call('INCR', KEYS[1])
if n == 1 then redis.call('EXPIRE', KEYS[1], ARGV[1]) end
return n
`

// take sign up lua
const takeSignupLua = `
local v = redis.call('GET', KEYS[1])
if not v then return nil end
redis.call('DEL', KEYS[1])
return v
`

var (
	ErrCodeNotFound        = errors.New("verification code not found")
	ErrCodeMismatch        = errors.New("verification code mismatch")
	ErrCodeTooManyAttempts = errors.New("too many code attempts")
	ErrSendCodeFlood       = errors.New("too many verification code requests")
)

// phkey
func validPhoneKey(phone string) bool {
	return len(phone) > 0 && len(phone) <= 32
}

func (s *Store) AllowSendCode(ctx context.Context, phone, ip string) error {
	return s.allowSendCode(ctx, "auth:sendcode:phone:"+phone, phone, ip)
}

const (
	passwordRecoveryCodePerUserPerHour = 5
	passwordRecoveryCodePerIPPerHour   = 10
	confirmPhoneCodePerUserPerHour     = 5
	confirmPhoneCodePerIPPerHour       = 10
)

// allowScopedCode limits how often a 2FA-related code can be issued per user
// and per IP. Unlike AllowSendCode there is no phone cooldown; the counters are
// fixed one-hour windows.
func (s *Store) allowScopedCode(ctx context.Context, scope string, userID int64, ip string, limitUser, limitIP int64) error {
	if s.Redis == nil {
		return nil
	}
	script := redis.NewScript(incrWithTTLLua)
	window := int64(time.Hour / time.Second)
	if userID > 0 && limitUser > 0 {
		n, err := script.Run(ctx, s.Redis, []string{"auth:" + scope + ":user:" + strconv.FormatInt(userID, 10)},
			window, limitUser).Int()
		if err != nil {
			return fmt.Errorf("redis %s user limit: %w", scope, err)
		}
		if int64(n) > limitUser {
			return ErrSendCodeFlood
		}
	}
	if ip != "" && limitIP > 0 {
		n, err := script.Run(ctx, s.Redis, []string{"auth:" + scope + ":ip:" + ip}, window, limitIP).Int()
		if err != nil {
			return fmt.Errorf("redis %s ip limit: %w", scope, err)
		}
		if int64(n) > limitIP {
			return ErrSendCodeFlood
		}
	}
	return nil
}

// AllowPasswordRecoveryCode limits auth.requestPasswordRecovery per user/IP.
func (s *Store) AllowPasswordRecoveryCode(ctx context.Context, userID int64, ip string) error {
	return s.allowScopedCode(ctx, "password_recovery", userID, ip,
		passwordRecoveryCodePerUserPerHour, passwordRecoveryCodePerIPPerHour)
}

// AllowConfirmPhoneCode limits account.sendConfirmPhoneCode per user/IP.
func (s *Store) AllowConfirmPhoneCode(ctx context.Context, userID int64, ip string) error {
	return s.allowScopedCode(ctx, "confirm_phone", userID, ip,
		confirmPhoneCodePerUserPerHour, confirmPhoneCodePerIPPerHour)
}

// AllowResendCode applies the per-IP/global counters without the phone cooldown
// set by the initial sendCode, using a separate cooldown key for resends.
func (s *Store) AllowResendCode(ctx context.Context, phone, ip string) error {
	return s.allowSendCode(ctx, "auth:sendcode:resend:"+phone, phone, ip)
}

// ReleaseSendCode undoes AllowSendCode when the issued code could not be
// delivered: the phone cooldown is dropped and the per-IP/global counters are
// refunded so the client can retry immediately.
func (s *Store) ReleaseSendCode(ctx context.Context, phone, ip string) error {
	return s.releaseSendCode(ctx, "auth:sendcode:phone:"+phone, ip)
}

// ReleaseResendCode undoes AllowResendCode on a failed resend delivery.
func (s *Store) ReleaseResendCode(ctx context.Context, phone, ip string) error {
	return s.releaseSendCode(ctx, "auth:sendcode:resend:"+phone, ip)
}

const releaseSendCodeLua = `
if redis.call('GET', KEYS[1]) == '1' then
  redis.call('DEL', KEYS[1])
end
local n = redis.call('GET', KEYS[2])
if n and tonumber(n) > 0 then
  redis.call('DECR', KEYS[2])
end
local g = redis.call('GET', KEYS[3])
if g and tonumber(g) > 0 then
  redis.call('DECR', KEYS[3])
end
return 1
`

func (s *Store) releaseSendCode(ctx context.Context, phoneKey, ip string) error {
	if ip == "" {
		ip = "unknown"
	}
	err := redis.NewScript(releaseSendCodeLua).Run(ctx, s.Redis,
		[]string{phoneKey, "auth:sendcode:ip:" + ip, "auth:sendcode:global"}).Err()
	if err != nil {
		return fmt.Errorf("redis release sendcode: %w", err)
	}
	return nil
}

func (s *Store) allowSendCode(ctx context.Context, phoneKey, phone, ip string) error {
	if !validPhoneKey(phone) {
		return fmt.Errorf("database: invalid phone") //回报
	}
	//one code per phone per cooldown window
	ok, err := s.Redis.SetNX(ctx, phoneKey, "1", s.sendCodeCooldown).Result()
	if err != nil {
		return fmt.Errorf("redis sendcode phone: %w", err)
	}
	if !ok {
		return ErrSendCodeFlood
	}
	if ip == "" {
		ip = "unknown"
	}
	script := redis.NewScript(incrWithTTLLua)
	window := int64(time.Hour / time.Second)
	ipKey := "auth:sendcode:ip:" + ip
	n, err := script.Run(ctx, s.Redis, []string{ipKey}, window, s.maxSendCodePerIP).Int()
	if err != nil {
		return fmt.Errorf("redis sendcode ip: %w", err)
	}
	if n > s.maxSendCodePerIP {
		return ErrSendCodeFlood
	}
	if s.maxSendCodeGlobal > 0 {
		n, err = script.Run(ctx, s.Redis, []string{"auth:sendcode:global"}, window, s.maxSendCodeGlobal).Int()
		if err != nil {
			return fmt.Errorf("redis sendcode global: %w", err)
		}
		if n > s.maxSendCodeGlobal {
			return ErrSendCodeFlood
		}
	}
	return nil
}

// resendCodeLua rotates the code and returns {1, previous code, previous PTTL};
// the previous value lets a failed delivery be rolled back.
const resendCodeLua = `
local v = redis.call('GET', KEYS[2])
if not v then return {0, '', 0} end
if v ~= ARGV[2] then return {0, '', 0} end
local old = redis.call('GET', KEYS[1]) or ''
local pttl = redis.call('PTTL', KEYS[1])
redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[3])
redis.call('SET', KEYS[2], ARGV[2], 'EX', ARGV[3])
redis.call('DEL', KEYS[3], KEYS[4])
return {1, old, pttl}
`

// restoreResendCodeLua puts back the previous code only if the current code is
// still the one that failed to deliver, so a concurrent resend is not clobbered.
const restoreResendCodeLua = `
local cur = redis.call('GET', KEYS[1])
if cur ~= ARGV[3] then return 0 end
if ARGV[1] == '' then
  redis.call('DEL', KEYS[1])
  return 1
end
local pttl = tonumber(ARGV[2])
if pttl and pttl > 0 then
  redis.call('SET', KEYS[1], ARGV[1], 'PX', pttl)
else
  redis.call('SET', KEYS[1], ARGV[1])
end
return 1
`

const cancelCodeLua = `
local v = redis.call('GET', KEYS[2])
if not v then return 0 end
if v ~= ARGV[1] then return 0 end
redis.call('DEL', KEYS[1], KEYS[2], KEYS[3], KEYS[4], KEYS[5])
return 1
`

func generateLoginCode(testMode bool) (string, error) {
	if testMode {
		return "22222", nil
	}
	var b [5]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	n := binary.LittleEndian.Uint32(b[:4]) % 100000
	return fmt.Sprintf("%05d", n), nil
}

// SaveCode stores phone_code_hash -> code in Redis with TTL.
// Returns the generated code and a random phone_code_hash (hex).
func (s *Store) SaveCode(ctx context.Context, phone string, testMode bool) (code string, hash string, err error) {
	if !validPhoneKey(phone) {
		return "", "", fmt.Errorf("database: invalid phone")
	}
	code, err = generateLoginCode(testMode)
	if err != nil {
		return "", "", err
	}

	var hb [16]byte
	if _, err := rand.Read(hb[:]); err != nil {
		return "", "", err
	}
	hash = hex.EncodeToString(hb[:])

	key := "phone_code:" + hash
	if err := s.Redis.Set(ctx, key, code, codeTTL).Err(); err != nil {
		return "", "", fmt.Errorf("redis save code: %w", err)
	}
	//also remember which phone this hash belongs to
	if err := s.Redis.Set(ctx, "phone_hash:"+hash, phone, codeTTL).Err(); err != nil {
		return "", "", fmt.Errorf("redis save phone: %w", err)
	}
	return code, hash, nil
}

// ResendCodeResult carries the rotated code plus the previous code state so a
// failed delivery can be rolled back with RestoreResendCode.
type ResendCodeResult struct {
	Code        string
	Previous    string
	PreviousPTL time.Duration // remaining TTL of the previous code; <=0 means none
}

// ResendCode rotates the code for an existing hash without changing the hash,
// refreshing its TTL and clearing failed attempts. phone must equal the value
// originally stored for the hash.
func (s *Store) ResendCode(ctx context.Context, hash, phone string, testMode bool) (ResendCodeResult, error) {
	code, err := generateLoginCode(testMode)
	if err != nil {
		return ResendCodeResult{}, err
	}
	ttl := int64(codeTTL / time.Second)
	vals, err := redis.NewScript(resendCodeLua).Run(ctx, s.Redis,
		[]string{"phone_code:" + hash, "phone_hash:" + hash, "phone_attempts:" + hash, "pending_signup:" + hash},
		code, phone, ttl).Slice()
	if err != nil {
		return ResendCodeResult{}, fmt.Errorf("redis resend code: %w", err)
	}
	if len(vals) != 3 {
		return ResendCodeResult{}, fmt.Errorf("redis resend code: unexpected reply %v", vals)
	}
	ok, err := redisInt64(vals[0])
	if err != nil {
		return ResendCodeResult{}, fmt.Errorf("redis resend code: %w", err)
	}
	if ok == 0 {
		return ResendCodeResult{}, ErrCodeNotFound
	}
	prev, _ := vals[1].(string)
	pttl, _ := redisInt64(vals[2])
	return ResendCodeResult{
		Code:        code,
		Previous:    prev,
		PreviousPTL: time.Duration(pttl) * time.Millisecond,
	}, nil
}

// RestoreResendCode rolls back a ResendCode whose code could not be delivered.
func (s *Store) RestoreResendCode(ctx context.Context, hash string, res ResendCodeResult) error {
	pttl := int64(res.PreviousPTL / time.Millisecond)
	if err := redis.NewScript(restoreResendCodeLua).Run(ctx, s.Redis,
		[]string{"phone_code:" + hash}, res.Previous, pttl, res.Code).Err(); err != nil {
		return fmt.Errorf("redis restore resend code: %w", err)
	}
	return nil
}

func redisInt64(v any) (int64, error) {
	switch n := v.(type) {
	case int64:
		return n, nil
	case string:
		var out int64
		if _, err := fmt.Sscan(n, &out); err != nil {
			return 0, err
		}
		return out, nil
	default:
		return 0, fmt.Errorf("unexpected redis value %T", v)
	}
}

// CancelCode deletes an existing phone_code_hash and its pending state.
func (s *Store) CancelCode(ctx context.Context, hash, phone string) error {
	v, err := redis.NewScript(cancelCodeLua).Run(ctx, s.Redis,
		[]string{"phone_code:" + hash, "phone_hash:" + hash, "phone_attempts:" + hash, "pending_signup:" + hash, "phone_channel:" + hash},
		phone).Int()
	if err != nil {
		return fmt.Errorf("redis cancel code: %w", err)
	}
	if v == 0 {
		return ErrCodeNotFound
	}
	return nil
}

func (s *Store) VerifyCode(ctx context.Context, hash, code string) error {
	key := "phone_code:" + hash
	phoneKey := "phone_hash:" + hash
	attemptKey := "phone_attempts:" + hash
	ttl := int64(codeTTL / time.Second)
	v, err := redis.NewScript(verifyCodeLua).Run(ctx, s.Redis,
		[]string{key, phoneKey, attemptKey}, code, maxCodeAttempts, ttl).Int()
	if err != nil {
		return fmt.Errorf("redis verify code: %w", err)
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

// MarkPendingSignup keeps a short-lived proof that the phone code was verified.
func (s *Store) MarkPendingSignup(ctx context.Context, hash, phone string) error {
	key := "pending_signup:" + hash
	if err := s.Redis.Set(ctx, key, phone, codeTTL).Err(); err != nil {
		return fmt.Errorf("redis mark signup: %w", err)
	}
	return nil
}

// TakePendingSignup consumes the signup proof exactly once.
func (s *Store) TakePendingSignup(ctx context.Context, hash string) (string, error) {
	key := "pending_signup:" + hash
	v, err := redis.NewScript(takeSignupLua).Run(ctx, s.Redis, []string{key}).Text()
	if errors.Is(err, redis.Nil) {
		return "", ErrCodeNotFound
	}
	if err != nil {
		return "", fmt.Errorf("redis take signup: %w", err)
	}
	return v, nil
}

// SetCodeChannel records how the current code for hash was delivered ("sms" or
// "device"), with the same TTL as the code itself.
func (s *Store) SetCodeChannel(ctx context.Context, hash, channel string) error {
	if err := s.Redis.Set(ctx, "phone_channel:"+hash, channel, codeTTL).Err(); err != nil {
		return fmt.Errorf("redis save code channel: %w", err)
	}
	return nil
}

// CodeChannel returns the recorded delivery channel for hash, if any.
func (s *Store) CodeChannel(ctx context.Context, hash string) (string, bool, error) {
	v, err := s.Redis.Get(ctx, "phone_channel:"+hash).Result()
	if errors.Is(err, redis.Nil) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("redis get code channel: %w", err)
	}
	return v, true, nil
}

// CodeReportable reports whether the login code for hash is still live and has
// a verifiable delivery channel. A code that was verified, cancelled, expired
// or exhausted is not reportable.
func (s *Store) CodeReportable(ctx context.Context, hash string) (string, bool, error) {
	pipe := s.Redis.Pipeline()
	codeCmd := pipe.Get(ctx, "phone_code:"+hash)
	chanCmd := pipe.Get(ctx, "phone_channel:"+hash)
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return "", false, fmt.Errorf("redis code reportable: %w", err)
	}
	if _, err := codeCmd.Result(); errors.Is(err, redis.Nil) {
		return "", false, nil
	} else if err != nil {
		return "", false, fmt.Errorf("redis code reportable: %w", err)
	}
	channel, err := chanCmd.Result()
	if errors.Is(err, redis.Nil) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("redis code reportable: %w", err)
	}
	if channel != "sms" && channel != "device" {
		return "", false, nil
	}
	return channel, true, nil
}

// PhoneForHash returns the phone associated with a phone_code_hash.
func (s *Store) PhoneForHash(ctx context.Context, hash string) (string, error) {
	v, err := s.Redis.Get(ctx, "phone_hash:"+hash).Result()
	if err != nil {
		return "", err
	}
	return v, nil
}
