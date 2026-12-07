package database

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/redis/go-redis/v9"
	"time"
)

//code ttl 5mins
const codeTTL = 5 * time.Minute

//max tries
const maxCodeAttempts = 4

//redis lua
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

//with ttl lua
const incrWithTTLLua = `
local n = redis.call('INCR', KEYS[1])
if n == 1 then redis.call('EXPIRE', KEYS[1], ARGV[1]) end
return n
`

//take sign up lua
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

//phkey
func validPhoneKey(phone string) bool {
	return len(phone) > 0 && len(phone) <= 32
}

func (s *Store) AllowSendCode(ctx context.Context, phone, ip string) error {
	if !validPhoneKey(phone) {
		return fmt.Errorf("database: invalid phone") //回报
	}
	//one code per phone per cooldown window
	ok, err := s.Redis.SetNX(ctx, "auth:sendcode:phone:"+phone, "1", s.sendCodeCooldown).Result()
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

// SaveCode stores phone_code_hash -> code in Redis with TTL.
// Returns the generated code and a random phone_code_hash (hex).
func (s *Store) SaveCode(ctx context.Context, phone string, testMode bool) (code string, hash string, err error) {
	if !validPhoneKey(phone) {
		return "", "", fmt.Errorf("database: invalid phone")
	}
	if testMode {
		code = "22222"
	} else {
		var b [5]byte
		if _, err := rand.Read(b[:]); err != nil {
			return "", "", err
		}
		n := binary.LittleEndian.Uint32(b[:4]) % 100000
		code = fmt.Sprintf("%05d", n)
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

// PhoneForHash returns the phone associated with a phone_code_hash.
func (s *Store) PhoneForHash(ctx context.Context, hash string) (string, error) {
	v, err := s.Redis.Get(ctx, "phone_hash:"+hash).Result()
	if err != nil {
		return "", err
	}
	return v, nil
}
