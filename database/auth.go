package database

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/redis/go-redis/v9"
	"strconv"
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

type User struct {
	ID        int64
	Phone     string
	Username  string
	FirstName string
	LastName  string
	Bio       string
	CreatedAt time.Time
}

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

// GetUserByPhone looks up a user by phone number.
func (s *Store) GetUserByPhone(ctx context.Context, phone string) (*User, error) {
	var u User
	err := s.DB.QueryRowContext(ctx,
		`SELECT id, phone, COALESCE(username,''), first_name, last_name, bio, created_at
		 FROM users WHERE phone=?`, phone,
	).Scan(&u.ID, &u.Phone, &u.Username, &u.FirstName, &u.LastName, &u.Bio, &u.CreatedAt)
	if err != nil {
		return nil, err
	}
	return &u, nil
}

func (s *Store) GetUserByID(ctx context.Context, id int64) (*User, error) {
	var u User
	err := s.DB.QueryRowContext(ctx,
		`SELECT id, phone, COALESCE(username,''), first_name, last_name, bio, created_at
		 FROM users WHERE id=?`, id,
	).Scan(&u.ID, &u.Phone, &u.Username, &u.FirstName, &u.LastName, &u.Bio, &u.CreatedAt)
	if err != nil {
		return nil, err
	}
	return &u, nil
}

func (s *Store) UpdateUserProfile(ctx context.Context, id int64, first, last, bio *string) (*User, error) {
	var f, l, b sql.NullString
	if first != nil {
		f = sql.NullString{String: *first, Valid: true}
	}
	if last != nil {
		l = sql.NullString{String: *last, Valid: true}
	}
	if bio != nil {
		b = sql.NullString{String: *bio, Valid: true}
	}
	if _, err := s.DB.ExecContext(ctx,
		`UPDATE users SET first_name=COALESCE(?, first_name), last_name=COALESCE(?, last_name), bio=COALESCE(?, bio) WHERE id=?`,
		f, l, b, id); err != nil {
		return nil, err
	}
	return s.GetUserByID(ctx, id)
}

// CreateUser inserts a new user.
func (s *Store) CreateUser(ctx context.Context, phone, first, last string) (*User, error) {
	res, err := s.DB.ExecContext(ctx,
		`INSERT INTO users (phone, first_name, last_name) VALUES (?,?,?)`, phone, first, last)
	if err != nil {
		return nil, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return nil, err
	}
	return &User{ID: id, Phone: phone, FirstName: first, LastName: last, CreatedAt: time.Now()}, nil
}

// FindOrCreateUser returns existing user or creates one.
func (s *Store) FindOrCreateUser(ctx context.Context, phone string) (*User, error) {
	if u, err := s.GetUserByPhone(ctx, phone); err == nil {
		return u, nil
	}
	return s.CreateUser(ctx, phone, "User", strconv.FormatInt(time.Now().UnixNano()%10000, 10))
}

// SaveAuthKey persists an auth_key for reconnect after restart.
func (s *Store) SaveAuthKey(ctx context.Context, authKeyIDHex string, key []byte, userID int64, keyType int, salt int64, expiresIn int, expiresAt int64) error {
	if keyType < 1 || keyType > 3 {
		return fmt.Errorf("refuse to persist auth key type=%d", keyType)
	}
	_, err := s.DB.ExecContext(ctx,
		`INSERT INTO auth_keys (auth_key_id, auth_key, user_id, key_type, server_salt, expires_in, expires_at)
		 VALUES (?,?,?,?,?,?,?)
		 ON DUPLICATE KEY UPDATE user_id=VALUES(user_id), server_salt=VALUES(server_salt), expires_at=VALUES(expires_at)`,
		authKeyIDHex, key, userID, keyType, salt, expiresIn, expiresAt)
	return err
}

// AuthKeyRecord is a persisted permanent key with its login binding.
type AuthKeyRecord struct {
	AuthKeyIDHex string
	AuthKey      []byte
	UserID       int64
	KeyType      int
	ServerSalt   int64
	ExpiresIn    int
	ExpiresAt    int64 //i64
	CreatedAt    time.Time
}

// LoadAuthKeyRecords loads only keys bound to a real user, never temp keys or orphans.
func (s *Store) LoadAuthKeyRecords(ctx context.Context) ([]AuthKeyRecord, error) {
	rows, err := s.DB.QueryContext(ctx, `
		SELECT k.auth_key_id, k.auth_key, k.user_id, k.key_type, k.server_salt, k.expires_in, k.expires_at, k.created_at
		FROM auth_keys k JOIN users u ON u.id = k.user_id
		WHERE k.key_type = 1`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []AuthKeyRecord
	for rows.Next() {
		var r AuthKeyRecord
		if err := rows.Scan(&r.AuthKeyIDHex, &r.AuthKey, &r.UserID, &r.KeyType,
			&r.ServerSalt, &r.ExpiresIn, &r.ExpiresAt, &r.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

//加载tempauthkey
func (s *Store) LoadTempAuthKeyRecords(ctx context.Context, now int64) ([]AuthKeyRecord, error) {
	rows, err := s.DB.QueryContext(ctx, `
		SELECT auth_key_id, auth_key, COALESCE(user_id,0), key_type, server_salt, expires_in, expires_at, created_at
		FROM auth_keys
		WHERE key_type <> 1 AND (expires_at = 0 OR expires_at > ?)`, now)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []AuthKeyRecord
	for rows.Next() {
		var r AuthKeyRecord
		if err := rows.Scan(&r.AuthKeyIDHex, &r.AuthKey, &r.UserID, &r.KeyType,
			&r.ServerSalt, &r.ExpiresIn, &r.ExpiresAt, &r.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

//删除过期tmpauthkey
func (s *Store) DeleteExpiredAuthKeys(ctx context.Context, now int64) (int64, error) {
	res, err := s.DB.ExecContext(ctx,
		`DELETE FROM auth_keys WHERE key_type <> 1 AND expires_at > 0 AND expires_at <= ?`, now)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// LoadAuthKeys returns all persisted auth keys as hex-id -> key bytes.
func (s *Store) LoadAuthKeys(ctx context.Context) (map[string][]byte, error) {
	rows, err := s.DB.QueryContext(ctx, `SELECT auth_key_id, auth_key FROM auth_keys`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string][]byte)
	for rows.Next() {
		var id string
		var key []byte
		if err := rows.Scan(&id, &key); err != nil {
			return nil, err
		}
		out[id] = key
	}
	return out, rows.Err()
}
