package database

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/redis/go-redis/v9"
)

const (
	MaxAuthDeliveryMNCBytes           = 8
	MaxAuthDeliveryClientTypeBytes    = 32
	MaxAuthDeliveryReportsPerHour     = 10
	MaxAuthDeliveryReportsPerPhoneDay = 20
	AuthDeliveryReportRetention       = 30 * 24 * time.Hour
)


const authDeliveryRateLua = `
local k1 = redis.call('INCR', KEYS[1])
if k1 == 1 then redis.call('EXPIRE', KEYS[1], ARGV[3]) end
local k2 = redis.call('INCR', KEYS[2])
if k2 == 1 then redis.call('EXPIRE', KEYS[2], ARGV[4]) end
if k1 > tonumber(ARGV[1]) or k2 > tonumber(ARGV[2]) then
  redis.call('DECR', KEYS[1])
  redis.call('DECR', KEYS[2])
  return 0
end
return 1
`

const authDeliveryRefundLua = `
for _, k in ipairs(KEYS) do
  local v = redis.call('GET', k)
  if v and tonumber(v) > 0 then redis.call('DECR', k) end
end
return 1
`

var (
	ErrAuthDeliveryReportInvalid = errors.New("auth delivery report invalid")
	ErrAuthDeliveryRateLimited   = errors.New("auth delivery report rate limited")
)

func (s *Store) ensureAuthDeliveryReportsSchema(ctx context.Context) error {
	_, err := s.DB.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS auth_delivery_reports (
		id BIGINT NOT NULL AUTO_INCREMENT,
		auth_key_id VARCHAR(32) NOT NULL,
		session_id BIGINT NOT NULL DEFAULT 0,
		client_type VARCHAR(32) NOT NULL DEFAULT '',
		phone_hash CHAR(64) NOT NULL,
		code_hash CHAR(64) NOT NULL,
		issued_user_id BIGINT NOT NULL DEFAULT 0,
		channel VARCHAR(16) NOT NULL DEFAULT '',
		mnc VARCHAR(8) NOT NULL DEFAULT '',
		fingerprint CHAR(64) NOT NULL,
		created_at BIGINT NOT NULL DEFAULT 0,
		PRIMARY KEY (id),
		UNIQUE KEY uk_fingerprint (fingerprint),
		KEY idx_created (created_at),
		KEY idx_auth_key_created (auth_key_id, created_at),
		KEY idx_phone_created (phone_hash, created_at),
		KEY idx_issued_user (issued_user_id)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`)
	return err
}

//报告验证码未发出
type AuthDeliveryReport struct {
	ID           int64
	AuthKeyID    string
	SessionID    int64
	ClientType   string
	PhoneHash    string
	CodeHash     string
	IssuedUserID int64
	Channel      string
	MNC          string
	Fingerprint  string
	CreatedAt    time.Time
}

type AuthDeliveryReportItem struct {
	ID              int64
	AuthKeyID       string
	SessionID       int64
	ClientType      string
	PhoneHash       string
	CodeHash        string
	IssuedUserID    int64
	IssuedUsername  string
	IssuedFirstName string
	IssuedLastName  string
	Channel         string
	MNC             string
	CreatedAt       int64
}

func validAuthDeliveryChannel(channel string) bool {
	return channel == "sms" || channel == "device"
}

func validAuthDeliveryMNC(mnc string) bool {
	if len(mnc) > MaxAuthDeliveryMNCBytes {
		return false
	}
	for _, r := range mnc {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func AuthDeliveryFingerprint(r AuthDeliveryReport) string {
	raw, _ := json.Marshal(struct {
		AuthKeyID  string `json:"auth_key_id"`
		SessionID  int64  `json:"session_id"`
		ClientType string `json:"client_type"`
		PhoneHash  string `json:"phone_hash"`
		CodeHash   string `json:"code_hash"`
		Channel    string `json:"channel"`
		MNC        string `json:"mnc"`
	}{
		AuthKeyID: r.AuthKeyID, SessionID: r.SessionID, ClientType: r.ClientType,
		PhoneHash: r.PhoneHash, CodeHash: r.CodeHash, Channel: r.Channel, MNC: r.MNC,
	})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func (r AuthDeliveryReport) Validate() error {
	if r.AuthKeyID == "" || len(r.AuthKeyID) > 32 ||
		r.SessionID == 0 || len(r.ClientType) > MaxAuthDeliveryClientTypeBytes ||
		!utf8.ValidString(r.ClientType) ||
		len(r.PhoneHash) != 64 || len(r.CodeHash) != 64 ||
		r.IssuedUserID < 0 || !validAuthDeliveryChannel(r.Channel) ||
		!validAuthDeliveryMNC(r.MNC) || r.CreatedAt.IsZero() {
		return ErrAuthDeliveryReportInvalid
	}
	return nil
}

// 报告去重放攻击的验证码请求 如果存在则则返回的created值为 false
func (s *Store) CreateAuthDeliveryReport(ctx context.Context, r AuthDeliveryReport) (int64, bool, error) {
	if err := r.Validate(); err != nil {
		return 0, false, err
	}
	r.AuthKeyID = strings.ToLower(strings.TrimSpace(r.AuthKeyID))
	r.ClientType = strings.TrimSpace(r.ClientType)
	r.PhoneHash = strings.ToLower(strings.TrimSpace(r.PhoneHash))
	r.CodeHash = strings.ToLower(strings.TrimSpace(r.CodeHash))
	r.MNC = strings.TrimSpace(r.MNC)
	r.Fingerprint = AuthDeliveryFingerprint(r)

	var existingID int64
	err := s.DB.QueryRowContext(ctx,
		`SELECT id FROM auth_delivery_reports WHERE fingerprint=?`, r.Fingerprint).Scan(&existingID)
	if err == nil {
		return existingID, false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return 0, false, err
	}

	now := r.CreatedAt.Unix()
	hourKey := fmt.Sprintf("auth_delivery:hour:%s:%d", r.AuthKeyID, now/3600)
	dayKey := fmt.Sprintf("auth_delivery:day:%s:%d", r.PhoneHash, now/86400)
	if s.Redis != nil {
		allowed, err := redis.NewScript(authDeliveryRateLua).Run(ctx, s.Redis,
			[]string{hourKey, dayKey},
			MaxAuthDeliveryReportsPerHour, MaxAuthDeliveryReportsPerPhoneDay, 2*3600, 2*86400).Int()
		if err != nil {
			return 0, false, fmt.Errorf("redis auth delivery rate: %w", err)
		}
		if allowed == 0 {
			return 0, false, ErrAuthDeliveryRateLimited
		}
	}
	refund := func() {
		if s.Redis == nil {
			return
		}
		_ = redis.NewScript(authDeliveryRefundLua).Run(context.Background(), s.Redis,
			[]string{hourKey, dayKey}).Err()
	}

	res, err := s.DB.ExecContext(ctx,
		`INSERT IGNORE INTO auth_delivery_reports
			(auth_key_id, session_id, client_type, phone_hash, code_hash, issued_user_id, channel, mnc, fingerprint, created_at)
		 VALUES (?,?,?,?,?,?,?,?,?,?)`,
		r.AuthKeyID, r.SessionID, r.ClientType, r.PhoneHash, r.CodeHash,
		r.IssuedUserID, r.Channel, r.MNC, r.Fingerprint, now)
	if err != nil {
		refund()
		return 0, false, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		refund()
		return 0, false, err
	}
	if affected == 0 {
		refund()
		if err := s.DB.QueryRowContext(ctx,
			`SELECT id FROM auth_delivery_reports WHERE fingerprint=?`, r.Fingerprint).Scan(&existingID); err != nil {
			return 0, false, err
		}
		return existingID, false, nil
	}
	id, err := res.LastInsertId()
	if err != nil {
		return 0, false, err
	}
	return id, true, nil
}

//删除在截止时间之前创建的投递报告
func (s *Store) DeleteExpiredAuthDeliveryReports(ctx context.Context, cutoff time.Time) (int64, error) {
	res, err := s.DB.ExecContext(ctx,
		`DELETE FROM auth_delivery_reports WHERE created_at < ?`, cutoff.Unix())
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func authDeliveryReportFilter(q string) (string, []any) {
	raw := strings.TrimSpace(q)
	q = normalizeAdminSearchQ(q)
	if raw != "" && q == "" {
		return "1=0", nil
	}
	like := "%" + escapeLike(q) + "%"
	where := `? = ''
		OR r.auth_key_id LIKE ?
		OR r.phone_hash LIKE ?
		OR r.code_hash LIKE ?
		OR r.client_type LIKE ?
		OR r.channel LIKE ?
		OR r.mnc LIKE ?
		OR CAST(r.issued_user_id AS CHAR) = ?
		OR COALESCE(u.username,'') LIKE ?`
	return where, []any{q, like, like, like, like, like, like, q, like}
}

func (s *Store) AdminListAuthDeliveryReports(ctx context.Context, q string, limit, offset int) ([]AuthDeliveryReportItem, error) {
	limit = normalizeAdminLimit(limit)
	offset = normalizeAdminOffset(offset)
	if offset > maxAdminOffset {
		return []AuthDeliveryReportItem{}, nil
	}
	where, args := authDeliveryReportFilter(q)
	query := `
		SELECT r.id, r.auth_key_id, r.session_id, r.client_type, r.phone_hash, r.code_hash,
		       r.issued_user_id, COALESCE(u.username,''), COALESCE(u.first_name,''), COALESCE(u.last_name,''),
		       r.channel, r.mnc, r.created_at
		FROM auth_delivery_reports r
		LEFT JOIN users u ON u.id=r.issued_user_id
		WHERE ` + where + `
		ORDER BY r.created_at DESC, r.id DESC
		LIMIT ? OFFSET ?`
	args = append(args, limit, offset)
	rows, err := s.DB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]AuthDeliveryReportItem, 0, limit)
	for rows.Next() {
		var it AuthDeliveryReportItem
		if err := rows.Scan(&it.ID, &it.AuthKeyID, &it.SessionID, &it.ClientType,
			&it.PhoneHash, &it.CodeHash, &it.IssuedUserID,
			&it.IssuedUsername, &it.IssuedFirstName, &it.IssuedLastName,
			&it.Channel, &it.MNC, &it.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, it)
	}
	return out, rows.Err()
}

func (s *Store) AdminCountAuthDeliveryReports(ctx context.Context, q string) (int, error) {
	where, args := authDeliveryReportFilter(q)
	var total int
	err := s.DB.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM auth_delivery_reports r
		LEFT JOIN users u ON u.id=r.issued_user_id
		WHERE `+where, args...).Scan(&total)
	return total, err
}
