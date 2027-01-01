package database

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/binary"
	"errors"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-sql-driver/mysql"
)

var ErrUsernameTaken = errors.New("username taken")

func newAccessHash() (int64, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 0, err
	}
	v := int64(binary.LittleEndian.Uint64(b[:]) & 0x7fffffffffffffff)
	if v == 0 {
		v = 1
	}
	return v, nil
}

type User struct {
	ID                int64
	Phone             string
	Username          string
	AccessHash        int64
	FirstName         string
	LastName          string
	Bio               string
	BirthdayDay       int
	BirthdayMonth     int
	BirthdayYear      int
	ProfilePhotoID    int64
	ProfilePhotoDC    int
	ProfilePhotoThumb []byte
	Premium           bool
	LastSeenAt        int64
	CreatedAt         time.Time
	Deleted           bool
}

// GetUserByPhone looks up a user by phone number.
func (s *Store) GetUserByPhone(ctx context.Context, phone string) (*User, error) {
	var u User
	var deletedAt int64
	err := s.DB.QueryRowContext(ctx,
		`SELECT id, phone, COALESCE(username,''), access_hash, first_name, last_name, bio, birthday_day, birthday_month, birthday_year, profile_photo_id, profile_photo_dc, profile_photo_thumb, last_seen_at, created_at, premium, deleted_at
		 FROM users WHERE phone=?`, phone,
	).Scan(&u.ID, &u.Phone, &u.Username, &u.AccessHash, &u.FirstName, &u.LastName, &u.Bio, &u.BirthdayDay, &u.BirthdayMonth, &u.BirthdayYear, &u.ProfilePhotoID, &u.ProfilePhotoDC, &u.ProfilePhotoThumb, &u.LastSeenAt, &u.CreatedAt, &u.Premium, &deletedAt)
	if err != nil {
		return nil, err
	}
	u.Deleted = deletedAt != 0
	return &u, nil
}

func (s *Store) FindUserByPhone(ctx context.Context, phone string) (*User, error) {
	u, err := s.GetUserByPhone(ctx, phone)
	if err == nil || !errors.Is(err, sql.ErrNoRows) {
		return u, err
	}
	digits := digitsOf(phone)
	if digits == "" {
		return nil, sql.ErrNoRows
	}
	var legacy User
	var legacyDeleted int64
	err = s.DB.QueryRowContext(ctx,
		`SELECT id, phone, COALESCE(username,''), access_hash, first_name, last_name, bio, birthday_day, birthday_month, birthday_year, profile_photo_id, profile_photo_dc, profile_photo_thumb, last_seen_at, created_at, premium, deleted_at
		 FROM users
		 WHERE REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(phone,' ',''),'-',''),'(',''),')',''),'+','')=?
		 ORDER BY id DESC LIMIT 1`, digits,
	).Scan(&legacy.ID, &legacy.Phone, &legacy.Username, &legacy.AccessHash, &legacy.FirstName, &legacy.LastName, &legacy.Bio, &legacy.BirthdayDay, &legacy.BirthdayMonth, &legacy.BirthdayYear, &legacy.ProfilePhotoID, &legacy.ProfilePhotoDC, &legacy.ProfilePhotoThumb, &legacy.LastSeenAt, &legacy.CreatedAt, &legacy.Premium, &legacyDeleted)
	if err != nil {
		return nil, err
	}
	legacy.Deleted = legacyDeleted != 0
	return &legacy, nil
}

func (s *Store) GetUserPhotoID(ctx context.Context, id int64) (int64, error) {
	var photoID int64
	err := s.DB.QueryRowContext(ctx, `SELECT profile_photo_id FROM users WHERE id=?`, id).Scan(&photoID)
	return photoID, err
}

func (s *Store) GetUserByID(ctx context.Context, id int64) (*User, error) {
	var u User
	var deletedAt int64
	err := s.DB.QueryRowContext(ctx,
		`SELECT id, phone, COALESCE(username,''), access_hash, first_name, last_name, bio, birthday_day, birthday_month, birthday_year, profile_photo_id, profile_photo_dc, profile_photo_thumb, last_seen_at, created_at, premium, deleted_at
		 FROM users WHERE id=?`, id,
	).Scan(&u.ID, &u.Phone, &u.Username, &u.AccessHash, &u.FirstName, &u.LastName, &u.Bio, &u.BirthdayDay, &u.BirthdayMonth, &u.BirthdayYear, &u.ProfilePhotoID, &u.ProfilePhotoDC, &u.ProfilePhotoThumb, &u.LastSeenAt, &u.CreatedAt, &u.Premium, &deletedAt)
	if err != nil {
		return nil, err
	}
	u.Deleted = deletedAt != 0
	return &u, nil
}

func (s *Store) GetUserByUsername(ctx context.Context, username string) (*User, error) {
	var u User
	var deletedAt int64
	err := s.DB.QueryRowContext(ctx,
		`SELECT id, phone, COALESCE(username,''), access_hash, first_name, last_name, bio, birthday_day, birthday_month, birthday_year, profile_photo_id, profile_photo_dc, profile_photo_thumb, last_seen_at, created_at, premium, deleted_at
		 FROM users WHERE username=?`, username,
	).Scan(&u.ID, &u.Phone, &u.Username, &u.AccessHash, &u.FirstName, &u.LastName, &u.Bio, &u.BirthdayDay, &u.BirthdayMonth, &u.BirthdayYear, &u.ProfilePhotoID, &u.ProfilePhotoDC, &u.ProfilePhotoThumb, &u.LastSeenAt, &u.CreatedAt, &u.Premium, &deletedAt)
	if err != nil {
		return nil, err
	}
	u.Deleted = deletedAt != 0
	return &u, nil
}

const userScanColumns = `id, phone, COALESCE(username,''), access_hash, first_name, last_name, bio, birthday_day, birthday_month, birthday_year, profile_photo_id, profile_photo_dc, profile_photo_thumb, last_seen_at, created_at, premium, deleted_at`

func scanUserRows(rows *sql.Rows) ([]User, error) {
	defer rows.Close()
	var out []User
	for rows.Next() {
		var u User
		var deletedAt int64
		if err := rows.Scan(&u.ID, &u.Phone, &u.Username, &u.AccessHash, &u.FirstName, &u.LastName, &u.Bio, &u.BirthdayDay, &u.BirthdayMonth, &u.BirthdayYear, &u.ProfilePhotoID, &u.ProfilePhotoDC, &u.ProfilePhotoThumb, &u.LastSeenAt, &u.CreatedAt, &u.Premium, &deletedAt); err != nil {
			return nil, err
		}
		u.Deleted = deletedAt != 0
		out = append(out, u)
	}
	return out, rows.Err()
}

func (s *Store) SearchUsers(ctx context.Context, q string, excludeID int64, limit int) ([]User, error) {
	if limit <= 0 {
		return nil, nil
	}
	var out []User
	seen := map[int64]bool{excludeID: true}
	// Exact username hit first via the unique index.
	exact, err := s.GetUserByUsername(ctx, q)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if exact != nil && !seen[exact.ID] {
		out = append(out, *exact)
		seen[exact.ID] = true
		if len(out) >= limit {
			return out, nil
		}
	}
	if utf8.RuneCountInString(q) >= 4 {
		rows, err := s.DB.QueryContext(ctx,
			`SELECT `+userScanColumns+`
			 FROM users
			 WHERE id<>? AND username LIKE ?
			 ORDER BY username LIMIT ?`, excludeID, escapeLike(q)+"%", limit-len(out))
		if err != nil {
			return nil, err
		}
		users, err := scanUserRows(rows)
		if err != nil {
			return nil, err
		}
		for _, u := range users {
			if seen[u.ID] {
				continue
			}
			seen[u.ID] = true
			out = append(out, u)
			if len(out) >= limit {
				return out, nil
			}
		}
	}
	// Contact name matches: driven by user_contacts (owner_id, contact_id) and
	// joined onto users by primary key.
	like := "%" + escapeLike(q) + "%"
	rows, err := s.DB.QueryContext(ctx,
		`SELECT `+prefixedUserScanColumns("u")+`
		 FROM user_contacts c JOIN users u ON u.id = c.contact_id
		 WHERE c.owner_id=? AND u.id<>? AND (u.first_name LIKE ? OR u.last_name LIKE ?)
		 ORDER BY u.id LIMIT ?`, excludeID, excludeID, like, like, limit)
	if err != nil {
		return nil, err
	}
	contacts, err := scanUserRows(rows)
	if err != nil {
		return nil, err
	}
	for _, u := range contacts {
		if seen[u.ID] {
			continue
		}
		seen[u.ID] = true
		out = append(out, u)
		if len(out) >= limit {
			break
		}
	}
	return out, nil
}

func prefixedUserScanColumns(alias string) string {
	return alias + `.id, ` + alias + `.phone, COALESCE(` + alias + `.username,''), ` + alias + `.access_hash, ` +
		alias + `.first_name, ` + alias + `.last_name, ` + alias + `.bio, ` + alias + `.birthday_day, ` +
		alias + `.birthday_month, ` + alias + `.birthday_year, ` + alias + `.profile_photo_id, ` +
		alias + `.profile_photo_dc, ` + alias + `.profile_photo_thumb, ` + alias + `.last_seen_at, ` + alias + `.created_at, ` + alias + `.premium, ` + alias + `.deleted_at`
}

func escapeLike(s string) string {
	return strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(s)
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

func (s *Store) UpdateUserBirthday(ctx context.Context, id int64, day, month, year int) error {
	if _, err := s.DB.ExecContext(ctx,
		`UPDATE users SET birthday_day=?, birthday_month=?, birthday_year=? WHERE id=?`,
		day, month, year, id); err != nil {
		return err
	}
	_, err := s.GetUserByID(ctx, id)
	return err
}

// SetUserPremium enables or disables the premium flag of a user.
func (s *Store) SetUserPremium(ctx context.Context, id int64, premium bool) error {
	if _, err := s.DB.ExecContext(ctx, `UPDATE users SET premium=? WHERE id=?`, boolInt(premium), id); err != nil {
		return err
	}
	_, err := s.GetUserByID(ctx, id)
	return err
}

func (s *Store) UsernameTaken(ctx context.Context, username string, excludeID int64) (bool, error) {
	var one int
	err := s.DB.QueryRowContext(ctx,
		`SELECT 1 FROM users WHERE username=? AND id<>? LIMIT 1`, username, excludeID).Scan(&one)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return false, err
}

func (s *Store) SetUsername(ctx context.Context, id int64, username string) (*User, error) {
	var value any
	if username != "" {
		taken, err := s.UsernameTaken(ctx, username, id)
		if err != nil {
			return nil, err
		}
		if taken {
			return nil, ErrUsernameTaken
		}
		value = username
	}
	if _, err := s.DB.ExecContext(ctx,
		`UPDATE users SET username=? WHERE id=?`, value, id); err != nil {
		var me *mysql.MySQLError
		if errors.As(err, &me) && me.Number == 1062 {
			return nil, ErrUsernameTaken
		}
		return nil, err
	}
	return s.GetUserByID(ctx, id)
}

// CreateUser inserts a new user.
func (s *Store) CreateUser(ctx context.Context, phone, first, last string) (*User, error) {
	accessHash, err := newAccessHash()
	if err != nil {
		return nil, err
	}
	res, err := s.DB.ExecContext(ctx,
		`INSERT INTO users (phone, first_name, last_name, access_hash) VALUES (?,?,?,?)`, phone, first, last, accessHash)
	if err != nil {
		return nil, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return nil, err
	}
	return &User{ID: id, Phone: phone, FirstName: first, LastName: last, AccessHash: accessHash, CreatedAt: time.Now()}, nil
}

// FindOrCreateUser returns existing user or creates one.
func (s *Store) FindOrCreateUser(ctx context.Context, phone string) (*User, error) {
	if u, err := s.GetUserByPhone(ctx, phone); err == nil {
		return u, nil
	}
	return s.CreateUser(ctx, phone, "User", strconv.FormatInt(time.Now().UnixNano()%10000, 10))
}

const userSelectColumns = `id, phone, COALESCE(username,''), access_hash, first_name, last_name, bio, birthday_day, birthday_month, birthday_year, profile_photo_id, profile_photo_dc, profile_photo_thumb, last_seen_at, created_at, premium, deleted_at`

func scanUserRow(rows *sql.Rows, u *User) error {
	var deletedAt int64
	if err := rows.Scan(&u.ID, &u.Phone, &u.Username, &u.AccessHash, &u.FirstName, &u.LastName, &u.Bio, &u.BirthdayDay, &u.BirthdayMonth, &u.BirthdayYear, &u.ProfilePhotoID, &u.ProfilePhotoDC, &u.ProfilePhotoThumb, &u.LastSeenAt, &u.CreatedAt, &u.Premium, &deletedAt); err != nil {
		return err
	}
	u.Deleted = deletedAt != 0
	return nil
}

func digitsOf(p string) string {
	var b strings.Builder
	for i := 0; i < len(p); i++ {
		if p[i] >= '0' && p[i] <= '9' {
			b.WriteByte(p[i])
		}
	}
	return b.String()
}

func (s *Store) GetUsersByIDs(ctx context.Context, ids []int64) ([]User, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	seen := make(map[int64]struct{}, len(ids))
	uniq := make([]int64, 0, len(ids))
	for _, id := range ids {
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		uniq = append(uniq, id)
	}
	var out []User
	const chunk = 500
	for start := 0; start < len(uniq); start += chunk {
		end := start + chunk
		if end > len(uniq) {
			end = len(uniq)
		}
		part := uniq[start:end]
		args := make([]any, len(part))
		ph := make([]string, len(part))
		for i, id := range part {
			ph[i] = "?"
			args[i] = id
		}
		rows, err := s.DB.QueryContext(ctx,
			`SELECT `+userSelectColumns+` FROM users WHERE id IN (`+strings.Join(ph, ",")+`)`, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var u User
			if err := scanUserRow(rows, &u); err != nil {
				rows.Close()
				return nil, err
			}
			out = append(out, u)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
	}
	return out, nil
}

func (s *Store) UsersByPhoneDigits(ctx context.Context, digits []string) (map[string]*User, error) {
	out := make(map[string]*User)
	if len(digits) == 0 {
		return out, nil
	}
	seen := make(map[string]struct{}, len(digits))
	uniq := make([]string, 0, len(digits))
	for _, d := range digits {
		if d == "" {
			continue
		}
		if _, ok := seen[d]; ok {
			continue
		}
		seen[d] = struct{}{}
		uniq = append(uniq, d)
	}
	const chunk = 500
	for start := 0; start < len(uniq); start += chunk {
		end := start + chunk
		if end > len(uniq) {
			end = len(uniq)
		}
		part := uniq[start:end]
		args := make([]any, len(part))
		ph := make([]string, len(part))
		for i, d := range part {
			ph[i] = "?"
			args[i] = d
		}
		rows, err := s.DB.QueryContext(ctx,
			`SELECT `+userSelectColumns+` FROM users WHERE REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(phone,' ',''),'-',''),'(',''),')',''),'+','') IN (`+strings.Join(ph, ",")+`)`, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var u User
			if err := scanUserRow(rows, &u); err != nil {
				rows.Close()
				return nil, err
			}
			key := digitsOf(u.Phone)
			if _, ok := out[key]; !ok {
				uCopy := u
				out[key] = &uCopy
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
	}
	return out, nil
}
