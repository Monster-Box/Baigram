package database

import (
	"context"
	"database/sql"
	"errors"
	"net/mail"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

var (
	ErrLoginEmailTaken = errors.New("login email taken")
	ErrPhoneTaken      = errors.New("phone already registered")
)

func canonicalLoginEmail(email string) (string, error) {
	email = strings.ToLower(strings.TrimSpace(email))
	addr, err := mail.ParseAddress(email)
	if err != nil || addr.Address != email || len(email) > 255 {
		return "", errors.New("invalid login email")
	}
	return email, nil
}

// LoginEmail is independent of the password recovery address. Do not include it
// in the user projection shared with contact, search and profile handlers.
func (s *Store) LoginEmail(ctx context.Context, userID int64) (string, error) {
	var email string
	err := s.DB.QueryRowContext(ctx,
		`SELECT COALESCE(login_email,'') FROM users WHERE id=? AND deleted_at=0`, userID).Scan(&email)
	return email, err
}

// LoginEmailAvailable is a preflight check. The unique key decides races at write time.
func (s *Store) LoginEmailAvailable(ctx context.Context, userID int64, email string) (bool, error) {
	email, err := canonicalLoginEmail(email)
	if err != nil {
		return false, err
	}
	var owner int64
	err = s.DB.QueryRowContext(ctx,
		`SELECT id FROM users WHERE login_email=? AND deleted_at=0`, email).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) {
		return true, nil
	}
	return err == nil && userID != 0 && owner == userID, err
}

func (s *Store) SetLoginEmail(ctx context.Context, userID int64, email string) error {
	state, err := s.LoginEmailState(ctx, userID)
	if err != nil {
		return err
	}
	return s.ChangeLoginEmail(ctx, userID, email, state.Version)
}

// A proof from an existing device must not survive a reset or another
// completed change, even when the same address is subsequently rebound.
func (s *Store) ChangeLoginEmail(ctx context.Context, userID int64, email string, version int64) error {
	email, err := canonicalLoginEmail(email)
	if err != nil {
		return err
	}
	res, err := s.DB.ExecContext(ctx,
		`UPDATE users SET login_email=?, login_email_version=login_email_version+1,
		 login_email_reset_at=0, login_email_reset_for=NULL
		 WHERE id=? AND deleted_at=0 AND login_email_version=?`, email, userID, version)
	if err != nil {
		var me *mysql.MySQLError
		if errors.As(err, &me) && me.Number == 1062 {
			return ErrLoginEmailTaken
		}
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n > 0 {
		return err
	}
	return ErrCodeNotFound
}

// CreateUserWithLoginEmail binds a verified signup address in the INSERT itself.
// A concurrent phone registration must never turn this into an existing-user login.
func (s *Store) CreateUserWithLoginEmail(ctx context.Context, phone, first, last, email string) (*User, error) {
	email, err := canonicalLoginEmail(email)
	if err != nil {
		return nil, err
	}
	accessHash, err := newAccessHash()
	if err != nil {
		return nil, err
	}
	res, err := s.DB.ExecContext(ctx,
		`INSERT INTO users (phone, first_name, last_name, access_hash, login_email) VALUES (?,?,?,?,?)`,
		phone, first, last, accessHash, email)
	if err != nil {
		var me *mysql.MySQLError
		if errors.As(err, &me) && me.Number == 1062 {
			// MySQL may qualify the key with the table. Never propagate the
			// duplicate entry message, which contains the address or phone.
			if strings.HasSuffix(me.Message, "uk_login_email'") {
				return nil, ErrLoginEmailTaken
			}
			return nil, ErrPhoneTaken
		}
		return nil, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return nil, err
	}
	return &User{ID: id, Phone: phone, FirstName: first, LastName: last, AccessHash: accessHash, CreatedAt: time.Now()}, nil
}
