package database

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"time"
)

// EmailCodeLength is the digit length of 2FA recovery email codes. Both the
// development fixed code and the random production code have this length, so
// EMAIL_UNCONFIRMED_<len> is stable for clients.
const EmailCodeLength = 5

const (
	passwordEmailCodeTTL    = 10 * time.Minute
	passwordRecoveryCodeTTL = 10 * time.Minute
	passwordCodeMaxAttempts = 4
)

var (
	ErrPasswordNotFound      = errors.New("password: not found")
	ErrAuthorizationNotFound = errors.New("authorization: not found")
)

// UserPassword is the persisted 2FA password state of a user.
type UserPassword struct {
	UserID                  int64
	HasPassword             bool
	SRPID                   int64
	SRPVerifier             []byte
	SRPB                    []byte
	SRPBSecret              []byte
	CurrentSalt1            []byte
	CurrentSalt2            []byte
	CurrentG                int
	CurrentP                []byte
	Hint                    string
	RecoveryEmail           string
	EmailConfirmed          bool
	EmailUnconfirmedPattern string
	PendingResetDate        int
	ResetMessageID          int64
	// TwoStepEnabledPending defers the "Two-Step Verification enabled" notice
	// until the recovery email is confirmed (updatePasswordSettings returned
	// EMAIL_UNCONFIRMED).
	TwoStepEnabledPending bool
	SecureRandom          []byte
	// PasswordChangedAt is the unix time the current 2FA password was set;
	// 0 when never set or cleared. Used by the account deletion delay rule.
	PasswordChangedAt int64
}

const userPasswordColumns = `user_id, has_password, srp_id, srp_verifier, srp_b, srp_b_secret,
	current_salt1, current_salt2, current_g, current_p, hint, recovery_email,
	email_confirmed, email_unconfirmed_pattern, pending_reset_date, reset_message_id, enabled_notice_pending, secure_random, password_changed_at`

// GetUserPassword returns the 2FA state of userID. found is false when the user
// never configured a password.
func (s *Store) GetUserPassword(ctx context.Context, userID int64) (UserPassword, bool, error) {
	if userID <= 0 {
		return UserPassword{}, false, nil
	}
	var p UserPassword
	var hasPassword, emailConfirmed, enabledNoticePending int
	err := s.DB.QueryRowContext(ctx,
		`SELECT `+userPasswordColumns+` FROM user_passwords WHERE user_id=?`, userID).
		Scan(&p.UserID, &hasPassword, &p.SRPID, &p.SRPVerifier, &p.SRPB, &p.SRPBSecret,
			&p.CurrentSalt1, &p.CurrentSalt2, &p.CurrentG, &p.CurrentP, &p.Hint, &p.RecoveryEmail,
			&emailConfirmed, &p.EmailUnconfirmedPattern, &p.PendingResetDate, &p.ResetMessageID, &enabledNoticePending, &p.SecureRandom, &p.PasswordChangedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return UserPassword{}, false, nil
	}
	if err != nil {
		return UserPassword{}, false, fmt.Errorf("get user password: %w", err)
	}
	p.HasPassword = hasPassword != 0
	p.EmailConfirmed = emailConfirmed != 0
	p.TwoStepEnabledPending = enabledNoticePending != 0
	return p, true, nil
}

// HasUserPassword reports whether userID has a 2FA password configured.
func (s *Store) HasUserPassword(ctx context.Context, userID int64) (bool, error) {
	if userID <= 0 {
		return false, nil
	}
	var hasPassword int
	err := s.DB.QueryRowContext(ctx,
		`SELECT has_password FROM user_passwords WHERE user_id=?`, userID).Scan(&hasPassword)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check user password: %w", err)
	}
	return hasPassword != 0, nil
}

// SaveUserPassword inserts or replaces the 2FA state of p.UserID.
func (s *Store) SaveUserPassword(ctx context.Context, p UserPassword) error {
	return saveUserPassword(ctx, s.DB, p)
}

// Recheck the state used for SRP before committing new settings. Never hold
// SQL locks across the potentially slow provider call.
func (s *Store) SavePasswordAfterEmail(ctx context.Context, before, after UserPassword) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var id int64
	if err := tx.QueryRowContext(ctx, "SELECT id FROM users WHERE id=? AND deleted_at=0 FOR UPDATE", after.UserID).Scan(&id); err != nil {
		return err
	}
	current := UserPassword{UserID: id}
	err = tx.QueryRowContext(ctx, `SELECT has_password, password_changed_at, srp_verifier, recovery_email, email_confirmed, pending_reset_date, reset_message_id
		FROM user_passwords WHERE user_id=? FOR UPDATE`, id).Scan(&current.HasPassword, &current.PasswordChangedAt, &current.SRPVerifier, &current.RecoveryEmail, &current.EmailConfirmed, &current.PendingResetDate, &current.ResetMessageID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if before.HasPassword != current.HasPassword || before.PendingResetDate != current.PendingResetDate ||
		before.ResetMessageID != current.ResetMessageID || PasswordEmailBinding(before) != PasswordEmailBinding(current) {
		return errors.New("password state changed during email delivery")
	}
	if err := saveUserPassword(ctx, tx, after); err != nil {
		return err
	}
	return tx.Commit()
}

func saveUserPassword(ctx context.Context, db interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, p UserPassword) error {
	if p.UserID <= 0 {
		return errors.New("password: user_id is required")
	}
	_, err := db.ExecContext(ctx, `
		INSERT INTO user_passwords
			(user_id, has_password, srp_id, srp_verifier, srp_b, srp_b_secret,
			 current_salt1, current_salt2, current_g, current_p, hint, recovery_email,
			 email_confirmed, email_unconfirmed_pattern, pending_reset_date, reset_message_id, enabled_notice_pending, secure_random, password_changed_at)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
		ON DUPLICATE KEY UPDATE
			has_password=VALUES(has_password),
			srp_id=VALUES(srp_id),
			srp_verifier=VALUES(srp_verifier),
			srp_b=VALUES(srp_b),
			srp_b_secret=VALUES(srp_b_secret),
			current_salt1=VALUES(current_salt1),
			current_salt2=VALUES(current_salt2),
			current_g=VALUES(current_g),
			current_p=VALUES(current_p),
			hint=VALUES(hint),
			recovery_email=VALUES(recovery_email),
			email_confirmed=VALUES(email_confirmed),
			email_unconfirmed_pattern=VALUES(email_unconfirmed_pattern),
			pending_reset_date=VALUES(pending_reset_date),
			reset_message_id=VALUES(reset_message_id),
			enabled_notice_pending=VALUES(enabled_notice_pending),
			secure_random=VALUES(secure_random),
			password_changed_at=VALUES(password_changed_at)`,
		p.UserID, boolInt(p.HasPassword), p.SRPID,
		nonNilBytes(p.SRPVerifier), nonNilBytes(p.SRPB), nonNilBytes(p.SRPBSecret),
		nonNilBytes(p.CurrentSalt1), nonNilBytes(p.CurrentSalt2), p.CurrentG, nonNilBytes(p.CurrentP),
		p.Hint, p.RecoveryEmail,
		boolInt(p.EmailConfirmed), p.EmailUnconfirmedPattern, p.PendingResetDate, p.ResetMessageID,
		boolInt(p.TwoStepEnabledPending), nonNilBytes(p.SecureRandom), p.PasswordChangedAt)
	if err != nil {
		return fmt.Errorf("save user password: %w", err)
	}
	return nil
}

// ApplyExpiredPasswordReset clears 2FA settings only if the same pending reset
// is still due while the user and password rows are locked.
func (s *Store) ApplyExpiredPasswordReset(ctx context.Context, userID, now int64) (bool, error) {
	if userID <= 0 || now <= 0 {
		return false, errors.New("password reset: invalid user or time")
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var deletedAt int64
	if err := tx.QueryRowContext(ctx, `SELECT deleted_at FROM users WHERE id=? FOR UPDATE`, userID).Scan(&deletedAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return false, err
	}
	var pending int64
	err = tx.QueryRowContext(ctx, `SELECT pending_reset_date FROM user_passwords WHERE user_id=? FOR UPDATE`, userID).Scan(&pending)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && (pending == 0 || pending > now)) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if deletedAt != 0 {
		return false, nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE user_passwords SET has_password=0,srp_id=0,srp_verifier='',srp_b='',srp_b_secret='',current_salt1='',current_salt2='',current_g=0,current_p='',hint='',recovery_email='',email_confirmed=0,email_unconfirmed_pattern='',pending_reset_date=0,reset_message_id=0,enabled_notice_pending=0,secure_random='',password_changed_at=0 WHERE user_id=?`, userID); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

// nonNilBytes keeps VARBINARY NOT NULL columns from receiving NULL for nil slices.
func nonNilBytes(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}

// CompleteAuthorizationPassword clears password_pending only when the key is
// still a pending authorization of userID. It refreshes created_at/active_at
// (a completed login is a fresh session) and returns the updated row so callers
// can revalidate before caching or binding the session.
func (s *Store) CompleteAuthorizationPassword(ctx context.Context, keyHex string, userID int64) (Authorization, error) {
	if keyHex == "" || userID <= 0 {
		return Authorization{}, ErrAuthorizationNotFound
	}
	res, err := s.DB.ExecContext(ctx,
		`UPDATE authorizations
		 SET password_pending=0, created_at=NOW(), active_at=NOW(), unconfirmed=0
		 WHERE auth_key_id=? AND user_id=? AND password_pending=1 AND pending_cancelled=0`, keyHex, userID)
	if err != nil {
		return Authorization{}, fmt.Errorf("complete authorization password: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return Authorization{}, fmt.Errorf("complete authorization password: %w", err)
	}
	if n == 0 {
		return Authorization{}, ErrAuthorizationNotFound
	}
	row, found, err := s.AuthorizationByKey(ctx, keyHex)
	if err != nil {
		return Authorization{}, err
	}
	if !found || row.UserID != userID || row.PasswordPending {
		return Authorization{}, ErrAuthorizationNotFound
	}
	return row, nil
}

// GenerateEmailCode returns the 2FA recovery email code. Development mode uses
// the fixed code 22222; other modes generate a random code of EmailCodeLength
// digits. Email codes are sent through the configured provider in both modes.
func GenerateEmailCode(testMode bool) (string, error) {
	if testMode {
		return "22222", nil
	}
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	n := binary.LittleEndian.Uint32(b[:]) % 100000
	return fmt.Sprintf("%05d", n), nil
}

func passwordEmailCodeKey(userID int64) string {
	return "password_email_code:" + fmt.Sprint(userID)
}

func passwordRecoveryCodeKey(userID int64) string {
	return "password_recovery_code:" + fmt.Sprint(userID)
}

// SavePasswordEmailCode and SavePasswordRecoveryCode are store-level helpers.
// The RPC delivery path stages a pending snapshot before contacting the sender.
func (s *Store) SavePasswordEmailCode(ctx context.Context, userID int64, testMode bool) (string, error) {
	return s.savePasswordCode(ctx, userID, testMode, false)
}

func (s *Store) SavePasswordRecoveryCode(ctx context.Context, userID int64, testMode bool) (string, error) {
	return s.savePasswordCode(ctx, userID, testMode, true)
}

func (s *Store) savePasswordCode(ctx context.Context, userID int64, testMode, recovery bool) (string, error) {
	if userID <= 0 {
		return "", errors.New("password: user_id is required")
	}
	p, _, err := s.GetUserPassword(ctx, userID)
	if err != nil {
		return "", err
	}
	code, err := GenerateEmailCode(testMode)
	if err != nil {
		return "", err
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", err
	}
	rec := EmailCode{DeliveryID: fmt.Sprintf("%x", id), UserID: userID, Code: code, Binding: PasswordEmailBinding(p)}
	return code, s.UpdateEmailCode(ctx, PasswordEmailSlot(userID, recovery), nil, &rec, true)
}

func (s *Store) VerifyPasswordEmailCode(ctx context.Context, userID int64, code string, consume bool) error {
	return s.verifyPasswordCode(ctx, userID, code, consume, false)
}

func (s *Store) VerifyPasswordRecoveryCode(ctx context.Context, userID int64, code string, consume bool) error {
	return s.verifyPasswordCode(ctx, userID, code, consume, true)
}

func (s *Store) verifyPasswordCode(ctx context.Context, userID int64, code string, consume, recovery bool) error {
	p, _, err := s.GetUserPassword(ctx, userID)
	if err != nil {
		return err
	}
	slot := PasswordEmailSlot(userID, recovery)
	rec, err := s.EmailSnapshot(ctx, slot)
	if err != nil {
		return err
	}
	if rec.UserID != userID || rec.Binding != PasswordEmailBinding(p) {
		return ErrCodeNotFound
	}
	return s.VerifyEmailCode(ctx, slot, rec, code, consume)
}

func (s *Store) ClearPasswordEmailCode(ctx context.Context, userID int64) error {
	return s.UpdateEmailCode(ctx, PasswordEmailSlot(userID, false), nil, nil, false)
}

func (s *Store) ClearPasswordRecoveryCode(ctx context.Context, userID int64) error {
	return s.UpdateEmailCode(ctx, PasswordEmailSlot(userID, true), nil, nil, false)
}

// ListExpiredPasswordResets returns users whose 7-day password reset request
// has expired without being canceled.
func (s *Store) ListExpiredPasswordResets(ctx context.Context, now int64, limit int) ([]int64, error) {
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	rows, err := s.DB.QueryContext(ctx,
		`SELECT user_id FROM user_passwords
		 WHERE has_password=1 AND pending_reset_date>0 AND pending_reset_date<=?
		 ORDER BY user_id LIMIT ?`, now, limit)
	if err != nil {
		return nil, fmt.Errorf("list expired password resets: %w", err)
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("list expired password resets: %w", err)
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// deletedAccountPhone returns a letters-only sentinel phone for a deleted
// account. It contains no digits, so FindUserByPhone can never resolve the
// deleted row from a real phone number, and the original phone is released.
func deletedAccountPhone(userID int64) string {
	const alphabet = "abcdefghijklmnopqrstuvwxyz"
	n := userID
	if n < 0 {
		n = -n
	}
	var b []byte
	if n == 0 {
		b = append(b, 'a')
	}
	for n > 0 {
		b = append(b, alphabet[n%26])
		n /= 26
	}
	for i, j := 0, len(b)-1; i < j; i, j = i+1, j-1 {
		b[i], b[j] = b[j], b[i]
	}
	return "deleted-" + string(b)
}
