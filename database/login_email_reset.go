package database

import (
	"context"
	"database/sql"
	"errors"
)

var ErrLoginEmailResetPending = errors.New("login email reset already requested")

// LoginEmailBinding is checked again under a row lock at login, including
// when an address was changed and then changed back during the OTP lifetime.
type LoginEmailBinding struct {
	Phone, Email string
	Version      int64
}

type LoginEmailState struct {
	LoginEmailBinding
	Premium      bool
	ResetAt, Now int64
}

func (s LoginEmailState) ResetReady() bool {
	return s.Premium || (s.ResetAt > 0 && s.ResetAt <= s.Now)
}

// A new phone owner must not inherit an elapsed wait. Do not duplicate the
// phone or email in a task record that could survive deletion of the account.
const resetFor = "UNHEX(SHA2(CONCAT(phone, ':', login_email), 256))"
const loginEmailStateQuery = `SELECT phone, COALESCE(login_email,''), login_email_version, premium,
	IF(login_email_reset_for = ` + resetFor + `, login_email_reset_at, 0), UNIX_TIMESTAMP()
	FROM users WHERE id=? AND deleted_at=0`

func scanLoginEmailState(row *sql.Row) (LoginEmailState, error) {
	var state LoginEmailState
	err := row.Scan(&state.Phone, &state.Email, &state.Version, &state.Premium, &state.ResetAt, &state.Now)
	return state, err
}

func (s *Store) LoginEmailState(ctx context.Context, userID int64) (LoginEmailState, error) {
	return scanLoginEmailState(s.DB.QueryRowContext(ctx, loginEmailStateQuery, userID))
}

func lockLoginEmail(ctx context.Context, tx *sql.Tx, userID int64, expected LoginEmailBinding) (LoginEmailState, error) {
	state, err := scanLoginEmailState(tx.QueryRowContext(ctx, loginEmailStateQuery+" FOR UPDATE", userID))
	if errors.Is(err, sql.ErrNoRows) || (err == nil && (state.Email == "" || state.LoginEmailBinding != expected)) {
		return state, ErrCodeNotFound
	}
	return state, err
}

// RequestLoginEmailReset returns a new deadline, or zero when the phone
// challenge can be issued now. Only a verified phone code can clear the email.
func (s *Store) RequestLoginEmailReset(ctx context.Context, userID int64, expected LoginEmailBinding, wait int) (int64, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	state, err := lockLoginEmail(ctx, tx, userID, expected)
	if err != nil {
		return 0, err
	}
	if state.ResetReady() {
		return 0, nil
	}
	if state.ResetAt != 0 {
		return 0, ErrLoginEmailResetPending
	}
	if wait <= 0 || state.Now+int64(wait) > 1<<31-1 {
		return 0, errors.New("invalid login email reset deadline")
	}
	at := state.Now + int64(wait)
	if _, err := tx.ExecContext(ctx, `UPDATE users SET login_email_reset_at=?, login_email_reset_for=`+resetFor+` WHERE id=?`, at, userID); err != nil {
		return 0, err
	}
	return at, tx.Commit()
}

// The authorization and the reset commit together or neither does. Keep
// other devices, 2FA settings and the recovery mailbox untouched.
type LoginEmailProof struct {
	LoginEmailBinding
	Reset bool
}

func (p LoginEmailProof) apply(ctx context.Context, tx *sql.Tx, a Authorization) error {
	state, err := lockLoginEmail(ctx, tx, a.UserID, p.LoginEmailBinding)
	if err != nil || !p.Reset {
		return err
	}
	if !state.ResetReady() {
		return ErrCodeNotFound
	}
	// If a concurrent device changed the password requirement between
	// HasUserPassword and this transaction, do not create a weaker login.
	var hasPassword bool
	err = tx.QueryRowContext(ctx, `SELECT has_password FROM user_passwords WHERE user_id=? FOR UPDATE`, a.UserID).Scan(&hasPassword)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if hasPassword != a.PasswordPending {
		return ErrCodeNotFound
	}
	_, err = tx.ExecContext(ctx, `UPDATE users SET login_email=NULL, login_email_version=login_email_version+1,
		login_email_reset_at=0, login_email_reset_for=NULL WHERE id=?`, a.UserID)
	return err
}
