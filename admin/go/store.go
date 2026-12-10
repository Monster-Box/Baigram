package admin

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"golang.org/x/crypto/bcrypt"
)

var (
	ErrAccountNotFound = errors.New("admin account not found")
	ErrUsernameTaken   = errors.New("username already taken")
	ErrLastSuper       = errors.New("must keep at least one enabled super admin")
)

type Account struct {
	ID           int64
	Username     string
	PasswordHash string
	TOTPSecret   string
	TOTPEnabled  bool
	Role         string
	Disabled     bool
	Permissions  string
	CreatedAt    int64
}

type Store interface {
	AdminByUsername(ctx context.Context, username string) (*Account, error)
	AdminByID(ctx context.Context, id int64) (*Account, error)
	ListAdmins(ctx context.Context) ([]*Account, error)
	CreateAdmin(ctx context.Context, a *Account) error
	UpdateAdmin(ctx context.Context, a *Account) error
	DeleteAdmin(ctx context.Context, id int64) error
	Count(ctx context.Context) (int, error)
}

type MySQLStore struct {
	db *sql.DB
}

func NewMySQLStore(db *sql.DB) *MySQLStore {
	return &MySQLStore{db: db}
}

const accountColumns = `id, username, password_hash, COALESCE(totp_secret,''), totp_enabled, COALESCE(role,'admin'), COALESCE(disabled,0), COALESCE(permissions,''), COALESCE(created_at,0)`

func scanAccount(row interface{ Scan(...any) error }) (*Account, error) {
	var a Account
	var totpEnabled, disabled int
	if err := row.Scan(&a.ID, &a.Username, &a.PasswordHash, &a.TOTPSecret, &totpEnabled, &a.Role, &disabled, &a.Permissions, &a.CreatedAt); err != nil {
		return nil, err
	}
	a.TOTPEnabled = totpEnabled != 0
	a.Disabled = disabled != 0
	if a.Role == "" {
		a.Role = "admin"
	}
	return &a, nil
}

func (s *MySQLStore) AdminByUsername(ctx context.Context, username string) (*Account, error) {
	a, err := scanAccount(s.db.QueryRowContext(ctx, "SELECT "+accountColumns+" FROM admin_accounts WHERE username=?", username))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrAccountNotFound
	}
	return a, err
}

func (s *MySQLStore) AdminByID(ctx context.Context, id int64) (*Account, error) {
	a, err := scanAccount(s.db.QueryRowContext(ctx, "SELECT "+accountColumns+" FROM admin_accounts WHERE id=?", id))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrAccountNotFound
	}
	return a, err
}

func (s *MySQLStore) ListAdmins(ctx context.Context) ([]*Account, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT "+accountColumns+" FROM admin_accounts ORDER BY id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Account
	for rows.Next() {
		a, err := scanAccount(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (s *MySQLStore) CreateAdmin(ctx context.Context, a *Account) error {
	if a.Role == "" {
		a.Role = "admin"
	}
	if a.Permissions == "" {
		a.Permissions = "{}"
	}
	if a.CreatedAt == 0 {
		a.CreatedAt = time.Now().Unix()
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var maxID sql.NullInt64
	if err := tx.QueryRowContext(ctx, "SELECT id FROM admin_accounts ORDER BY id DESC LIMIT 1 FOR UPDATE").Scan(&maxID); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	id := maxID.Int64 + 1
	if id < 1 {
		id = 1
	}
	if _, err := tx.ExecContext(ctx,
		"INSERT INTO admin_accounts (id, username, password_hash, totp_secret, totp_enabled, role, disabled, permissions, created_at) VALUES (?,?,?,?,?,?,?,?,?)",
		id, a.Username, a.PasswordHash, a.TOTPSecret, a.TOTPEnabled, a.Role, a.Disabled, a.Permissions, a.CreatedAt,
	); err != nil {
		if isDuplicate(err) {
			return ErrUsernameTaken
		}
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	a.ID = id
	return nil
}

func (s *MySQLStore) UpdateAdmin(ctx context.Context, a *Account) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	old, err := scanAccount(tx.QueryRowContext(ctx, "SELECT "+accountColumns+" FROM admin_accounts WHERE id=? FOR UPDATE", a.ID))
	if errors.Is(err, sql.ErrNoRows) {
		return ErrAccountNotFound
	}
	if err != nil {
		return err
	}
	if old.Role == "super" && !old.Disabled && (a.Role != "super" || a.Disabled) {
		var others int
		if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM admin_accounts WHERE role='super' AND disabled=0 AND id<>?", a.ID).Scan(&others); err != nil {
			return err
		}
		if others == 0 {
			return ErrLastSuper
		}
	}
	if _, err := tx.ExecContext(ctx,
		"UPDATE admin_accounts SET username=?, password_hash=?, totp_secret=?, totp_enabled=?, role=?, disabled=?, permissions=? WHERE id=?",
		a.Username, a.PasswordHash, a.TOTPSecret, a.TOTPEnabled, a.Role, a.Disabled, a.Permissions, a.ID,
	); err != nil {
		if isDuplicate(err) {
			return ErrUsernameTaken
		}
		return err
	}
	return tx.Commit()
}

func (s *MySQLStore) DeleteAdmin(ctx context.Context, id int64) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	old, err := scanAccount(tx.QueryRowContext(ctx, "SELECT "+accountColumns+" FROM admin_accounts WHERE id=? FOR UPDATE", id))
	if errors.Is(err, sql.ErrNoRows) {
		return ErrAccountNotFound
	}
	if err != nil {
		return err
	}
	var total int
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM admin_accounts").Scan(&total); err != nil {
		return err
	}
	if total <= 1 {
		return ErrLastSuper
	}
	if old.Role == "super" && !old.Disabled {
		var others int
		if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM admin_accounts WHERE role='super' AND disabled=0 AND id<>?", id).Scan(&others); err != nil {
			return err
		}
		if others == 0 {
			return ErrLastSuper
		}
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM admin_accounts WHERE id=?", id); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *MySQLStore) Count(ctx context.Context) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM admin_accounts").Scan(&n)
	return n, err
}

func isDuplicate(err error) bool {
	var me *mysql.MySQLError
	if errors.As(err, &me) {
		return me.Number == 1062
	}
	return strings.Contains(err.Error(), "1062") || strings.Contains(err.Error(), "Duplicate entry")
}

func EnsureInitialAdmin(ctx context.Context, st Store, username, password string) error {
	n, err := st.Count(ctx)
	if err != nil {
		return err
	}
	if n > 0 {
		return nil
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return err
	}
	err = st.CreateAdmin(ctx, &Account{
		Username:     username,
		PasswordHash: string(hash),
		Role:         "super",
		Permissions:  "{}",
	})
	if errors.Is(err, ErrUsernameTaken) {
		return nil
	}
	return err
}
