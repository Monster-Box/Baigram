package database

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

type Authorization struct {
	AuthKeyID            string
	UserID               int64
	Hash                 int64
	Layer                int
	DeviceModel          string
	Platform             string
	SystemVersion        string
	APID                 int
	AppVersion           string
	IP                   string
	PasswordPending      bool
	PendingCancelled     bool
	EncryptedRequestsOff bool
	CallRequestsOff      bool
	Unconfirmed          bool
	TTLDays              int
	CreatedAt            time.Time
	ActiveAt             time.Time
}

type AuthorizationClientInfo struct {
	DeviceModel   string
	Platform      string
	SystemVersion string
	APID          int
	AppVersion    string
	IP            string
	Layer         int
}

const authorizationColumns = `auth_key_id, user_id, hash, layer, device_model, platform,
	system_version, api_id, app_version, ip, password_pending, pending_cancelled,
	encrypted_requests_disabled, call_requests_disabled, unconfirmed, ttl_days,
	created_at, active_at`

func AuthorizationHash(keyHex string) int64 {
	raw, err := hex.DecodeString(keyHex)
	if err != nil || len(raw) != 8 {
		return 0
	}
	sum := sha256.Sum256(raw)
	h := int64(binary.LittleEndian.Uint64(sum[:8]))
	if h == 0 {
		return 1
	}
	return h
}

func authorizationHashRound(keyHex string, round int) int64 {
	raw, err := hex.DecodeString(keyHex)
	if err != nil || len(raw) != 8 {
		return 0
	}
	buf := make([]byte, 0, 9)
	buf = append(buf, raw...)
	buf = append(buf, byte(round))
	sum := sha256.Sum256(buf)
	h := int64(binary.LittleEndian.Uint64(sum[:8]))
	if h == 0 {
		return 1
	}
	return h
}

const maxUpsertAttempts = 3

var (
	// ErrAuthKeyRevoked is returned when the auth key has a revocation tombstone.
	ErrAuthKeyRevoked = errors.New("authorization: auth key revoked")
	// ErrAuthKeyOwnerConflict is returned when the auth key is owned by another user.
	ErrAuthKeyOwnerConflict = errors.New("authorization: auth key owned by another user")
)

// isRetryableTxErr 死锁(1213)/锁等待超时(1205) 可重试
func isRetryableTxErr(err error) bool {
	var me *mysql.MySQLError
	if !errors.As(err, &me) {
		return false
	}
	return me.Number == 1213 || me.Number == 1205
}

func scanAuthorization(row interface{ Scan(...any) error }) (Authorization, error) {
	var a Authorization
	var passwordPending, pendingCancelled, encOff, callOff, unconfirmed int
	err := row.Scan(
		&a.AuthKeyID, &a.UserID, &a.Hash, &a.Layer, &a.DeviceModel, &a.Platform,
		&a.SystemVersion, &a.APID, &a.AppVersion, &a.IP, &passwordPending, &pendingCancelled,
		&encOff, &callOff, &unconfirmed, &a.TTLDays, &a.CreatedAt, &a.ActiveAt,
	)
	if err != nil {
		return Authorization{}, err
	}
	a.PasswordPending = passwordPending != 0
	a.PendingCancelled = pendingCancelled != 0
	a.EncryptedRequestsOff = encOff != 0
	a.CallRequestsOff = callOff != 0
	a.Unconfirmed = unconfirmed != 0
	return a, nil
}

func (s *Store) UpsertAuthorization(ctx context.Context, a Authorization) (int64, error) {
	if a.AuthKeyID == "" || a.UserID == 0 {
		return 0, errors.New("authorization: auth_key_id and user_id are required")
	}
	hash := a.Hash
	if hash == 0 {
		hash = AuthorizationHash(a.AuthKeyID)
	}
	if hash == 0 {
		return 0, errors.New("authorization: bad auth_key_id")
	}

	for attempt := 0; attempt < maxUpsertAttempts; attempt++ {
		got, uerr := s.upsertAuthorizationOnce(ctx, a, hash)
		if uerr == nil {
			return got, nil
		}
		if !isRetryableTxErr(uerr) || attempt == maxUpsertAttempts-1 {
			return 0, uerr
		}
	}
	return 0, errors.New("authorization: upsert retry exhausted")
}

// 单次事务
func (s *Store) upsertAuthorizationOnce(ctx context.Context, a Authorization, hash int64) (int64, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	if err := tx.QueryRowContext(ctx,
		`SELECT 1 FROM revoked_auth_keys WHERE auth_key_id = ? FOR UPDATE`, a.AuthKeyID).Scan(new(int)); err == nil {
		return 0, ErrAuthKeyRevoked
	} else if !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}

	//已存在的key走UPDATE
	var existingHash, existingUser int64
	err = tx.QueryRowContext(ctx,
		`SELECT user_id, hash FROM authorizations WHERE auth_key_id = ? FOR UPDATE`, a.AuthKeyID).Scan(&existingUser, &existingHash)
	switch {
	case err == nil:
		if existingUser != a.UserID {
			return 0, ErrAuthKeyOwnerConflict
		}
		hash = existingHash
		if err := updateAuthorizationTx(ctx, tx, a, hash); err != nil {
			return 0, err
		}
	case errors.Is(err, sql.ErrNoRows):
		insertedHash, ierr := insertAuthorizationTx(ctx, tx, a, hash)
		if ierr != nil {
			return 0, ierr
		}
		hash = insertedHash
	default:
		return 0, err
	}

	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return hash, nil
}

// 插入一条新的授权记录
func insertAuthorizationTx(ctx context.Context, tx *sql.Tx, a Authorization, hash int64) (int64, error) {
	inserted := false
	for round := 0; round < 8; round++ {
		_, err := tx.ExecContext(ctx, `
			INSERT INTO authorizations
				(auth_key_id, user_id, hash, layer, device_model, platform, system_version,
				 api_id, app_version, ip, password_pending, pending_cancelled, ttl_days, created_at, active_at)
			VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,NOW(),NOW())`,
			a.AuthKeyID, a.UserID, hash, a.Layer, a.DeviceModel, a.Platform,
			a.SystemVersion, a.APID, a.AppVersion, a.IP, boolInt(a.PasswordPending), boolInt(a.PendingCancelled), a.TTLDays)
		if err == nil {
			inserted = true
			break
		}
		var me *mysql.MySQLError
		if !errors.As(err, &me) || me.Number != 1062 {
			return 0, err
		}
		var holder string
		if qerr := tx.QueryRowContext(ctx,
			`SELECT auth_key_id FROM authorizations WHERE user_id = ? AND hash = ?`,
			a.UserID, hash).Scan(&holder); qerr != nil {
			return 0, err
		}
		if holder == a.AuthKeyID {
			if err := updateAuthorizationTx(ctx, tx, a, hash); err != nil {
				return 0, err
			}
			inserted = true
			break
		}
		hash = authorizationHashRound(a.AuthKeyID, round+1)
		if hash == 0 {
			return 0, err
		}
	}
	if !inserted {
		return 0, errors.New("authorization: hash collision not resolvable")
	}
	return hash, nil
}

// 原子持久化存储身份验证密钥及其针对 a.UserID 的授权
func (s *Store) BindLoginKey(ctx context.Context, a Authorization, key []byte, keyType int,
	salt int64, expiresIn int, expiresAt int64) (Authorization, bool, error) {
	return s.BindLoginKeyWithEmail(ctx, a, key, keyType, salt, expiresIn, expiresAt, nil)
}

func (s *Store) BindLoginKeyWithEmail(ctx context.Context, a Authorization, key []byte, keyType int,
	salt int64, expiresIn int, expiresAt int64, proof *LoginEmailProof) (Authorization, bool, error) {
	if a.AuthKeyID == "" || a.UserID == 0 {
		return Authorization{}, false, errors.New("authorization: auth_key_id and user_id are required")
	}
	if keyType < 1 || keyType > 3 {
		return Authorization{}, false, fmt.Errorf("refuse to persist auth key type=%d", keyType)
	}
	hash := a.Hash
	if hash == 0 {
		hash = AuthorizationHash(a.AuthKeyID)
	}
	if hash == 0 {
		return Authorization{}, false, errors.New("authorization: bad auth_key_id")
	}
	for attempt := 0; attempt < maxUpsertAttempts; attempt++ {
		row, existed, err := s.bindLoginKeyOnce(ctx, a, key, keyType, salt, expiresIn, expiresAt, hash, proof)
		if err == nil {
			return row, existed, nil
		}
		if !isRetryableTxErr(err) || attempt == maxUpsertAttempts-1 {
			return Authorization{}, false, err
		}
	}
	return Authorization{}, false, errors.New("authorization: bind retry exhausted")
}

func (s *Store) bindLoginKeyOnce(ctx context.Context, a Authorization, key []byte, keyType int,
	salt int64, expiresIn int, expiresAt int64, hash int64, proof *LoginEmailProof) (Authorization, bool, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return Authorization{}, false, err
	}
	defer tx.Rollback()

	if err := tx.QueryRowContext(ctx,
		`SELECT 1 FROM revoked_auth_keys WHERE auth_key_id = ? FOR UPDATE`, a.AuthKeyID).Scan(new(int)); err == nil {
		return Authorization{}, false, ErrAuthKeyRevoked
	} else if !errors.Is(err, sql.ErrNoRows) {
		return Authorization{}, false, err
	}

	var keyOwner sql.NullInt64
	keyRowExists := true
	err = tx.QueryRowContext(ctx,
		`SELECT user_id FROM auth_keys WHERE auth_key_id = ? FOR UPDATE`, a.AuthKeyID).Scan(&keyOwner)
	if errors.Is(err, sql.ErrNoRows) {
		keyRowExists = false
	} else if err != nil {
		return Authorization{}, false, err
	}

	// 未完成的登录(卡在 2FA)不占用 auth key: 客户端放弃后换号登录会复用同一把 key,
	// 允许新登录接管 pending 授权; 已完成的授权仍然拒绝改绑到其他用户。
	existed := false
	pendingTakeover := false
	var existingUser, existingHash int64
	var existingPending bool
	err = tx.QueryRowContext(ctx,
		`SELECT user_id, hash, password_pending FROM authorizations WHERE auth_key_id = ? FOR UPDATE`, a.AuthKeyID).
		Scan(&existingUser, &existingHash, &existingPending)
	switch {
	case err == nil:
		if existingUser != a.UserID {
			if !existingPending {
				return Authorization{}, false, ErrAuthKeyOwnerConflict
			}
			pendingTakeover = true
		}
		existed = true
		hash = existingHash
	case errors.Is(err, sql.ErrNoRows):
	default:
		return Authorization{}, false, err
	}

	if proof != nil {
		if proof.Reset && existed && !existingPending {
			return Authorization{}, false, ErrAuthKeyOwnerConflict
		}
		if err := proof.apply(ctx, tx, a); err != nil {
			return Authorization{}, false, err
		}
	}
	if keyRowExists {
		if keyOwner.Valid && keyOwner.Int64 != 0 && keyOwner.Int64 != a.UserID && !pendingTakeover {
			return Authorization{}, false, ErrAuthKeyOwnerConflict
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE auth_keys SET user_id = ?, server_salt = ?, expires_at = ? WHERE auth_key_id = ?`,
			a.UserID, salt, expiresAt, a.AuthKeyID); err != nil {
			return Authorization{}, false, err
		}
	} else {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO auth_keys (auth_key_id, auth_key, user_id, key_type, server_salt, expires_in, expires_at)
			 VALUES (?,?,?,?,?,?,?)`,
			a.AuthKeyID, key, a.UserID, keyType, salt, expiresIn, expiresAt); err != nil {
			return Authorization{}, false, err
		}
	}

	if existed {
		if err := updateAuthorizationTx(ctx, tx, a, hash); err != nil {
			return Authorization{}, false, err
		}
		if existingPending {
			// 新的登录覆盖旧的未完成登录(同账号重试或换账号接管): 这是一段全新
			// 的登录会话, 刷新创建/活跃时间并清除旧的未确认/取消标记.
			if _, err := tx.ExecContext(ctx,
				`UPDATE authorizations SET created_at=NOW(), active_at=NOW(), unconfirmed=0, pending_cancelled=0 WHERE auth_key_id=?`,
				a.AuthKeyID); err != nil {
				return Authorization{}, false, err
			}
		}
		if pendingTakeover {
			// 旧账号的未完成登录不算已存在的授权, 新登录按首次登录处理(通知/注册).
			existed = false
		}
	} else {
		insertedHash, ierr := insertAuthorizationTx(ctx, tx, a, hash)
		if ierr != nil {
			return Authorization{}, false, ierr
		}
		hash = insertedHash
	}

	row, err := scanAuthorization(tx.QueryRowContext(ctx,
		`SELECT `+authorizationColumns+` FROM authorizations WHERE auth_key_id = ?`, a.AuthKeyID))
	if err != nil {
		return Authorization{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return Authorization{}, false, err
	}
	return row, existed, nil
}

func updateAuthorizationTx(ctx context.Context, tx *sql.Tx, a Authorization, hash int64) error {
	_, err := tx.ExecContext(ctx, `
		UPDATE authorizations SET
			user_id = ?,
			hash = ?,
			layer = ?,
			device_model = IF(? <> '', ?, device_model),
			platform = IF(? <> '', ?, platform),
			system_version = IF(? <> '', ?, system_version),
			api_id = IF(? <> 0, ?, api_id),
			app_version = IF(? <> '', ?, app_version),
			ip = IF(? <> '', ?, ip),
			password_pending = ?,
			pending_cancelled = ?,
			ttl_days = IF(? > 0, ?, ttl_days),
			active_at = NOW()
		WHERE auth_key_id = ?`,
		a.UserID, hash, a.Layer,
		a.DeviceModel, a.DeviceModel,
		a.Platform, a.Platform,
		a.SystemVersion, a.SystemVersion,
		a.APID, a.APID,
		a.AppVersion, a.AppVersion,
		a.IP, a.IP,
		boolInt(a.PasswordPending), boolInt(a.PendingCancelled),
		a.TTLDays, a.TTLDays,
		a.AuthKeyID)
	return err
}

func (s *Store) AuthorizationByKey(ctx context.Context, keyHex string) (Authorization, bool, error) {
	row := s.DB.QueryRowContext(ctx,
		`SELECT `+authorizationColumns+` FROM authorizations WHERE auth_key_id = ?`, keyHex)
	a, err := scanAuthorization(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Authorization{}, false, nil
	}
	if err != nil {
		return Authorization{}, false, err
	}
	return a, true, nil
}

func (s *Store) AuthorizationByHash(ctx context.Context, userID, hash int64) (Authorization, bool, error) {
	row := s.DB.QueryRowContext(ctx,
		`SELECT `+authorizationColumns+` FROM authorizations WHERE user_id = ? AND hash = ?`, userID, hash)
	a, err := scanAuthorization(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Authorization{}, false, nil
	}
	if err != nil {
		return Authorization{}, false, err
	}
	return a, true, nil
}

func (s *Store) ListAuthorizations(ctx context.Context, userID int64, limit int) ([]Authorization, error) {
	if limit <= 0 || limit > 1000 {
		limit = 200
	}
	rows, err := s.DB.QueryContext(ctx,
		`SELECT `+authorizationColumns+`
		 FROM authorizations WHERE user_id = ?
		 ORDER BY active_at DESC, created_at DESC
		 LIMIT ?`, userID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]Authorization, 0, 16)
	for rows.Next() {
		a, err := scanAuthorization(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (s *Store) LoadAllAuthorizations(ctx context.Context) ([]Authorization, error) {
	rows, err := s.DB.QueryContext(ctx,
		`SELECT `+authorizationColumns+` FROM authorizations`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]Authorization, 0, 64)
	for rows.Next() {
		a, err := scanAuthorization(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (s *Store) RefreshAuthorization(ctx context.Context, keyHex string, info AuthorizationClientInfo) error {
	_, err := s.DB.ExecContext(ctx, `
		UPDATE authorizations SET
			layer = IF(? > 0, ?, layer),
			device_model = IF(? <> '', ?, device_model),
			platform = IF(? <> '', ?, platform),
			system_version = IF(? <> '', ?, system_version),
			api_id = IF(? <> 0, ?, api_id),
			app_version = IF(? <> '', ?, app_version),
			ip = IF(? <> '', ?, ip),
			active_at = NOW()
		WHERE auth_key_id = ?`,
		info.Layer, info.Layer,
		info.DeviceModel, info.DeviceModel,
		info.Platform, info.Platform,
		info.SystemVersion, info.SystemVersion,
		info.APID, info.APID,
		info.AppVersion, info.AppVersion,
		info.IP, info.IP,
		keyHex)
	return err
}

func (s *Store) UpdateAuthorizationClientInfo(ctx context.Context, keyHex string, info AuthorizationClientInfo) error {
	_, err := s.DB.ExecContext(ctx, `
		UPDATE authorizations SET
			layer = IF(? > 0, ?, layer),
			device_model = IF(? <> '', ?, device_model),
			platform = IF(? <> '', ?, platform),
			system_version = IF(? <> '', ?, system_version),
			api_id = IF(? <> 0, ?, api_id),
			app_version = IF(? <> '', ?, app_version),
			ip = IF(? <> '', ?, ip)
		WHERE auth_key_id = ?`,
		info.Layer, info.Layer,
		info.DeviceModel, info.DeviceModel,
		info.Platform, info.Platform,
		info.SystemVersion, info.SystemVersion,
		info.APID, info.APID,
		info.AppVersion, info.AppVersion,
		info.IP, info.IP,
		keyHex)
	return err
}

func putAuthKeyTombstone(ctx context.Context, tx *sql.Tx, keyHex string, userID int64) error {
	_, err := tx.ExecContext(ctx, `
		INSERT INTO revoked_auth_keys (auth_key_id, user_id, revoked_at)
		VALUES (?,?,NOW())
		ON DUPLICATE KEY UPDATE user_id=VALUES(user_id), revoked_at=NOW()`, keyHex, userID)
	return err
}

// 用于判断 keyHex 是否存在撤销标记
func (s *Store) IsAuthKeyRevoked(ctx context.Context, keyHex string) (bool, error) {
	var one int
	err := s.DB.QueryRowContext(ctx,
		`SELECT 1 FROM revoked_auth_keys WHERE auth_key_id=?`, keyHex).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// 遇到数据库死锁 重试fn
func retryDeadlock(fn func() error) error {
	var err error
	for attempt := 0; attempt < maxUpsertAttempts; attempt++ {
		err = fn()
		if err == nil || !isRetryableTxErr(err) || attempt == maxUpsertAttempts-1 {
			return err
		}
	}
	return err
}

func (s *Store) DeleteAuthorizationByKey(ctx context.Context, keyHex string) error {
	return retryDeadlock(func() error { return s.deleteAuthorizationByKeyOnce(ctx, keyHex) })
}

func (s *Store) deleteAuthorizationByKeyOnce(ctx context.Context, keyHex string) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var userID int64
	if err := tx.QueryRowContext(ctx,
		`SELECT user_id FROM authorizations WHERE auth_key_id = ?`, keyHex).Scan(&userID); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM authorizations WHERE auth_key_id = ?`, keyHex); err != nil {
		return err
	}
	if err := putAuthKeyTombstone(ctx, tx, keyHex, userID); err != nil {
		return err
	}
	return tx.Commit()
}

// PendingAuthorizationTTL is how long a password_pending (unfinished 2FA)
// login may stay around regardless of the user's normal authorization TTL.
const PendingAuthorizationTTL = 24 * time.Hour

// CancelPendingAuthorization marks a password_pending authorization as
// cancelled (incomplete login) so auth.checkPassword can no longer promote it,
// while the row stays visible in the device list until expiry/termination.
func (s *Store) CancelPendingAuthorization(ctx context.Context, keyHex string, userID int64) (bool, error) {
	if keyHex == "" || userID <= 0 {
		return false, nil
	}
	res, err := s.DB.ExecContext(ctx,
		`UPDATE authorizations SET pending_cancelled=1
		 WHERE auth_key_id=? AND user_id=? AND password_pending=1 AND pending_cancelled=0`,
		keyHex, userID)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

// DeletePendingAuthorizationByKey removes the authorization row of an
// unfinished password_pending login (the client cancelled the 2FA login flow)
// without deleting or tombstoning the auth key, so the same key can start a
// new login immediately. The auth key's user binding is released as well.
func (s *Store) DeletePendingAuthorizationByKey(ctx context.Context, keyHex string, userID int64, createdBefore time.Time) (Authorization, bool, error) {
	if keyHex == "" || userID <= 0 {
		return Authorization{}, false, nil
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return Authorization{}, false, err
	}
	defer tx.Rollback()
	a, err := scanAuthorization(tx.QueryRowContext(ctx,
		`SELECT `+authorizationColumns+` FROM authorizations WHERE auth_key_id = ? FOR UPDATE`, keyHex))
	if errors.Is(err, sql.ErrNoRows) {
		return Authorization{}, false, nil
	}
	if err != nil {
		return Authorization{}, false, err
	}
	if !a.PasswordPending || a.UserID != userID {
		// Only unfinished logins of the expected account may be retired lazily;
		// a concurrent checkPassword or takeover changes the row.
		return Authorization{}, false, nil
	}
	if !createdBefore.IsZero() && !a.CreatedAt.Before(createdBefore) {
		// The pending row was refreshed by a newer login attempt.
		return Authorization{}, false, nil
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM authorizations WHERE auth_key_id = ?`, keyHex); err != nil {
		return Authorization{}, false, err
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE auth_keys SET user_id = 0 WHERE auth_key_id = ?`, keyHex); err != nil {
		return Authorization{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return Authorization{}, false, err
	}
	return a, true, nil
}

func (s *Store) DeleteAuthorizationByHash(ctx context.Context, userID, hash int64) (Authorization, bool, error) {
	var row Authorization
	var ok bool
	err := retryDeadlock(func() error {
		var derr error
		row, ok, derr = s.deleteAuthorizationByHashOnce(ctx, userID, hash)
		return derr
	})
	if err != nil {
		return Authorization{}, false, err
	}
	return row, ok, nil
}

func (s *Store) deleteAuthorizationByHashOnce(ctx context.Context, userID, hash int64) (Authorization, bool, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return Authorization{}, false, err
	}
	defer tx.Rollback()

	a, err := scanAuthorization(tx.QueryRowContext(ctx,
		`SELECT `+authorizationColumns+`
		 FROM authorizations WHERE user_id = ? AND hash = ?
		 FOR UPDATE`, userID, hash))
	if errors.Is(err, sql.ErrNoRows) {
		return Authorization{}, false, nil
	}
	if err != nil {
		return Authorization{}, false, err
	}
	res, err := tx.ExecContext(ctx,
		`DELETE FROM authorizations WHERE user_id = ? AND hash = ? AND auth_key_id = ?`,
		userID, hash, a.AuthKeyID)
	if err != nil {
		return Authorization{}, false, err
	}
	if n, err := res.RowsAffected(); err != nil {
		return Authorization{}, false, err
	} else if n != 1 {
		return Authorization{}, false, nil
	}
	if _, err := deleteAuthKeyTreeTx(ctx, tx, a.AuthKeyID, a.UserID); err != nil {
		return Authorization{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return Authorization{}, false, err
	}
	return a, true, nil
}

func (s *Store) DeleteAuthorizationsExcept(ctx context.Context, userID int64, keepKeyHex string) ([]Authorization, error) {
	var deleted []Authorization
	err := retryDeadlock(func() error {
		var derr error
		deleted, derr = s.deleteAuthorizationsExceptOnce(ctx, userID, keepKeyHex)
		return derr
	})
	if err != nil {
		return nil, err
	}
	return deleted, nil
}

func (s *Store) deleteAuthorizationsExceptOnce(ctx context.Context, userID int64, keepKeyHex string) ([]Authorization, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx,
		`SELECT `+authorizationColumns+`
		 FROM authorizations
		 WHERE user_id = ? AND auth_key_id <> ?
		 ORDER BY created_at, auth_key_id
		 FOR UPDATE`, userID, keepKeyHex)
	if err != nil {
		return nil, err
	}
	deleted := make([]Authorization, 0, 8)
	for rows.Next() {
		a, err := scanAuthorization(rows)
		if err != nil {
			rows.Close()
			return nil, err
		}
		deleted = append(deleted, a)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	if len(deleted) == 0 {
		return deleted, tx.Commit()
	}
	res, err := tx.ExecContext(ctx,
		`DELETE FROM authorizations WHERE user_id = ? AND auth_key_id <> ?`, userID, keepKeyHex)
	if err != nil {
		return nil, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return nil, err
	}
	if int(n) != len(deleted) {
		return nil, fmt.Errorf("authorization: revoke-all deleted %d of %d rows", n, len(deleted))
	}
	for _, a := range deleted {
		if _, err := deleteAuthKeyTreeTx(ctx, tx, a.AuthKeyID, a.UserID); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return deleted, nil
}

func (s *Store) SetAuthorizationTTLDays(ctx context.Context, userID int64, keyHex string, days int) (bool, error) {
	res, err := s.DB.ExecContext(ctx,
		`UPDATE authorizations SET ttl_days = ? WHERE user_id = ? AND auth_key_id = ?`,
		days, userID, keyHex)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	if n == 1 {
		return true, nil
	}
	var exists int
	if err := s.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM authorizations WHERE user_id = ? AND auth_key_id = ?`,
		userID, keyHex).Scan(&exists); err != nil {
		return false, err
	}
	return exists > 0, nil
}

func (s *Store) UpdateAuthorizationSettings(ctx context.Context, userID, hash int64,
	encOff, callOff, confirmed *bool) (bool, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	var keyHex string
	err = tx.QueryRowContext(ctx,
		`SELECT auth_key_id FROM authorizations
		 WHERE user_id = ? AND hash = ? FOR UPDATE`, userID, hash).Scan(&keyHex)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	sets := make([]string, 0, 3)
	args := make([]any, 0, 4)
	if encOff != nil {
		sets = append(sets, "encrypted_requests_disabled = ?")
		args = append(args, boolInt(*encOff))
	}
	if callOff != nil {
		sets = append(sets, "call_requests_disabled = ?")
		args = append(args, boolInt(*callOff))
	}
	if confirmed != nil && *confirmed {
		sets = append(sets, "unconfirmed = 0")
	}
	if len(sets) == 0 {
		return true, nil
	}
	args = append(args, userID, hash)
	if _, err := tx.ExecContext(ctx,
		"UPDATE authorizations SET "+strings.Join(sets, ", ")+" WHERE user_id = ? AND hash = ?",
		args...); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

func (s *Store) BackfillAuthorizations(ctx context.Context) (int64, error) {
	rows, err := s.DB.QueryContext(ctx, `
		SELECT k.auth_key_id, k.user_id, k.created_at
		FROM auth_keys k
		JOIN users u ON u.id = k.user_id
		LEFT JOIN authorizations a ON a.auth_key_id = k.auth_key_id
		LEFT JOIN revoked_auth_keys r ON r.auth_key_id = k.auth_key_id
		WHERE k.key_type = 1 AND k.user_id IS NOT NULL
		  AND a.auth_key_id IS NULL AND r.auth_key_id IS NULL`)
	if err != nil {
		return 0, err
	}
	type missing struct {
		keyHex string
		userID int64
		at     time.Time
	}
	var list []missing
	for rows.Next() {
		var m missing
		if err := rows.Scan(&m.keyHex, &m.userID, &m.at); err != nil {
			rows.Close()
			return 0, err
		}
		list = append(list, m)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, err
	}
	rows.Close()

	var inserted int64
	for _, m := range list {
		hash := AuthorizationHash(m.keyHex)
		for round := 0; round < 8 && hash != 0; round++ {
			res, err := s.DB.ExecContext(ctx, `
				INSERT IGNORE INTO authorizations
					(auth_key_id, user_id, hash, created_at, active_at)
				VALUES (?, ?, ?, ?, ?)`,
				m.keyHex, m.userID, hash, m.at, m.at)
			if err != nil {
				return inserted, err
			}
			n, err := res.RowsAffected()
			if err != nil {
				return inserted, err
			}
			if n == 1 {
				inserted++
				break
			}
			var exists int
			if err := s.DB.QueryRowContext(ctx,
				`SELECT COUNT(*) FROM authorizations WHERE auth_key_id = ?`, m.keyHex).Scan(&exists); err != nil {
				return inserted, err
			}
			if exists > 0 {
				break
			}
			hash = authorizationHashRound(m.keyHex, round+1)
		}
	}
	return inserted, nil
}

func (s *Store) ExpireAuthorizations(ctx context.Context, limit int) ([]Authorization, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	pendingHours := int(PendingAuthorizationTTL / time.Hour)
	rows, err := s.DB.QueryContext(ctx, `
		SELECT `+authorizationColumns+`
		FROM authorizations
		WHERE (ttl_days > 0 AND active_at < DATE_SUB(NOW(), INTERVAL ttl_days DAY))
		   OR (password_pending = 1 AND created_at < DATE_SUB(NOW(), INTERVAL ? HOUR))
		ORDER BY active_at
		LIMIT ?`, pendingHours, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	expired := make([]Authorization, 0, limit)
	for rows.Next() {
		a, err := scanAuthorization(rows)
		if err != nil {
			return nil, err
		}
		expired = append(expired, a)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	removed := make([]Authorization, 0, len(expired))
	if len(expired) == 0 {
		return removed, nil
	}
	//一批过期记录共用一个事务
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	for _, a := range expired {
		res, err := tx.ExecContext(ctx, `
			DELETE FROM authorizations
			WHERE auth_key_id = ?
			  AND ((ttl_days > 0 AND active_at < DATE_SUB(NOW(), INTERVAL ttl_days DAY))
			    OR (password_pending = 1 AND created_at < DATE_SUB(NOW(), INTERVAL ? HOUR)))`,
			a.AuthKeyID, pendingHours)
		if err != nil {
			return nil, err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return nil, err
		}
		if n == 1 {
			if _, err := deleteAuthKeyTreeTx(ctx, tx, a.AuthKeyID, a.UserID); err != nil {
				return nil, err
			}
			removed = append(removed, a)
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return removed, nil
}

func (s *Store) DeleteRevokedAuthKeys(ctx context.Context, graceDays int) (int64, error) {
	if graceDays <= 0 {
		return 0, nil
	}
	res, err := s.DB.ExecContext(ctx, `
		DELETE k FROM auth_keys k
		JOIN revoked_auth_keys r ON r.auth_key_id = k.auth_key_id
		WHERE k.key_type = 1
		  AND r.revoked_at < DATE_SUB(NOW(), INTERVAL ? DAY)
		  AND NOT EXISTS (
			SELECT 1 FROM authorizations a WHERE a.auth_key_id = k.auth_key_id
		  )`, graceDays)
	if err != nil {
		return 0, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	if _, err := s.DB.ExecContext(ctx, `
		DELETE b FROM temp_key_bindings b
		LEFT JOIN auth_keys k ON k.auth_key_id = b.perm_auth_key_id
		WHERE k.auth_key_id IS NULL`); err != nil {
		return n, err
	}
	if _, err := s.DB.ExecContext(ctx, `
		DELETE r FROM revoked_auth_keys r
		LEFT JOIN auth_keys k ON k.auth_key_id = r.auth_key_id
		WHERE k.auth_key_id IS NULL`); err != nil {
		return n, err
	}
	return n, nil
}

func (s *Store) OldAuthorizations(ctx context.Context, userID int64, excludeKey string, before time.Time) ([]Authorization, error) {
	rows, err := s.DB.QueryContext(ctx,
		"SELECT "+authorizationColumns+` FROM authorizations
		 WHERE user_id=? AND auth_key_id<>? AND created_at<=?
		 ORDER BY created_at`, userID, excludeKey, before)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]Authorization, 0, 4)
	for rows.Next() {
		a, err := scanAuthorization(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (s *Store) PromptAuthorizations(ctx context.Context, userID int64, excludeKey string, cutoff time.Time) ([]Authorization, error) {
	rows, err := s.DB.QueryContext(ctx, // 执行带上下文的参数化查询
		"SELECT "+authorizationColumns+` FROM authorizations
		 WHERE user_id=? AND auth_key_id<>? AND password_pending=0 AND (unconfirmed=0 OR created_at<=?)
		 ORDER BY created_at`, userID, excludeKey, cutoff)
	if err != nil {
		return nil, err //返回空切片和错误
	}
	defer rows.Close()
	out := make([]Authorization, 0, 4)
	for rows.Next() {
		a, err := scanAuthorization(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a) // 追加到结果切片
	}
	return out, rows.Err()
}

// 检查用户是否存在除excludeKey 之外的已确认授权
func (s *Store) HasConfirmedOtherAuthorization(ctx context.Context, userID int64, excludeKey string) (bool, error) {
	var one int // 用于接收占位查询结果的变量
	err := s.DB.QueryRowContext(ctx,
		`SELECT 1 FROM authorizations
		 WHERE user_id=? AND auth_key_id<>? AND password_pending=0 AND unconfirmed=0
		 LIMIT 1`, userID, excludeKey).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) { //未查到任何记录
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func (s *Store) SetAuthorizationUnconfirmed(ctx context.Context, keyHex string, unconfirmed bool) error {
	_, err := s.DB.ExecContext(ctx,
		`UPDATE authorizations SET unconfirmed=? WHERE auth_key_id=?`, boolInt(unconfirmed), keyHex)
	return err
}

func (s *Store) ConfirmStaleAuthorizations(ctx context.Context, before time.Time) (int64, error) {
	res, err := s.DB.ExecContext(ctx,
		`UPDATE authorizations SET unconfirmed=0 WHERE unconfirmed=1 AND created_at<=?`, before)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}
