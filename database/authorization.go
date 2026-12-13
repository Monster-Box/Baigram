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
	system_version, api_id, app_version, ip, password_pending,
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
	var passwordPending, encOff, callOff, unconfirmed int
	err := row.Scan(
		&a.AuthKeyID, &a.UserID, &a.Hash, &a.Layer, &a.DeviceModel, &a.Platform,
		&a.SystemVersion, &a.APID, &a.AppVersion, &a.IP, &passwordPending,
		&encOff, &callOff, &unconfirmed, &a.TTLDays, &a.CreatedAt, &a.ActiveAt,
	)
	if err != nil {
		return Authorization{}, err
	}
	a.PasswordPending = passwordPending != 0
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

	//已存在的key走UPDATE
	var existingHash int64
	err = tx.QueryRowContext(ctx,
		`SELECT hash FROM authorizations WHERE auth_key_id = ? FOR UPDATE`, a.AuthKeyID).Scan(&existingHash)
	switch {
	case err == nil:
		hash = existingHash
		if err := updateAuthorizationTx(ctx, tx, a, hash); err != nil {
			return 0, err
		}
	case errors.Is(err, sql.ErrNoRows):
		inserted := false
		for round := 0; round < 8; round++ {
			_, err := tx.ExecContext(ctx, `
				INSERT INTO authorizations
					(auth_key_id, user_id, hash, layer, device_model, platform, system_version,
					 api_id, app_version, ip, password_pending, ttl_days, created_at, active_at)
				VALUES (?,?,?,?,?,?,?,?,?,?,?,?,NOW(),NOW())`,
				a.AuthKeyID, a.UserID, hash, a.Layer, a.DeviceModel, a.Platform,
				a.SystemVersion, a.APID, a.AppVersion, a.IP, boolInt(a.PasswordPending), a.TTLDays)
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
	default:
		return 0, err
	}

	if _, err := tx.ExecContext(ctx,
		`DELETE FROM revoked_auth_keys WHERE auth_key_id = ?`, a.AuthKeyID); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return hash, nil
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
		boolInt(a.PasswordPending),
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

func (s *Store) DeleteAuthorizationByKey(ctx context.Context, keyHex string) error {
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

func (s *Store) DeleteAuthorizationByHash(ctx context.Context, userID, hash int64) (Authorization, bool, error) {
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
	if err := putAuthKeyTombstone(ctx, tx, a.AuthKeyID, a.UserID); err != nil {
		return Authorization{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return Authorization{}, false, err
	}
	return a, true, nil
}

func (s *Store) DeleteAuthorizationsExcept(ctx context.Context, userID int64, keepKeyHex string) ([]Authorization, error) {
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
		if err := putAuthKeyTombstone(ctx, tx, a.AuthKeyID, a.UserID); err != nil {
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
	rows, err := s.DB.QueryContext(ctx, `
		SELECT `+authorizationColumns+`
		FROM authorizations
		WHERE ttl_days > 0
		  AND active_at < DATE_SUB(NOW(), INTERVAL ttl_days DAY)
		ORDER BY active_at
		LIMIT ?`, limit)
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
			WHERE auth_key_id = ? AND ttl_days > 0
			  AND active_at < DATE_SUB(NOW(), INTERVAL ttl_days DAY)`, a.AuthKeyID)
		if err != nil {
			return nil, err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return nil, err
		}
		if n == 1 {
			if err := putAuthKeyTombstone(ctx, tx, a.AuthKeyID, a.UserID); err != nil {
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
