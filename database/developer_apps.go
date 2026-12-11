package database

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
)

const developerAppsSeedKey = "seed_developer_apps_v1"

var defaultDeveloperApps = []DeveloperApp{
	{
		APIID: 4, APIHash: "014b35b6184100b085b0d0572f9b5103",
		Title: "Android", ShortName: "android", Platform: "android",
		Description: "android info",
	},
	{
		APIID: 17349, APIHash: "344583e45741c457fe1862106095a5eb",//我们构建的时候没有用2040
		//直接用的telegram desktop的默认app信息 这里继承 如果2040已经在下面配置了
		Title: "Desktop", ShortName: "desktop", Platform: "desktop",
		Description: "desktop app",
	},
	{
		APIID: 2040, APIHash: "b18441a1ff607e10a989891a5462e627",
		Title: "tools", ShortName: "gotd", Platform: "tooling",
		Description: "tools api",
	},
	//这里可以加其他的 但是不建议在初始化的时候加
}

type DeveloperApp struct {
	APIID       int32  `json:"api_id"`
	APIHash     string `json:"api_hash"`
	UserID      int64  `json:"user_id"`
	Title       string `json:"title"`
	ShortName   string `json:"short_name"`
	URL         string `json:"url"`
	Platform    string `json:"platform"`
	Description string `json:"description"`
	CreatedAt   int64  `json:"created_at"`
}

const developerAppColumns = `api_id, api_hash, user_id, title, short_name, url, platform, description, created_at`

func scanDeveloperApp(scanner interface{ Scan(...any) error }) (*DeveloperApp, error) {
	var app DeveloperApp
	if err := scanner.Scan(&app.APIID, &app.APIHash, &app.UserID, &app.Title, &app.ShortName,
		&app.URL, &app.Platform, &app.Description, &app.CreatedAt); err != nil {
		return nil, err
	}
	return &app, nil
}

func (s *Store) SeedDeveloperApps(ctx context.Context) error {
	var marker string
	err := s.DB.QueryRowContext(ctx, `SELECT v FROM store_meta WHERE k=?`, developerAppsSeedKey).Scan(&marker)
	if err == nil {
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	now := time.Now().Unix()
	for _, app := range defaultDeveloperApps {
		if _, err := s.DB.ExecContext(ctx,
			`INSERT IGNORE INTO developer_apps (api_id, api_hash, user_id, title, short_name, url, platform, description, created_at)
			 VALUES (?,?,?,?,?,?,?,?,?)`,
			app.APIID, app.APIHash, app.UserID, app.Title, app.ShortName,
			app.URL, app.Platform, app.Description, now); err != nil {
			return err
		}
	}
	_, err = s.DB.ExecContext(ctx,
		`INSERT INTO store_meta (k, v) VALUES (?, '1') ON DUPLICATE KEY UPDATE v=VALUES(v)`,
		developerAppsSeedKey)
	return err
}

func (s *Store) GetDeveloperApp(ctx context.Context, apiID int32) (*DeveloperApp, bool, error) {
	app, err := scanDeveloperApp(s.DB.QueryRowContext(ctx,
		`SELECT `+developerAppColumns+` FROM developer_apps WHERE api_id=?`, apiID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return app, true, nil
}

func (s *Store) ListDeveloperApps(ctx context.Context, q string, page, size int) ([]DeveloperApp, int, error) {
	if page < 1 {
		page = 1
	}
	if size <= 0 || size > 200 {
		size = 20
	}
	where := ""
	args := []any{}
	if q != "" {
		where = ` WHERE CAST(api_id AS CHAR)=? OR CAST(user_id AS CHAR)=? OR title LIKE ? OR short_name LIKE ?`
		args = append(args, q, q, "%"+q+"%", "%"+q+"%")
	}
	var total int
	if err := s.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM developer_apps`+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	pageArgs := append(append([]any{}, args...), size, (page-1)*size)
	rows, err := s.DB.QueryContext(ctx,
		`SELECT `+developerAppColumns+` FROM developer_apps`+where+` ORDER BY created_at DESC, api_id DESC LIMIT ? OFFSET ?`,
		pageArgs...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	out := make([]DeveloperApp, 0, size)
	for rows.Next() {
		app, err := scanDeveloperApp(rows)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, *app)
	}
	return out, total, rows.Err()
}

func (s *Store) SaveDeveloperApp(ctx context.Context, originalID int32, app *DeveloperApp) error {
	if app == nil {
		return fmt.Errorf("save developer app: nil app")
	}
	if app.APIHash != "" && !ValidAPIHash(app.APIHash) {
		return fmt.Errorf("API_HASH_INVALID")
	}
	if originalID != 0 {
		if app.APIID <= 0 {
			return fmt.Errorf("API_ID_INVALID")
		}
		res, err := s.DB.ExecContext(ctx,
			`UPDATE developer_apps SET api_id=?, api_hash=?, user_id=?, title=?, short_name=?, url=?, platform=?, description=?
			 WHERE api_id=?`,
			app.APIID, app.APIHash, app.UserID, app.Title, app.ShortName,
			app.URL, app.Platform, app.Description, originalID)
		if err != nil {
			return err
		}
		if affected, err := res.RowsAffected(); err == nil && affected == 0 {
			if _, found, qerr := s.GetDeveloperApp(ctx, originalID); qerr != nil {
				return qerr
			} else if !found {
				return fmt.Errorf("API_ID_NOT_FOUND")
			}
		}
		return nil
	}
	for attempt := 0; attempt < 10; attempt++ {
		if app.APIID == 0 {
			id, err := newAPIID()
			if err != nil {
				return err
			}
			app.APIID = id
		}
		if app.APIHash == "" {
			hash, err := newAPIHash()
			if err != nil {
				return err
			}
			app.APIHash = hash
		}
		app.CreatedAt = time.Now().Unix()
		_, err := s.DB.ExecContext(ctx,
			`INSERT INTO developer_apps (api_id, api_hash, user_id, title, short_name, url, platform, description, created_at)
			 VALUES (?,?,?,?,?,?,?,?,?)`,
			app.APIID, app.APIHash, app.UserID, app.Title, app.ShortName,
			app.URL, app.Platform, app.Description, app.CreatedAt)
		if err == nil {
			return nil
		}
		if !isDuplicateKeyError(err) {
			return err
		}
		app.APIID = 0
		app.APIHash = ""
	}
	return fmt.Errorf("API_ID_CONFLICT")
}

func (s *Store) DeleteDeveloperApp(ctx context.Context, apiID int32) (bool, error) {
	res, err := s.DB.ExecContext(ctx, `DELETE FROM developer_apps WHERE api_id=?`, apiID)
	if err != nil {
		return false, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return affected > 0, nil
}

func ValidAPIHash(hash string) bool {
	hash = strings.TrimSpace(hash)
	if len(hash) != 32 {
		return false
	}
	_, err := hex.DecodeString(hash)
	return err == nil
}
//新api信息 id
func newAPIID() (int32, error) {
	var buf [4]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return 0, err
	}
	return int32(1_000_000 + binary.LittleEndian.Uint32(buf[:])%90_000_000), nil
}
//新api信息 hash
func newAPIHash() (string, error) {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf[:]), nil
}

func isDuplicateKeyError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "1062")
}
