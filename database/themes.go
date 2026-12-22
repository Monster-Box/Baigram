package database

import (
	"context"
	"database/sql"
	"errors"
)

// InstalledTheme is the account-wide theme selected by a user via account.installTheme.
type InstalledTheme struct {
	ThemeID         int64
	ThemeAccessHash int64
	ThemeSlug       string
	BaseTheme       string
	Format          string
	Dark            bool
}

func (s *Store) ensureThemesSchema(ctx context.Context) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS user_themes (
			owner_id BIGINT PRIMARY KEY,
			theme_id BIGINT NOT NULL DEFAULT 0,
			theme_access_hash BIGINT NOT NULL DEFAULT 0,
			theme_slug VARCHAR(64) NOT NULL DEFAULT '',
			base_theme VARCHAR(32) NOT NULL DEFAULT '',
			format VARCHAR(32) NOT NULL DEFAULT '',
			dark TINYINT NOT NULL DEFAULT 0,
			updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS user_saved_themes (
			owner_id BIGINT NOT NULL,
			theme_id BIGINT NOT NULL,
			theme_slug VARCHAR(64) NOT NULL DEFAULT '',
			updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
			PRIMARY KEY (owner_id, theme_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS chat_themes (
			owner_id BIGINT NOT NULL,
			peer_id BIGINT NOT NULL,
			emoticon VARCHAR(32) NOT NULL DEFAULT '',
			updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
			PRIMARY KEY (owner_id, peer_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
	}
	for _, ddl := range stmts {
		if _, err := s.DB.ExecContext(ctx, ddl); err != nil {
			return err
		}
	}
	return s.ensureCloudThemesSchema(ctx)
}

// SaveInstalledTheme stores the account-wide theme choice of a user.
func (s *Store) SaveInstalledTheme(ctx context.Context, ownerID int64, t InstalledTheme) error {
	if ownerID == 0 {
		return nil
	}
	_, err := s.DB.ExecContext(ctx,
		`INSERT INTO user_themes (owner_id, theme_id, theme_access_hash, theme_slug, base_theme, format, dark)
		 VALUES (?,?,?,?,?,?,?)
		 ON DUPLICATE KEY UPDATE theme_id=VALUES(theme_id), theme_access_hash=VALUES(theme_access_hash),
		   theme_slug=VALUES(theme_slug), base_theme=VALUES(base_theme), format=VALUES(format), dark=VALUES(dark)`,
		ownerID, t.ThemeID, t.ThemeAccessHash, t.ThemeSlug, t.BaseTheme, t.Format, boolInt(t.Dark))
	return err
}

// InstalledTheme returns the account-wide theme choice of a user.
func (s *Store) InstalledTheme(ctx context.Context, ownerID int64) (InstalledTheme, error) {
	var t InstalledTheme
	var dark int
	err := s.DB.QueryRowContext(ctx,
		`SELECT theme_id, theme_access_hash, theme_slug, base_theme, format, dark
		 FROM user_themes WHERE owner_id=?`, ownerID).
		Scan(&t.ThemeID, &t.ThemeAccessHash, &t.ThemeSlug, &t.BaseTheme, &t.Format, &dark)
	if err != nil {
		if err == sql.ErrNoRows {
			return InstalledTheme{}, nil
		}
		return InstalledTheme{}, err
	}
	t.Dark = dark != 0
	return t, nil
}

// SetThemeSaved marks a theme as saved or removes it from saved themes of a user.
func (s *Store) SetThemeSaved(ctx context.Context, ownerID, themeID int64, slug string, saved bool) error {
	if ownerID == 0 || themeID == 0 {
		return nil
	}
	if !saved {
		_, err := s.DB.ExecContext(ctx,
			`DELETE FROM user_saved_themes WHERE owner_id=? AND theme_id=?`, ownerID, themeID)
		return err
	}
	_, err := s.DB.ExecContext(ctx,
		`INSERT INTO user_saved_themes (owner_id, theme_id, theme_slug) VALUES (?,?,?)
		 ON DUPLICATE KEY UPDATE theme_slug=VALUES(theme_slug)`,
		ownerID, themeID, slug)
	return err
}

// ThemeSaved reports whether a user saved a theme.
func (s *Store) ThemeSaved(ctx context.Context, ownerID, themeID int64) (bool, error) {
	var one int
	err := s.DB.QueryRowContext(ctx,
		`SELECT 1 FROM user_saved_themes WHERE owner_id=? AND theme_id=?`, ownerID, themeID).Scan(&one)
	if err != nil {
		if err == sql.ErrNoRows {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// SetChatTheme stores the shared chat theme emoji for a dialog. Both
// directions are written so the theme applies to both participants.
func (s *Store) SetChatTheme(ctx context.Context, ownerID, peerID int64, emoticon string) error {
	if ownerID == 0 || peerID == 0 {
		return nil
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Always upsert the two rows in ascending (owner_id, peer_id) order so
	// concurrent A->B and B->A updates acquire row locks in the same order and
	// cannot deadlock.
	pair := [2][2]int64{{ownerID, peerID}, {peerID, ownerID}}
	if pair[0][0] > pair[1][0] || (pair[0][0] == pair[1][0] && pair[0][1] > pair[1][1]) {
		pair[0], pair[1] = pair[1], pair[0]
	}
	for i := 0; i < 2; i++ {
		if i == 1 && pair[1] == pair[0] {
			break
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO chat_themes (owner_id, peer_id, emoticon) VALUES (?,?,?)
			 ON DUPLICATE KEY UPDATE emoticon=VALUES(emoticon)`,
			pair[i][0], pair[i][1], emoticon); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// ChatTheme returns the per-dialog chat theme emoji chosen by owner for peer.
func (s *Store) ChatTheme(ctx context.Context, ownerID, peerID int64) (string, error) {
	var emoticon string
	err := s.DB.QueryRowContext(ctx,
		`SELECT emoticon FROM chat_themes WHERE owner_id=? AND peer_id=?`, ownerID, peerID).Scan(&emoticon)
	if err != nil {
		if err == sql.ErrNoRows {
			return "", nil
		}
		return "", err
	}
	return emoticon, nil
}

// Cloud theme persistence for account.createTheme/updateTheme/uploadTheme.

// CloudTheme is a user-created custom theme stored on the server.
type CloudTheme struct {
	ID            int64
	CreatorUserID int64
	AccessHash    int64
	Slug          string
	Title         string
	DocumentID    int64
	SettingsJSON  string
	CreatedAt     int
}

var (
	ErrCloudThemeInvalid   = errors.New("cloud theme invalid")
	ErrCloudThemeSlugTaken = errors.New("cloud theme slug taken")
	ErrCloudThemeNotFound  = errors.New("cloud theme not found")
	ErrCloudThemeLimit     = errors.New("cloud theme limit reached")
)

// MaxCloudThemesPerCreator bounds how many custom themes one account may create.
const MaxCloudThemesPerCreator = 100

func (s *Store) ensureCloudThemesSchema(ctx context.Context) error {
	_, err := s.DB.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS cloud_themes (
		id BIGINT NOT NULL PRIMARY KEY,
		creator_user_id BIGINT NOT NULL,
		access_hash BIGINT NOT NULL DEFAULT 0,
		slug VARCHAR(64) NOT NULL,
		title VARCHAR(128) NOT NULL DEFAULT '',
		document_id BIGINT NOT NULL DEFAULT 0,
		settings TEXT NOT NULL,
		created_at INT NOT NULL DEFAULT 0,
		UNIQUE KEY uk_slug (slug),
		KEY idx_creator (creator_user_id, id)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`)
	return err
}

func (s *Store) scanCloudTheme(row *sql.Row) (CloudTheme, bool, error) {
	var t CloudTheme
	err := row.Scan(&t.ID, &t.CreatorUserID, &t.AccessHash, &t.Slug, &t.Title, &t.DocumentID, &t.SettingsJSON, &t.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return CloudTheme{}, false, nil
	}
	if err != nil {
		return CloudTheme{}, false, err
	}
	return t, true, nil
}

const cloudThemeCols = `id, creator_user_id, access_hash, slug, title, document_id, settings, created_at`

// CreateCloudTheme inserts a custom theme. Duplicate slugs (or IDs) map to
// ErrCloudThemeSlugTaken so the caller can retry or report THEME_SLUG_INVALID.
func (s *Store) CreateCloudTheme(ctx context.Context, t CloudTheme) error {
	if t.ID == 0 || t.CreatorUserID == 0 || t.Slug == "" {
		return ErrCloudThemeInvalid
	}
	_, err := s.DB.ExecContext(ctx,
		`INSERT INTO cloud_themes (id, creator_user_id, access_hash, slug, title, document_id, settings, created_at)
		 VALUES (?,?,?,?,?,?,?,?)`,
		t.ID, t.CreatorUserID, t.AccessHash, t.Slug, t.Title, t.DocumentID, t.SettingsJSON, t.CreatedAt)
	if err != nil {
		if isDuplicateKey(err) {
			return ErrCloudThemeSlugTaken
		}
		return err
	}
	return nil
}

// CreateCloudThemeCapped inserts a custom theme while enforcing the per-user
// creation cap under the per-owner lock. It also locks the referenced document
// row so the orphan janitor cannot delete it between validation and commit.
func (s *Store) CreateCloudThemeCapped(ctx context.Context, t CloudTheme, limit int) error {
	if t.ID == 0 || t.CreatorUserID == 0 || t.Slug == "" {
		return ErrCloudThemeInvalid
	}
	return s.runWallPaperTx(ctx, t.CreatorUserID, func(tx *sql.Tx) error {
		if err := lockWallPaperOwner(ctx, tx, t.CreatorUserID); err != nil {
			return err
		}
		var count int
		if err := tx.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM cloud_themes WHERE creator_user_id=?`, t.CreatorUserID).Scan(&count); err != nil {
			return err
		}
		if limit > 0 && count >= limit {
			return ErrCloudThemeLimit
		}
		if t.DocumentID != 0 {
			var one int
			err := tx.QueryRowContext(ctx,
				`SELECT 1 FROM documents WHERE id=? AND deleted_at IS NULL FOR UPDATE`, t.DocumentID).Scan(&one)
			if errors.Is(err, sql.ErrNoRows) {
				return ErrCloudThemeInvalid
			}
			if err != nil {
				return err
			}
		}
		_, err := tx.ExecContext(ctx,
			`INSERT INTO cloud_themes (id, creator_user_id, access_hash, slug, title, document_id, settings, created_at)
			 VALUES (?,?,?,?,?,?,?,?)`,
			t.ID, t.CreatorUserID, t.AccessHash, t.Slug, t.Title, t.DocumentID, t.SettingsJSON, t.CreatedAt)
		return err
	})
}

// GetCloudThemeByID resolves a custom theme by its ID.
func (s *Store) GetCloudThemeByID(ctx context.Context, id int64) (CloudTheme, bool, error) {
	if id == 0 {
		return CloudTheme{}, false, nil
	}
	return s.scanCloudTheme(s.DB.QueryRowContext(ctx,
		`SELECT `+cloudThemeCols+` FROM cloud_themes WHERE id=?`, id))
}

// GetCloudThemeBySlug resolves a custom theme by slug.
func (s *Store) GetCloudThemeBySlug(ctx context.Context, slug string) (CloudTheme, bool, error) {
	if slug == "" {
		return CloudTheme{}, false, nil
	}
	return s.scanCloudTheme(s.DB.QueryRowContext(ctx,
		`SELECT `+cloudThemeCols+` FROM cloud_themes WHERE slug=?`, slug))
}

// UpdateCloudTheme updates the creator's own custom theme.
func (s *Store) UpdateCloudTheme(ctx context.Context, t CloudTheme) error {
	if t.ID == 0 || t.CreatorUserID == 0 || t.Slug == "" {
		return ErrCloudThemeInvalid
	}
	return s.runWallPaperTx(ctx, t.CreatorUserID, func(tx *sql.Tx) error {
		if t.DocumentID != 0 {
			var one int
			err := tx.QueryRowContext(ctx,
				`SELECT 1 FROM documents WHERE id=? AND deleted_at IS NULL FOR UPDATE`, t.DocumentID).Scan(&one)
			if errors.Is(err, sql.ErrNoRows) {
				return ErrCloudThemeInvalid
			}
			if err != nil {
				return err
			}
		}
		res, err := tx.ExecContext(ctx,
			`UPDATE cloud_themes SET slug=?, title=?, document_id=?, settings=? WHERE id=? AND creator_user_id=?`,
			t.Slug, t.Title, t.DocumentID, t.SettingsJSON, t.ID, t.CreatorUserID)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err == nil && n == 0 {
			// MySQL reports 0 affected rows for an unchanged UPDATE, so confirm the
			// row still exists instead of treating a no-op update as not found.
			var one int
			checkErr := tx.QueryRowContext(ctx,
				`SELECT 1 FROM cloud_themes WHERE id=? AND creator_user_id=?`, t.ID, t.CreatorUserID).Scan(&one)
			if errors.Is(checkErr, sql.ErrNoRows) {
				return ErrCloudThemeNotFound
			}
			if checkErr != nil {
				return checkErr
			}
		}
		return nil
	})
}

// ListCloudThemesForUser lists custom themes created, saved or installed by a user.
func (s *Store) ListCloudThemesForUser(ctx context.Context, userID int64) ([]CloudTheme, error) {
	if userID == 0 {
		return nil, nil
	}
	rows, err := s.DB.QueryContext(ctx,
		`SELECT `+cloudThemeCols+` FROM cloud_themes
		 WHERE creator_user_id=?
		    OR id IN (SELECT theme_id FROM user_saved_themes WHERE owner_id=?)
		    OR id=(SELECT theme_id FROM user_themes WHERE owner_id=?)
		 ORDER BY id DESC LIMIT 100`, userID, userID, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []CloudTheme
	for rows.Next() {
		var t CloudTheme
		if err := rows.Scan(&t.ID, &t.CreatorUserID, &t.AccessHash, &t.Slug, &t.Title, &t.DocumentID, &t.SettingsJSON, &t.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// CloudThemeDocumentExists reports whether a document backs any custom theme.
func (s *Store) CloudThemeDocumentExists(ctx context.Context, documentID int64) (bool, error) {
	if documentID == 0 {
		return false, nil
	}
	var one int
	err := s.DB.QueryRowContext(ctx,
		`SELECT 1 FROM cloud_themes WHERE document_id=? LIMIT 1`, documentID).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}
