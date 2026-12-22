package database

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/go-sql-driver/mysql"
)

const (
	// MaxSavedWallPapers bounds the per-account saved/installed wallpaper list.
	MaxSavedWallPapers = 100
	// MaxCustomWallPapersPerCreator bounds uploaded wallpapers per account.
	MaxCustomWallPapersPerCreator = 100
)

// ErrWallPaperInvalid reports an invalid or over-limit wallpaper reference.
var ErrWallPaperInvalid = errors.New("wallpaper invalid")

// ErrWallPaperDuplicate reports a duplicate-key race on write; callers may
// retry with fresh identifiers.
var ErrWallPaperDuplicate = fmt.Errorf("%w: duplicate", ErrWallPaperInvalid)

// ErrWallPaperBusy reports a transaction that kept failing with retryable
// deadlock/lock-timeout errors; handlers expose it as a server-side INTERNAL.
var ErrWallPaperBusy = errors.New("wallpaper transaction busy")

// SavedWallPaper is one entry of a user's saved wallpaper list.
type SavedWallPaper struct {
	Kind         string
	WallpaperID  int64
	AccessHash   int64
	Slug         string
	SettingsJSON string
	Installed    bool
}

// CustomWallPaper is a wallpaper uploaded by a user.
type CustomWallPaper struct {
	ID            int64
	CreatorUserID int64
	AccessHash    int64
	Slug          string
	DocumentID    int64
	ForChat       bool
	SettingsJSON  string
	CreatedAt     int
}

// ChatWallPaper is the wallpaper a user uses in a private chat with a peer.
type ChatWallPaper struct {
	WallpaperJSON     string
	PrevWallpaperJSON string
	Overridden        bool
}

func (s *Store) ensureWallPapersSchema(ctx context.Context) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS user_saved_wallpapers (
			owner_id BIGINT NOT NULL,
			ref_kind VARCHAR(16) NOT NULL,
			wallpaper_id BIGINT NOT NULL,
			access_hash BIGINT NOT NULL DEFAULT 0,
			slug VARCHAR(128) NOT NULL DEFAULT '',
			settings TEXT NOT NULL,
			installed TINYINT NOT NULL DEFAULT 0,
			sort_order BIGINT NOT NULL DEFAULT 0,
			updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
			PRIMARY KEY (owner_id, ref_kind, wallpaper_id),
			KEY idx_owner_order (owner_id, sort_order)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS custom_wallpapers (
			id BIGINT PRIMARY KEY,
			creator_user_id BIGINT NOT NULL,
			access_hash BIGINT NOT NULL DEFAULT 0,
			slug VARCHAR(128) NOT NULL,
			document_id BIGINT NOT NULL,
			for_chat TINYINT NOT NULL DEFAULT 0,
			settings TEXT NOT NULL,
			created_at INT NOT NULL DEFAULT 0,
			UNIQUE KEY uk_slug (slug),
			KEY idx_creator (creator_user_id, id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS chat_wallpapers (
			owner_id BIGINT NOT NULL,
			peer_id BIGINT NOT NULL,
			wallpaper TEXT NOT NULL,
			prev_wallpaper TEXT NOT NULL,
			overridden TINYINT NOT NULL DEFAULT 0,
			updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
			PRIMARY KEY (owner_id, peer_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		// Per-owner lock row serializes saved-list and custom-wallpaper quota
		// checks so concurrent requests cannot exceed the limits.
		`CREATE TABLE IF NOT EXISTS wallpaper_locks (
			owner_id BIGINT NOT NULL PRIMARY KEY
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
	}
	for _, ddl := range stmts {
		if _, err := s.DB.ExecContext(ctx, ddl); err != nil {
			return err
		}
	}
	return nil
}

func isRetryableMySQLErr(err error) bool {
	var me *mysql.MySQLError
	return errors.As(err, &me) && (me.Number == 1213 || me.Number == 1205)
}

func (s *Store) runWallPaperTx(ctx context.Context, ownerID int64, fn func(*sql.Tx) error) error {
	// Ensure the per-owner lock row exists before opening the transaction:
	// doing it inside the tx would need a second pooled connection and can
	// starve the pool when many requests run concurrently.
	if ownerID != 0 {
		if _, err := s.DB.ExecContext(ctx,
			`INSERT IGNORE INTO wallpaper_locks (owner_id) VALUES (?)`, ownerID); err != nil {
			return err
		}
	}
	var lastErr error
	for attempt := 0; attempt < 4; attempt++ {
		err := func() error {
			tx, txErr := s.DB.BeginTx(ctx, nil)
			if txErr != nil {
				return txErr
			}
			defer tx.Rollback()
			if txErr := fn(tx); txErr != nil {
				return txErr
			}
			return tx.Commit()
		}()
		if err == nil {
			return nil
		}
		if isDuplicateKey(err) {
			return ErrWallPaperDuplicate
		}
		if !isRetryableMySQLErr(err) {
			return err
		}
		lastErr = err
	}
	return fmt.Errorf("%w: %v", ErrWallPaperBusy, lastErr)
}

func lockWallPaperOwner(ctx context.Context, tx *sql.Tx, ownerID int64) error {
	var locked int64
	return tx.QueryRowContext(ctx,
		`SELECT owner_id FROM wallpaper_locks WHERE owner_id=? FOR UPDATE`, ownerID).Scan(&locked)
}

func sameSavedWallPaperRef(a, b SavedWallPaper) bool {
	if a.Kind == b.Kind && a.WallpaperID != 0 && a.WallpaperID == b.WallpaperID {
		if a.Kind == "custom" && a.AccessHash != 0 && b.AccessHash != 0 && a.AccessHash != b.AccessHash {
			return false
		}
		return true
	}
	if a.Slug != "" && b.Slug != "" && a.Slug == b.Slug {
		return true
	}
	if (a.Kind == "nofile" || b.Kind == "nofile") && a.WallpaperID != 0 && a.WallpaperID == b.WallpaperID {
		return true
	}
	return false
}

type savedWallPaperRow struct {
	SavedWallPaper
	sortOrder int64
}

func lockSavedWallPaperRows(ctx context.Context, tx *sql.Tx, ownerID int64) ([]savedWallPaperRow, error) {
	rows, err := tx.QueryContext(ctx,
		`SELECT ref_kind, wallpaper_id, access_hash, slug, settings, installed, sort_order
		 FROM user_saved_wallpapers WHERE owner_id=?
		 ORDER BY sort_order DESC, wallpaper_id DESC FOR UPDATE`, ownerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []savedWallPaperRow
	for rows.Next() {
		var row savedWallPaperRow
		var installed int
		if err := rows.Scan(&row.Kind, &row.WallpaperID, &row.AccessHash, &row.Slug, &row.SettingsJSON, &installed, &row.sortOrder); err != nil {
			return nil, err
		}
		row.Installed = installed != 0
		out = append(out, row)
	}
	return out, rows.Err()
}

// SaveWallPaper adds or updates a saved wallpaper of a user.
func (s *Store) SaveWallPaper(ctx context.Context, ownerID int64, item SavedWallPaper) error {
	if ownerID == 0 || item.WallpaperID == 0 || item.Kind == "" {
		return ErrWallPaperInvalid
	}
	return s.runWallPaperTx(ctx, ownerID, func(tx *sql.Tx) error {
		if err := lockWallPaperOwner(ctx, tx, ownerID); err != nil {
			return err
		}
		rows, err := lockSavedWallPaperRows(ctx, tx, ownerID)
		if err != nil {
			return err
		}
		var matches []savedWallPaperRow
		var maxOrder int64
		installed := false
		for _, row := range rows {
			if row.sortOrder > maxOrder {
				maxOrder = row.sortOrder
			}
			if sameSavedWallPaperRef(row.SavedWallPaper, item) {
				if len(matches) == 0 {
					maxOrder = row.sortOrder
				}
				if row.Installed {
					installed = true
				}
				matches = append(matches, row)
			}
		}
		if len(matches) == 0 && len(rows) >= MaxSavedWallPapers {
			return ErrWallPaperInvalid
		}
		order := maxOrder
		if len(matches) == 0 {
			order = maxOrder + 1
		}
		for _, m := range matches {
			if _, err := tx.ExecContext(ctx,
				`DELETE FROM user_saved_wallpapers WHERE owner_id=? AND ref_kind=? AND wallpaper_id=?`,
				ownerID, m.Kind, m.WallpaperID); err != nil {
				return err
			}
		}
		_, err = tx.ExecContext(ctx,
			`INSERT INTO user_saved_wallpapers (owner_id, ref_kind, wallpaper_id, access_hash, slug, settings, installed, sort_order)
			 VALUES (?,?,?,?,?,?,?,?)`,
			ownerID, item.Kind, item.WallpaperID, item.AccessHash, item.Slug, item.SettingsJSON, boolInt(installed), order)
		return err
	})
}

// InstallWallPaper marks a wallpaper as the account's installed wallpaper and
// keeps it in the saved list.
func (s *Store) InstallWallPaper(ctx context.Context, ownerID int64, item SavedWallPaper) error {
	if ownerID == 0 || item.WallpaperID == 0 || item.Kind == "" {
		return ErrWallPaperInvalid
	}
	return s.runWallPaperTx(ctx, ownerID, func(tx *sql.Tx) error {
		if err := lockWallPaperOwner(ctx, tx, ownerID); err != nil {
			return err
		}
		rows, err := lockSavedWallPaperRows(ctx, tx, ownerID)
		if err != nil {
			return err
		}
		var matches []savedWallPaperRow
		var maxOrder int64
		for _, row := range rows {
			if row.sortOrder > maxOrder {
				maxOrder = row.sortOrder
			}
			if sameSavedWallPaperRef(row.SavedWallPaper, item) {
				if len(matches) == 0 {
					maxOrder = row.sortOrder
				}
				matches = append(matches, row)
			}
		}
		if len(matches) == 0 && len(rows) >= MaxSavedWallPapers {
			return ErrWallPaperInvalid
		}
		order := maxOrder
		if len(matches) == 0 {
			order = maxOrder + 1
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE user_saved_wallpapers SET installed=0 WHERE owner_id=? AND installed<>0`, ownerID); err != nil {
			return err
		}
		for _, m := range matches {
			if _, err := tx.ExecContext(ctx,
				`DELETE FROM user_saved_wallpapers WHERE owner_id=? AND ref_kind=? AND wallpaper_id=?`,
				ownerID, m.Kind, m.WallpaperID); err != nil {
				return err
			}
		}
		_, err = tx.ExecContext(ctx,
			`INSERT INTO user_saved_wallpapers (owner_id, ref_kind, wallpaper_id, access_hash, slug, settings, installed, sort_order)
			 VALUES (?,?,?,?,?,?,1,?)`,
			ownerID, item.Kind, item.WallpaperID, item.AccessHash, item.Slug, item.SettingsJSON, order)
		return err
	})
}

// UnsaveWallPaper removes a wallpaper from the saved list of a user.
func (s *Store) UnsaveWallPaper(ctx context.Context, ownerID int64, kind string, wallpaperID int64) error {
	if ownerID == 0 || wallpaperID == 0 || kind == "" {
		return nil
	}
	return s.runWallPaperTx(ctx, ownerID, func(tx *sql.Tx) error {
		if err := lockWallPaperOwner(ctx, tx, ownerID); err != nil {
			return err
		}
		rows, err := lockSavedWallPaperRows(ctx, tx, ownerID)
		if err != nil {
			return err
		}
		target := SavedWallPaper{Kind: kind, WallpaperID: wallpaperID}
		for _, row := range rows {
			if !sameSavedWallPaperRef(row.SavedWallPaper, target) {
				continue
			}
			if _, err := tx.ExecContext(ctx,
				`DELETE FROM user_saved_wallpapers WHERE owner_id=? AND ref_kind=? AND wallpaper_id=?`,
				ownerID, row.Kind, row.WallpaperID); err != nil {
				return err
			}
		}
		return nil
	})
}

// ResetWallPapers clears the saved wallpaper list of a user.
func (s *Store) ResetWallPapers(ctx context.Context, ownerID int64) error {
	if ownerID == 0 {
		return nil
	}
	return s.runWallPaperTx(ctx, ownerID, func(tx *sql.Tx) error {
		if err := lockWallPaperOwner(ctx, tx, ownerID); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `DELETE FROM user_saved_wallpapers WHERE owner_id=?`, ownerID)
		return err
	})
}

// ListSavedWallPapers returns the saved wallpapers of a user, newest first.
func (s *Store) ListSavedWallPapers(ctx context.Context, ownerID int64) ([]SavedWallPaper, error) {
	if ownerID == 0 {
		return nil, nil
	}
	rows, err := s.DB.QueryContext(ctx,
		`SELECT ref_kind, wallpaper_id, access_hash, slug, settings, installed
		 FROM user_saved_wallpapers WHERE owner_id=?
		 ORDER BY sort_order DESC, wallpaper_id DESC LIMIT ?`, ownerID, MaxSavedWallPapers)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SavedWallPaper
	for rows.Next() {
		var item SavedWallPaper
		var installed int
		if err := rows.Scan(&item.Kind, &item.WallpaperID, &item.AccessHash, &item.Slug, &item.SettingsJSON, &installed); err != nil {
			return nil, err
		}
		item.Installed = installed != 0
		out = append(out, item)
	}
	return out, rows.Err()
}

// SavedWallPaper returns one saved wallpaper entry if present. Matching is
// cross-kind for no-file refs (an InputWallPaperNoFile carries only an ID).
func (s *Store) SavedWallPaper(ctx context.Context, ownerID int64, kind string, wallpaperID int64) (SavedWallPaper, bool, error) {
	if ownerID == 0 || wallpaperID == 0 || kind == "" {
		return SavedWallPaper{}, false, nil
	}
	items, err := s.ListSavedWallPapers(ctx, ownerID)
	if err != nil {
		return SavedWallPaper{}, false, err
	}
	target := SavedWallPaper{Kind: kind, WallpaperID: wallpaperID}
	for _, item := range items {
		if sameSavedWallPaperRef(item, target) {
			return item, true, nil
		}
	}
	return SavedWallPaper{}, false, nil
}

// CreateCustomWallPaper stores a user-uploaded wallpaper.
func (s *Store) CreateCustomWallPaper(ctx context.Context, c CustomWallPaper) error {
	if c.ID == 0 || c.CreatorUserID == 0 || c.DocumentID == 0 || c.Slug == "" {
		return ErrWallPaperInvalid
	}
	return s.runWallPaperTx(ctx, c.CreatorUserID, func(tx *sql.Tx) error {
		if err := lockWallPaperOwner(ctx, tx, c.CreatorUserID); err != nil {
			return err
		}
		var owned int
		if err := tx.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM custom_wallpapers WHERE creator_user_id=?`, c.CreatorUserID).Scan(&owned); err != nil {
			return err
		}
		if owned >= MaxCustomWallPapersPerCreator {
			return ErrWallPaperInvalid
		}
		_, err := tx.ExecContext(ctx,
			`INSERT INTO custom_wallpapers (id, creator_user_id, access_hash, slug, document_id, for_chat, settings, created_at)
			 VALUES (?,?,?,?,?,?,?,?)`,
			c.ID, c.CreatorUserID, c.AccessHash, c.Slug, c.DocumentID, boolInt(c.ForChat), c.SettingsJSON, c.CreatedAt)
		return err
	})
}

func isDuplicateKey(err error) bool {
	var me *mysql.MySQLError
	return errors.As(err, &me) && me.Number == 1062
}

func (s *Store) scanCustomWallPaper(row *sql.Row) (CustomWallPaper, bool, error) {
	var c CustomWallPaper
	var forChat int
	err := row.Scan(&c.ID, &c.CreatorUserID, &c.AccessHash, &c.Slug, &c.DocumentID, &forChat, &c.SettingsJSON, &c.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return CustomWallPaper{}, false, nil
	}
	if err != nil {
		return CustomWallPaper{}, false, err
	}
	c.ForChat = forChat != 0
	return c, true, nil
}

// GetCustomWallPaper resolves an uploaded wallpaper by id and access hash.
func (s *Store) GetCustomWallPaper(ctx context.Context, id, accessHash int64) (CustomWallPaper, bool, error) {
	if id == 0 || accessHash == 0 {
		return CustomWallPaper{}, false, nil
	}
	return s.scanCustomWallPaper(s.DB.QueryRowContext(ctx,
		`SELECT id, creator_user_id, access_hash, slug, document_id, for_chat, settings, created_at
		 FROM custom_wallpapers WHERE id=? AND access_hash=?`, id, accessHash))
}

// GetCustomWallPaperBySlug resolves an uploaded wallpaper by slug.
func (s *Store) GetCustomWallPaperBySlug(ctx context.Context, slug string) (CustomWallPaper, bool, error) {
	if slug == "" {
		return CustomWallPaper{}, false, nil
	}
	return s.scanCustomWallPaper(s.DB.QueryRowContext(ctx,
		`SELECT id, creator_user_id, access_hash, slug, document_id, for_chat, settings, created_at
		 FROM custom_wallpapers WHERE slug=?`, slug))
}

// ListCustomWallPapersByCreator lists wallpapers uploaded by a user.
func (s *Store) ListCustomWallPapersByCreator(ctx context.Context, creatorID int64) ([]CustomWallPaper, error) {
	if creatorID == 0 {
		return nil, nil
	}
	rows, err := s.DB.QueryContext(ctx,
		`SELECT id, creator_user_id, access_hash, slug, document_id, for_chat, settings, created_at
		 FROM custom_wallpapers WHERE creator_user_id=? ORDER BY id DESC LIMIT ?`, creatorID, MaxCustomWallPapersPerCreator)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []CustomWallPaper
	for rows.Next() {
		var c CustomWallPaper
		var forChat int
		if err := rows.Scan(&c.ID, &c.CreatorUserID, &c.AccessHash, &c.Slug, &c.DocumentID, &forChat, &c.SettingsJSON, &c.CreatedAt); err != nil {
			return nil, err
		}
		c.ForChat = forChat != 0
		out = append(out, c)
	}
	return out, rows.Err()
}

// CustomWallPaperDocumentExists reports whether a document backs any custom wallpaper.
func (s *Store) CustomWallPaperDocumentExists(ctx context.Context, documentID int64) (bool, error) {
	if documentID == 0 {
		return false, nil
	}
	var one int
	err := s.DB.QueryRowContext(ctx,
		`SELECT 1 FROM custom_wallpapers WHERE document_id=? LIMIT 1`, documentID).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// WallPaperInUse reports whether a default (catalog) wallpaper is still
// referenced by saved lists, chat wallpapers or wallpaper service messages.
func (s *Store) WallPaperInUse(ctx context.Context, id int64) (bool, error) {
	return s.WallPaperReferenced(ctx, id, "")
}

// WallPaperReferenced reports whether a default wallpaper is referenced by
// saved lists, chat wallpapers, wallpaper service messages or the settings of
// a cloud theme (by ID or by slug). Admins must not delete a wallpaper while
// clients or cloud themes can still resolve it.
func (s *Store) WallPaperReferenced(ctx context.Context, id int64, slug string) (bool, error) {
	return s.WallPaperReferencedKind(ctx, id, slug, false)
}

// WallPaperReferencedKind is WallPaperReferenced with knowledge of whether the
// manifest entry is a no-file wallpaper. ID patterns are kind/type-scoped so an
// arbitrary InputWallPaperNoFile gradient ID cannot block deletion of an
// unrelated catalog wallpaper that shares the numeric ID.
func (s *Store) WallPaperReferencedKind(ctx context.Context, id int64, slug string, noFile bool) (bool, error) {
	if s == nil || s.DB == nil || id == 0 {
		return false, nil
	}
	kindName := "catalog"
	wpType := "wallPaper"
	if noFile {
		kindName = "nofile"
		wpType = "wallPaperNoFile"
	}
	var one int
	savedQuery := `SELECT 1 FROM user_saved_wallpapers WHERE wallpaper_id=? AND ref_kind='catalog' LIMIT 1`
	if noFile {
		savedQuery = `SELECT 1 FROM user_saved_wallpapers WHERE wallpaper_id=? AND ref_kind IN ('catalog','nofile') LIMIT 1`
	}
	err := s.DB.QueryRowContext(ctx, savedQuery, id).Scan(&one)
	if err == nil {
		return true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	idText := strconv.FormatInt(id, 10)
	chatPatterns := []any{
		`%"kind":"` + kindName + `","id":` + idText + `,%`,
		`%"kind":"` + kindName + `","id":` + idText + `}`,
	}
	err = s.DB.QueryRowContext(ctx,
		`SELECT 1 FROM chat_wallpapers WHERE wallpaper LIKE ? OR wallpaper LIKE ? OR prev_wallpaper LIKE ? OR prev_wallpaper LIKE ? LIMIT 1`,
		chatPatterns[0], chatPatterns[1], chatPatterns[0], chatPatterns[1]).Scan(&one)
	if err == nil {
		return true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	err = s.DB.QueryRowContext(ctx,
		`SELECT 1 FROM messages WHERE service_action<>0 AND (text LIKE ? OR text LIKE ?) LIMIT 1`,
		chatPatterns[0], chatPatterns[1]).Scan(&one)
	if err == nil {
		return true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	// Cloud theme settings may embed the wallpaper by ID (kind-scoped type) or
	// by slug.
	themePattern := `%"id":` + idText + `,"type":"` + wpType + `"%`
	themeArgs := []any{themePattern}
	themeQuery := `SELECT 1 FROM cloud_themes WHERE settings LIKE ?`
	if slug = strings.TrimSpace(slug); slug != "" {
		themeQuery += ` OR settings LIKE ?`
		themeArgs = append(themeArgs, `%"slug":"`+escapeLike(slug)+`"%`)
	}
	themeQuery += ` LIMIT 1`
	err = s.DB.QueryRowContext(ctx, themeQuery, themeArgs...).Scan(&one)
	if err == nil {
		return true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	return false, nil
}

// GetChatWallPaper returns the wallpaper a user uses with a peer.
func (s *Store) GetChatWallPaper(ctx context.Context, ownerID, peerID int64) (ChatWallPaper, bool, error) {
	if ownerID == 0 || peerID == 0 {
		return ChatWallPaper{}, false, nil
	}
	var c ChatWallPaper
	var overridden int
	err := s.DB.QueryRowContext(ctx,
		`SELECT wallpaper, prev_wallpaper, overridden FROM chat_wallpapers WHERE owner_id=? AND peer_id=?`,
		ownerID, peerID).Scan(&c.WallpaperJSON, &c.PrevWallpaperJSON, &overridden)
	if errors.Is(err, sql.ErrNoRows) {
		return ChatWallPaper{}, false, nil
	}
	if err != nil {
		return ChatWallPaper{}, false, err
	}
	c.Overridden = overridden != 0
	return c, true, nil
}

// SetChatWallPaper stores a wallpaper chosen by owner for the chat with peer.
func (s *Store) SetChatWallPaper(ctx context.Context, ownerID, peerID int64, wallpaperJSON string) error {
	if ownerID == 0 || peerID == 0 {
		return nil
	}
	_, err := s.DB.ExecContext(ctx,
		`INSERT INTO chat_wallpapers (owner_id, peer_id, wallpaper, prev_wallpaper, overridden)
		 VALUES (?,?,?,'',0)
		 ON DUPLICATE KEY UPDATE wallpaper=VALUES(wallpaper), prev_wallpaper='', overridden=0`,
		ownerID, peerID, wallpaperJSON)
	return err
}

// SetChatWallPaperForced stores a wallpaper forced on owner by peer using the
// premium for_both flag, remembering the previous wallpaper for revert.
func (s *Store) SetChatWallPaperForced(ctx context.Context, ownerID, peerID int64, wallpaperJSON string) error {
	if ownerID == 0 || peerID == 0 {
		return nil
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var current string
	var overridden int
	err = tx.QueryRowContext(ctx,
		`SELECT wallpaper, overridden FROM chat_wallpapers WHERE owner_id=? AND peer_id=? FOR UPDATE`,
		ownerID, peerID).Scan(&current, &overridden)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	prev := current
	if errors.Is(err, sql.ErrNoRows) {
		prev = ""
	} else if overridden != 0 {
		// Keep the wallpaper from before the first forced override so revert
		// restores the user's own choice.
		var oldPrev string
		if err := tx.QueryRowContext(ctx,
			`SELECT prev_wallpaper FROM chat_wallpapers WHERE owner_id=? AND peer_id=?`,
			ownerID, peerID).Scan(&oldPrev); err != nil {
			return err
		}
		prev = oldPrev
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO chat_wallpapers (owner_id, peer_id, wallpaper, prev_wallpaper, overridden)
		 VALUES (?,?,?,?,1)
		 ON DUPLICATE KEY UPDATE wallpaper=VALUES(wallpaper), prev_wallpaper=VALUES(prev_wallpaper), overridden=1`,
		ownerID, peerID, wallpaperJSON, prev); err != nil {
		return err
	}
	return tx.Commit()
}

// RevertChatWallPaper restores the wallpaper owner had before peer forced one
// on them with the for_both flag.
func (s *Store) RevertChatWallPaper(ctx context.Context, ownerID, peerID int64) error {
	if ownerID == 0 || peerID == 0 {
		return nil
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var prev string
	var overridden int
	err = tx.QueryRowContext(ctx,
		`SELECT prev_wallpaper, overridden FROM chat_wallpapers WHERE owner_id=? AND peer_id=? FOR UPDATE`,
		ownerID, peerID).Scan(&prev, &overridden)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	// Revert only undoes a forced for_both override; a user's own wallpaper
	// choice must not be removed by a stray revert request.
	if overridden == 0 {
		return nil
	}
	if prev == "" {
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM chat_wallpapers WHERE owner_id=? AND peer_id=?`, ownerID, peerID); err != nil {
			return err
		}
	} else {
		if _, err := tx.ExecContext(ctx,
			`UPDATE chat_wallpapers SET wallpaper=?, prev_wallpaper='', overridden=0 WHERE owner_id=? AND peer_id=?`,
			prev, ownerID, peerID); err != nil {
			return err
		}
	}
	return tx.Commit()
}
