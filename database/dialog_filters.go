package database

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

// archive related flags
type GlobalPrivacySettings struct {
	ArchiveAndMuteNewNoncontactPeers bool
	KeepArchivedUnmuted              bool
	KeepArchivedFolders              bool
	HideReadMarks                    bool
	NewNoncontactPeersRequirePremium bool
	DisplayGiftsButton               bool
	NoncontactPeersPaidStars         int64
	// raw bitmask
	DisallowedGifts uint8
}

// per user folder cap
const MaxDialogFilters = 100

// folder cap reached
var ErrTooManyDialogFilters = errors.New("database: too many dialog filters")

// stored folder
type DialogFilterRow struct {
	ID    int
	Order int
	Title string
	Raw   []byte
}

func (s *Store) ensureDialogFiltersSchema(ctx context.Context) error {
	tables := []string{
		`CREATE TABLE IF NOT EXISTS user_dialog_filters (
			owner_id BIGINT NOT NULL,
			filter_id INT NOT NULL,
			ord INT NOT NULL DEFAULT 0,
			title VARCHAR(255) NOT NULL DEFAULT '',
			data MEDIUMBLOB NOT NULL,
			updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
			PRIMARY KEY (owner_id, filter_id),
			KEY idx_filter_order (owner_id, ord)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS user_global_privacy (
			user_id BIGINT PRIMARY KEY,
			archive_and_mute_new_noncontact_peers TINYINT NOT NULL DEFAULT 0,
			keep_archived_unmuted TINYINT NOT NULL DEFAULT 0,
			keep_archived_folders TINYINT NOT NULL DEFAULT 0,
			hide_read_marks TINYINT NOT NULL DEFAULT 0,
			new_noncontact_peers_require_premium TINYINT NOT NULL DEFAULT 0,
			display_gifts_button TINYINT NOT NULL DEFAULT 0,
			noncontact_peers_paid_stars BIGINT NOT NULL DEFAULT 0,
			disallowed_gifts INT NOT NULL DEFAULT 0,
			updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS user_dialog_settings (
			user_id BIGINT PRIMARY KEY,
			archive_pinned TINYINT NOT NULL DEFAULT 1,
			updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
	}
	for _, stmt := range tables {
		if _, err := s.DB.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	// columns added later
	if err := s.addColumn(ctx, `ALTER TABLE user_global_privacy ADD COLUMN noncontact_peers_paid_stars BIGINT NOT NULL DEFAULT 0`); err != nil {
		return err
	}
	if err := s.addColumn(ctx, `ALTER TABLE user_global_privacy ADD COLUMN disallowed_gifts INT NOT NULL DEFAULT 0`); err != nil {
		return err
	}
	if err := s.addColumn(ctx, `ALTER TABLE user_dialog_settings ADD COLUMN tags_enabled TINYINT NOT NULL DEFAULT 0`); err != nil {
		return err
	}
	if _, err := s.DB.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		name VARCHAR(64) PRIMARY KEY,
		applied_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`); err != nil {
		return err
	}
	//default keep_archived_unmuted off
	if err := s.runMigration(ctx, "global_privacy_default_keep_archived_unmuted_off",
		`ALTER TABLE user_global_privacy ALTER COLUMN keep_archived_unmuted SET DEFAULT 0`); err != nil {
		return err
	}
	//drop old folder and reorder journal
	if err := s.runMigration(ctx, "drop_legacy_folder_pin_journal_rows",
		`DELETE FROM user_updates WHERE kind IN (7,8) AND payload IS NULL`); err != nil {
		return err
	}
	//drop old archive pin journal
	if err := s.runMigration(ctx, "drop_legacy_archive_pin_journal_rows",
		`DELETE FROM user_updates WHERE kind = 9 AND peer_id <> 0`); err != nil {
		return err
	}
	return nil
}

// one shot migration
func (s *Store) runMigration(ctx context.Context, name, stmt string) error {
	var one int
	err := s.DB.QueryRowContext(ctx, `SELECT 1 FROM schema_migrations WHERE name=?`, name).Scan(&one)
	if err == nil {
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if stmt != "" {
		if _, err := s.DB.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	_, err = s.DB.ExecContext(ctx, `INSERT IGNORE INTO schema_migrations (name) VALUES (?)`, name)
	return err
}

// user folders by order
func (s *Store) ListDialogFilters(ctx context.Context, ownerID int64) ([]DialogFilterRow, error) {
	rows, err := s.DB.QueryContext(ctx,
		`SELECT filter_id, ord, title, data FROM user_dialog_filters WHERE owner_id=? ORDER BY ord, filter_id`, ownerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []DialogFilterRow
	for rows.Next() {
		var r DialogFilterRow
		if err := rows.Scan(&r.ID, &r.Order, &r.Title, &r.Raw); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// one stored folder
func (s *Store) GetDialogFilter(ctx context.Context, ownerID int64, id int) (DialogFilterRow, bool, error) {
	var r DialogFilterRow
	err := s.DB.QueryRowContext(ctx,
		`SELECT filter_id, ord, title, data FROM user_dialog_filters WHERE owner_id=? AND filter_id=?`, ownerID, id).
		Scan(&r.ID, &r.Order, &r.Title, &r.Raw)
	if errors.Is(err, sql.ErrNoRows) {
		return r, false, nil
	}
	if err != nil {
		return r, false, err
	}
	return r, true, nil
}

// folder tags flag
func (s *Store) GetDialogFilterTagsEnabled(ctx context.Context, userID int64) (bool, error) {
	var v int
	err := s.DB.QueryRowContext(ctx, `SELECT tags_enabled FROM user_dialog_settings WHERE user_id=?`, userID).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return v != 0, nil
}

// store folder tags flag
func (s *Store) SetDialogFilterTagsEnabled(ctx context.Context, userID int64, enabled bool) error {
	bit := 0
	if enabled {
		bit = 1
	}
	_, err := s.DB.ExecContext(ctx,
		`INSERT INTO user_dialog_settings (user_id, tags_enabled) VALUES (?,?)
		 ON DUPLICATE KEY UPDATE tags_enabled=VALUES(tags_enabled)`, userID, bit)
	return err
}

// user owns folder
func (s *Store) DialogFilterExists(ctx context.Context, ownerID int64, id int) (bool, error) {
	var one int
	err := s.DB.QueryRowContext(ctx,
		`SELECT 1 FROM user_dialog_filters WHERE owner_id=? AND filter_id=?`, ownerID, id).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// insert or update folder
func (s *Store) SaveDialogFilter(ctx context.Context, ownerID int64, id int, title string, raw []byte) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var exists int
	err = tx.QueryRowContext(ctx,
		`SELECT 1 FROM user_dialog_filters WHERE owner_id=? AND filter_id=? FOR UPDATE`, ownerID, id).Scan(&exists)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		// lock owner row for cap
		var locked int64
		if err := tx.QueryRowContext(ctx, `SELECT id FROM users WHERE id=? FOR UPDATE`, ownerID).Scan(&locked); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		var count int
		if err := tx.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM user_dialog_filters WHERE owner_id=?`, ownerID).Scan(&count); err != nil {
			return err
		}
		if count >= MaxDialogFilters {
			return ErrTooManyDialogFilters
		}
		var nextOrd int
		if err := tx.QueryRowContext(ctx,
			`SELECT COALESCE(MAX(ord),-1)+1 FROM user_dialog_filters WHERE owner_id=?`, ownerID).Scan(&nextOrd); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO user_dialog_filters (owner_id, filter_id, ord, title, data) VALUES (?,?,?,?,?)`,
			ownerID, id, nextOrd, title, raw); err != nil {
			return err
		}
	case err != nil:
		return err
	default:
		if _, err := tx.ExecContext(ctx,
			`UPDATE user_dialog_filters SET title=?, data=? WHERE owner_id=? AND filter_id=?`,
			title, raw, ownerID, id); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// remove folder
func (s *Store) DeleteDialogFilter(ctx context.Context, ownerID int64, id int) error {
	_, err := s.DB.ExecContext(ctx,
		`DELETE FROM user_dialog_filters WHERE owner_id=? AND filter_id=?`, ownerID, id)
	return err
}

// ReorderDialogFilters normalize folder order
func (s *Store) ReorderDialogFilters(ctx context.Context, ownerID int64, order []int) ([]int, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	rows, err := tx.QueryContext(ctx,
		`SELECT filter_id FROM user_dialog_filters WHERE owner_id=? ORDER BY ord, filter_id FOR UPDATE`, ownerID)
	if err != nil {
		return nil, err
	}
	var existing []int
	owned := make(map[int]bool)
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		existing = append(existing, id)
		owned[id] = true
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	final := make([]int, 0, len(existing))
	placed := make(map[int]bool, len(existing))
	for _, id := range order {
		if !owned[id] || placed[id] {
			continue
		}
		placed[id] = true
		final = append(final, id)
	}
	for _, id := range existing {
		if !placed[id] {
			placed[id] = true
			final = append(final, id)
		}
	}
	for i, id := range final {
		if _, err := tx.ExecContext(ctx,
			`UPDATE user_dialog_filters SET ord=? WHERE owner_id=? AND filter_id=?`, i, ownerID, id); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return final, nil
}

// archive row pin state default true
func (s *Store) GetArchivePinned(ctx context.Context, userID int64) (bool, error) {
	var v int
	err := s.DB.QueryRowContext(ctx,
		`SELECT archive_pinned FROM user_dialog_settings WHERE user_id=?`, userID).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return true, nil
	}
	if err != nil {
		return true, err
	}
	return v != 0, nil
}

// change archive row pin state
func (s *Store) SetArchivePinned(ctx context.Context, userID int64, pinned bool, date int) (bool, error) {
	bit := 0
	if pinned {
		bit = 1
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()
	// no row means pinned
	cur := 1
	err = tx.QueryRowContext(ctx,
		`SELECT archive_pinned FROM user_dialog_settings WHERE user_id=? FOR UPDATE`, userID).Scan(&cur)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	if (cur != 0) == pinned {
		if err := tx.Commit(); err != nil {
			return false, err
		}
		return false, nil
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO user_dialog_settings (user_id, archive_pinned) VALUES (?,?)
		 ON DUPLICATE KEY UPDATE archive_pinned=VALUES(archive_pinned)`, userID, bit); err != nil {
		return false, err
	}
	pts, err := nextPtsTx(ctx, tx, userID, date)
	if err != nil {
		return false, err
	}
	// message_id folder and pin bits
	if err := appendUpdateTxPayload(ctx, tx, userID, pts, date, UpdateKindArchivePin, int64(FolderArchive)<<1|int64(bit), 0, nil); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

// global privacy flags
func (s *Store) GetGlobalPrivacySettings(ctx context.Context, userID int64) (GlobalPrivacySettings, error) {
	var g GlobalPrivacySettings
	var a, b, c, d, e, f int
	err := s.DB.QueryRowContext(ctx,
		`SELECT archive_and_mute_new_noncontact_peers, keep_archived_unmuted, keep_archived_folders,
		        hide_read_marks, new_noncontact_peers_require_premium, display_gifts_button,
		        noncontact_peers_paid_stars, disallowed_gifts
		 FROM user_global_privacy WHERE user_id=?`, userID).
		Scan(&a, &b, &c, &d, &e, &f, &g.NoncontactPeersPaidStars, &g.DisallowedGifts)
	if errors.Is(err, sql.ErrNoRows) {
		return GlobalPrivacySettings{}, nil
	}
	if err != nil {
		return g, err
	}
	g.ArchiveAndMuteNewNoncontactPeers = a != 0
	g.KeepArchivedUnmuted = b != 0
	g.KeepArchivedFolders = c != 0
	g.HideReadMarks = d != 0
	g.NewNoncontactPeersRequirePremium = e != 0
	g.DisplayGiftsButton = f != 0
	return g, nil
}

// save global privacy flags
func (s *Store) SetGlobalPrivacySettings(ctx context.Context, userID int64, g GlobalPrivacySettings) error {
	bit := func(v bool) int {
		if v {
			return 1
		}
		return 0
	}
	if g.NoncontactPeersPaidStars < 0 {
		g.NoncontactPeersPaidStars = 0
	}
	_, err := s.DB.ExecContext(ctx,
		`INSERT INTO user_global_privacy (user_id, archive_and_mute_new_noncontact_peers, keep_archived_unmuted,
		        keep_archived_folders, hide_read_marks, new_noncontact_peers_require_premium, display_gifts_button,
		        noncontact_peers_paid_stars, disallowed_gifts)
		 VALUES (?,?,?,?,?,?,?,?,?)
		 ON DUPLICATE KEY UPDATE
		   archive_and_mute_new_noncontact_peers=VALUES(archive_and_mute_new_noncontact_peers),
		   keep_archived_unmuted=VALUES(keep_archived_unmuted),
		   keep_archived_folders=VALUES(keep_archived_folders),
		   hide_read_marks=VALUES(hide_read_marks),
		   new_noncontact_peers_require_premium=VALUES(new_noncontact_peers_require_premium),
		   display_gifts_button=VALUES(display_gifts_button),
		   noncontact_peers_paid_stars=VALUES(noncontact_peers_paid_stars),
		   disallowed_gifts=VALUES(disallowed_gifts)`,
		userID, bit(g.ArchiveAndMuteNewNoncontactPeers), bit(g.KeepArchivedUnmuted),
		bit(g.KeepArchivedFolders), bit(g.HideReadMarks), bit(g.NewNoncontactPeersRequirePremium),
		bit(g.DisplayGiftsButton), g.NoncontactPeersPaidStars, int(g.DisallowedGifts))
	return err
}

// journal folder save or delete
func (s *Store) RecordDialogFilterUpdate(ctx context.Context, userID int64, filterID int, raw []byte, date int) (int, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()
	pts, err := nextPtsTx(ctx, tx, userID, date)
	if err != nil {
		return 0, err
	}
	if err := appendUpdateTxPayload(ctx, tx, userID, pts, date, UpdateKindDialogFilter, int64(filterID), 0, raw); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return pts, nil
}

// journal folder list reload
func (s *Store) RecordDialogFiltersReload(ctx context.Context, userID int64, date int) (int, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()
	pts, err := nextPtsTx(ctx, tx, userID, date)
	if err != nil {
		return 0, err
	}
	if err := appendUpdateTxPayload(ctx, tx, userID, pts, date, UpdateKindDialogFiltersReload, 0, 0, nil); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return pts, nil
}

// journal folder reorder
func (s *Store) RecordDialogFilterOrder(ctx context.Context, userID int64, order []int, date int) (int, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()
	pts, err := nextPtsTx(ctx, tx, userID, date)
	if err != nil {
		return 0, err
	}
	payload, err := json.Marshal(order)
	if err != nil {
		return 0, err
	}
	if err := appendUpdateTxPayload(ctx, tx, userID, pts, date, UpdateKindDialogFilterOrder, 0, 0, payload); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return pts, nil
}
