package database

import "context"

func (s *Store) ensureMediaSchema(ctx context.Context) error {
	tables := []string{
		`CREATE TABLE IF NOT EXISTS documents (
			id BIGINT PRIMARY KEY,
			owner_id BIGINT NOT NULL,
			access_hash BIGINT NOT NULL,
			file_reference VARBINARY(32) NOT NULL,
			date INT NOT NULL,
			dc_id INT NOT NULL DEFAULT 2,
			mime_type VARCHAR(128) NOT NULL DEFAULT '',
			size BIGINT NOT NULL DEFAULT 0,
			attributes JSON DEFAULT NULL,
			thumbs JSON DEFAULT NULL,
			deleted_at DATETIME DEFAULT NULL,
			created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			KEY idx_owner (owner_id, deleted_at, id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS file_blobs (
			location_key VARCHAR(128) PRIMARY KEY,
			backend VARCHAR(16) NOT NULL,
			object_key VARCHAR(255) NOT NULL,
			size BIGINT NOT NULL,
			sha256 VARBINARY(32) DEFAULT NULL,
			mime_type VARCHAR(128) NOT NULL DEFAULT '',
			created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS upload_parts (
			owner_id BIGINT NOT NULL,
			file_id BIGINT NOT NULL,
			part INT NOT NULL,
			size INT NOT NULL,
			sha256 VARBINARY(32) DEFAULT NULL,
			created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (owner_id, file_id, part),
			KEY idx_created (created_at)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS web_preview_cache (
			url_hash CHAR(64) PRIMARY KEY,
			url TEXT NOT NULL,
			title TEXT NOT NULL,
			description TEXT NOT NULL,
			site_name VARCHAR(255) NOT NULL DEFAULT '',
			image MEDIUMBLOB DEFAULT NULL,
			image_width INT NOT NULL DEFAULT 0,
			image_height INT NOT NULL DEFAULT 0,
			photo_id BIGINT NOT NULL DEFAULT 0,
			state VARCHAR(16) NOT NULL DEFAULT 'done',
			refreshed_at BIGINT NOT NULL DEFAULT 0,
			content_hash INT NOT NULL DEFAULT 0,
			page_type VARCHAR(64) NOT NULL DEFAULT '',
			author VARCHAR(255) NOT NULL DEFAULT '',
			display_url VARCHAR(512) NOT NULL DEFAULT '',
			expires_at BIGINT NOT NULL,
			KEY idx_web_preview_expiry (expires_at)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS web_preview_photos (
			photo_id BIGINT PRIMARY KEY,
			created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS upload_receipts (
			owner_id BIGINT NOT NULL,
			file_id BIGINT NOT NULL,
			kind VARCHAR(16) NOT NULL,
			intent_hash VARBINARY(32) NOT NULL,
			media_id BIGINT NOT NULL,
			created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (owner_id, file_id, kind),
			KEY idx_intent (intent_hash)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS album_group_reservations (
			owner_id BIGINT NOT NULL,
			peer_id BIGINT NOT NULL,
			random_id BIGINT NOT NULL,
			intent_hash VARBINARY(32) NOT NULL,
			grouped_id BIGINT NOT NULL,
			created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (owner_id, peer_id, random_id),
			KEY idx_created (created_at),
			KEY idx_grouped (grouped_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS contact_cards (
			id BIGINT PRIMARY KEY,
			owner_id BIGINT NOT NULL,
			user_id BIGINT NOT NULL DEFAULT 0,
			phone VARCHAR(32) NOT NULL DEFAULT '',
			first_name VARCHAR(128) NOT NULL DEFAULT '',
			last_name VARCHAR(128) NOT NULL DEFAULT '',
			vcard VARCHAR(2048) NOT NULL DEFAULT '',
			created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			KEY idx_owner (owner_id, id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS dice_media (
			id BIGINT PRIMARY KEY,
			data BLOB NOT NULL,
			created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
	}
	for _, stmt := range tables {
		if _, err := s.DB.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	columns := []string{
		`ALTER TABLE web_preview_cache ADD COLUMN photo_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE web_preview_cache ADD COLUMN state VARCHAR(16) NOT NULL DEFAULT 'done'`,
		`ALTER TABLE web_preview_cache ADD COLUMN refreshed_at BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE web_preview_cache ADD COLUMN content_hash INT NOT NULL DEFAULT 0`,
		`ALTER TABLE web_preview_cache ADD COLUMN page_type VARCHAR(64) NOT NULL DEFAULT ''`,
		`ALTER TABLE web_preview_cache ADD COLUMN author VARCHAR(255) NOT NULL DEFAULT ''`,
		`ALTER TABLE web_preview_cache ADD COLUMN display_url VARCHAR(512) NOT NULL DEFAULT ''`,
		`ALTER TABLE messages ADD COLUMN media_kind VARCHAR(16) NOT NULL DEFAULT ''`,
		`ALTER TABLE messages ADD COLUMN media_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD COLUMN media_flags INT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD COLUMN grouped_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD COLUMN entities MEDIUMBLOB DEFAULT NULL`,
		`ALTER TABLE messages ADD COLUMN edit_date INT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD COLUMN read_outbox_at INT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD KEY idx_grouped (grouped_id)`,
		`ALTER TABLE messages ADD KEY idx_media (media_kind, media_id)`,
		`ALTER TABLE scheduled_messages ADD COLUMN media_kind VARCHAR(16) NOT NULL DEFAULT ''`,
		`ALTER TABLE scheduled_messages ADD COLUMN media_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE scheduled_messages ADD COLUMN media_flags INT NOT NULL DEFAULT 0`,
		`ALTER TABLE scheduled_messages ADD COLUMN grouped_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE scheduled_messages ADD COLUMN entities MEDIUMBLOB DEFAULT NULL`,
		`ALTER TABLE scheduled_messages ADD KEY idx_media (media_kind, media_id)`,
	}
	for _, ddl := range columns {
		if err := s.addColumn(ctx, ddl); err != nil {
			return err
		}
	}
	return nil
}
