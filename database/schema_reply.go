package database

import "context"

func (s *Store) ensureReplySchema(ctx context.Context) error {
	columns := []string{
		`ALTER TABLE messages ADD COLUMN reply_peer_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD COLUMN reply_story_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD COLUMN quote_text MEDIUMTEXT DEFAULT NULL`,
		`ALTER TABLE messages ADD COLUMN quote_entities MEDIUMBLOB DEFAULT NULL`,
		`ALTER TABLE messages ADD COLUMN quote_offset INT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD COLUMN reply_external MEDIUMBLOB DEFAULT NULL`,
		`ALTER TABLE messages ADD COLUMN reply_media_kind VARCHAR(16) NOT NULL DEFAULT ''`,
		`ALTER TABLE messages ADD COLUMN reply_media_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD COLUMN reply_media_flags INT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD KEY idx_reply_media (reply_media_kind, reply_media_id)`,
		`ALTER TABLE scheduled_messages ADD COLUMN reply_peer_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE scheduled_messages ADD COLUMN reply_story_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE scheduled_messages ADD COLUMN quote_text MEDIUMTEXT DEFAULT NULL`,
		`ALTER TABLE scheduled_messages ADD COLUMN quote_entities MEDIUMBLOB DEFAULT NULL`,
		`ALTER TABLE scheduled_messages ADD COLUMN quote_offset INT NOT NULL DEFAULT 0`,
		`ALTER TABLE scheduled_messages ADD COLUMN reply_external MEDIUMBLOB DEFAULT NULL`,
		`ALTER TABLE scheduled_messages ADD COLUMN reply_media_kind VARCHAR(16) NOT NULL DEFAULT ''`,
		`ALTER TABLE scheduled_messages ADD COLUMN reply_media_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE scheduled_messages ADD COLUMN reply_media_flags INT NOT NULL DEFAULT 0`,
		`ALTER TABLE scheduled_messages ADD KEY idx_reply_media (reply_media_kind, reply_media_id)`,
	}
	for _, ddl := range columns {
		if err := s.addColumn(ctx, ddl); err != nil {
			return err
		}
	}
	return nil
}
