package database
//database/go
import "context"

func (s *Store) ensureForwardSchema(ctx context.Context) error {
	columns := []string{
		`ALTER TABLE messages ADD COLUMN fwd_from_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD COLUMN fwd_from_name VARCHAR(255) NOT NULL DEFAULT ''`,
		`ALTER TABLE messages ADD COLUMN fwd_date INT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD COLUMN fwd_saved_from_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD COLUMN fwd_saved_from_msg_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD COLUMN fwd_saved_out TINYINT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD COLUMN fwd_source_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD COLUMN fwd_saved_from_uid BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD COLUMN fwd_saved_from_name VARCHAR(255) NOT NULL DEFAULT ''`,
		`ALTER TABLE messages ADD COLUMN fwd_saved_date INT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD COLUMN fwd_source_peer_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD COLUMN fwd_drop_captions TINYINT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD COLUMN fwd_source_group_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD COLUMN fwd_drop_author TINYINT NOT NULL DEFAULT 0`,
		`ALTER TABLE scheduled_messages ADD COLUMN fwd_from_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE scheduled_messages ADD COLUMN fwd_from_name VARCHAR(255) NOT NULL DEFAULT ''`,
		`ALTER TABLE scheduled_messages ADD COLUMN fwd_date INT NOT NULL DEFAULT 0`,
		`ALTER TABLE scheduled_messages ADD COLUMN fwd_saved_from_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE scheduled_messages ADD COLUMN fwd_saved_from_msg_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE scheduled_messages ADD COLUMN fwd_saved_out TINYINT NOT NULL DEFAULT 0`,
		`ALTER TABLE scheduled_messages ADD COLUMN fwd_source_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE scheduled_messages ADD COLUMN fwd_saved_from_uid BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE scheduled_messages ADD COLUMN fwd_saved_from_name VARCHAR(255) NOT NULL DEFAULT ''`,
		`ALTER TABLE scheduled_messages ADD COLUMN fwd_saved_date INT NOT NULL DEFAULT 0`,
		`ALTER TABLE scheduled_messages ADD COLUMN fwd_source_peer_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE scheduled_messages ADD COLUMN fwd_drop_captions TINYINT NOT NULL DEFAULT 0`,
		`ALTER TABLE scheduled_messages ADD COLUMN fwd_source_group_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE scheduled_messages ADD COLUMN fwd_drop_author TINYINT NOT NULL DEFAULT 0`,
	}
	for _, ddl := range columns {
		if err := s.addColumn(ctx, ddl); err != nil {
			return err
		}
	}
	return nil
}
