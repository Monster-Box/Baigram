package database

import "context"

func (s *Store) ensureGroupCallsSchema(ctx context.Context) error {
	schema := []string{
		`CREATE TABLE IF NOT EXISTS group_calls (
			call_id BIGINT PRIMARY KEY,
			access_hash BIGINT NOT NULL,
			chat_id BIGINT NOT NULL,
			creator_user_id BIGINT NOT NULL,
			state VARCHAR(16) NOT NULL DEFAULT 'active',
			title VARCHAR(255) NOT NULL DEFAULT '',
			join_muted TINYINT NOT NULL DEFAULT 0,
			messages_enabled TINYINT NOT NULL DEFAULT 1,
			send_paid_messages_stars BIGINT NOT NULL DEFAULT 0,
			rtmp_stream TINYINT NOT NULL DEFAULT 0,
			schedule_date INT NOT NULL DEFAULT 0,
			version INT NOT NULL DEFAULT 1,
			participants_count INT NOT NULL DEFAULT 0,
			created_at INT NOT NULL DEFAULT 0,
			discarded_at INT NOT NULL DEFAULT 0,
			duration INT NOT NULL DEFAULT 0,
			started_msg_id BIGINT NOT NULL DEFAULT 0,
			record_start_date INT NOT NULL DEFAULT 0,
			record_video_active TINYINT NOT NULL DEFAULT 0,
			kind VARCHAR(16) NOT NULL DEFAULT 'group',
			invite_slug VARCHAR(128) NOT NULL DEFAULT '',
			invite_link VARCHAR(512) NOT NULL DEFAULT '',
			random_id BIGINT NOT NULL DEFAULT 0,
			migrated_from_phone_call_id BIGINT NOT NULL DEFAULT 0,
			KEY idx_chat_state (chat_id, state),
			KEY idx_invite_slug (invite_slug),
			KEY idx_conf_random (creator_user_id, random_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS group_call_participants (
			call_id BIGINT NOT NULL,
			user_id BIGINT NOT NULL,
			join_as_chat_id BIGINT NOT NULL DEFAULT 0,
			ssrc BIGINT NOT NULL DEFAULT 0,
			join_date INT NOT NULL DEFAULT 0,
			active_date INT NOT NULL DEFAULT 0,
			muted TINYINT NOT NULL DEFAULT 0,
			muted_by_admin TINYINT NOT NULL DEFAULT 0,
			volume_by_admin INT NOT NULL DEFAULT 0,
			raise_hand_rating BIGINT NOT NULL DEFAULT 0,
			video_json MEDIUMTEXT NULL,
			presentation_json MEDIUMTEXT NULL,
			public_key MEDIUMBLOB NULL,
			join_block MEDIUMBLOB NULL,
			left_call TINYINT NOT NULL DEFAULT 0,
			last_check_date INT NOT NULL DEFAULT 0,
			PRIMARY KEY (call_id, user_id),
			KEY idx_active (call_id, left_call),
			KEY idx_sweep (call_id, last_check_date)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS group_call_participant_overrides (
			call_id BIGINT NOT NULL,
			setter_user_id BIGINT NOT NULL,
			target_user_id BIGINT NOT NULL,
			muted_by_you TINYINT NOT NULL DEFAULT 0,
			volume INT NOT NULL DEFAULT 0,
			PRIMARY KEY (call_id, setter_user_id, target_user_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS group_call_rtmp_keys (
			chat_id BIGINT PRIMARY KEY,
			stream_key VARCHAR(128) NOT NULL DEFAULT '',
			updated_at INT NOT NULL DEFAULT 0
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS group_call_schedule_subscribers (
			call_id BIGINT NOT NULL,
			user_id BIGINT NOT NULL,
			PRIMARY KEY (call_id, user_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS group_call_default_join_as (
			user_id BIGINT NOT NULL,
			chat_id BIGINT NOT NULL,
			peer_type VARCHAR(16) NOT NULL DEFAULT '',
			peer_id BIGINT NOT NULL DEFAULT 0,
			PRIMARY KEY (user_id, chat_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS group_call_invites (
			call_id BIGINT NOT NULL,
			inviter_user_id BIGINT NOT NULL,
			invitee_user_id BIGINT NOT NULL,
			message_id BIGINT NOT NULL,
			status VARCHAR(16) NOT NULL DEFAULT 'pending',
			video TINYINT NOT NULL DEFAULT 0,
			created_at INT NOT NULL DEFAULT 0,
			updated_at INT NOT NULL DEFAULT 0,
			PRIMARY KEY (call_id, invitee_user_id, message_id),
			UNIQUE KEY uk_invite_msg (invitee_user_id, message_id),
			KEY idx_call_invitee (call_id, invitee_user_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS group_call_chain_blocks (
			call_id BIGINT NOT NULL,
			sub_chain_id INT NOT NULL DEFAULT 0,
			block_offset INT NOT NULL,
			author_user_id BIGINT NOT NULL DEFAULT 0,
			block MEDIUMBLOB NOT NULL,
			created_at INT NOT NULL DEFAULT 0,
			PRIMARY KEY (call_id, sub_chain_id, block_offset)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS group_call_messages (
			id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
			call_id BIGINT NOT NULL,
			sender_user_id BIGINT NOT NULL DEFAULT 0,
			from_chat_id BIGINT NOT NULL DEFAULT 0,
			from_admin TINYINT NOT NULL DEFAULT 0,
			date INT NOT NULL DEFAULT 0,
			message_text MEDIUMTEXT NOT NULL,
			entities MEDIUMBLOB NULL,
			random_id BIGINT NOT NULL DEFAULT 0,
			paid_stars BIGINT NOT NULL DEFAULT 0,
			deleted TINYINT NOT NULL DEFAULT 0,
			KEY idx_call (call_id, deleted, id),
			KEY idx_random (call_id, sender_user_id, random_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
	}
	for _, stmt := range schema {
		if _, err := s.DB.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	alters := []string{
		`ALTER TABLE group_calls ADD COLUMN kind VARCHAR(16) NOT NULL DEFAULT 'group'`,
		`ALTER TABLE group_calls ADD COLUMN invite_slug VARCHAR(128) NOT NULL DEFAULT ''`,
		`ALTER TABLE group_calls ADD COLUMN invite_link VARCHAR(512) NOT NULL DEFAULT ''`,
		`ALTER TABLE group_calls ADD COLUMN random_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE group_calls ADD COLUMN migrated_from_phone_call_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE group_calls ADD KEY idx_invite_slug (invite_slug)`,
		`ALTER TABLE group_calls ADD KEY idx_conf_random (creator_user_id, random_id)`,
		`ALTER TABLE group_call_participants ADD COLUMN public_key MEDIUMBLOB NULL`,
		`ALTER TABLE group_call_participants ADD COLUMN join_block MEDIUMBLOB NULL`,
		`ALTER TABLE group_calls ADD COLUMN messages_enabled TINYINT NOT NULL DEFAULT 1`,
		`ALTER TABLE group_calls ADD COLUMN send_paid_messages_stars BIGINT NOT NULL DEFAULT 0`,
	}
	for _, stmt := range alters {
		if err := s.addColumn(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}
