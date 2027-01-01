package database

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/redis/go-redis/v9"
)

// redis and db config
type Config struct {
	MySQLHost     string
	MySQLPort     int
	MySQLUser     string
	MySQLPassword string
	MySQLDatabase string

	RedisHost     string
	RedisPort     int
	RedisPassword string
	RedisDB       int

	SendCodeCooldown  time.Duration
	MaxSendCodePerIP  int
	MaxSendCodeGlobal int

	// MaxOpenConns / MaxIdleConns size the MySQL pool (defaults 50/16,
	// matching the reference pool ceiling). MinConns are prewarmed at Open.
	MaxOpenConns int
	MaxIdleConns int
}

// store
type Store struct {
	DB    *sql.DB
	Redis *redis.Client

	sendCodeCooldown  time.Duration
	maxSendCodePerIP  int
	maxSendCodeGlobal int

	sendCh        chan *sendBatchTask
	sendDone      chan struct{}
	closeSendOnce sync.Once
}

// open connects
func Open(cfg Config) (*Store, error) {
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=utf8mb4&parseTime=True&loc=Local",
		cfg.MySQLUser, cfg.MySQLPassword, cfg.MySQLHost, cfg.MySQLPort, cfg.MySQLDatabase)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("open mysql: %w", err)
	}
	maxOpen := cfg.MaxOpenConns
	if maxOpen <= 0 {
		maxOpen = 50
	}
	maxIdle := cfg.MaxIdleConns
	if maxIdle <= 0 {
		maxIdle = 16
	}
	if maxIdle > maxOpen {
		maxIdle = maxOpen
	}
	db.SetMaxOpenConns(maxOpen)
	db.SetMaxIdleConns(maxIdle)
	db.SetConnMaxLifetime(30 * time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping mysql: %w", err)
	}
	// Prewarm idle connections so a startup storm does not pay cold-connect
	// tail latency on every first query (reference prewarms MinConns).
	prewarm := 16
	if maxOpen < prewarm {
		prewarm = maxOpen
	}
	if maxIdle < prewarm {
		prewarm = maxIdle
	}
	if prewarm > 0 {
		warm := make([]*sql.Conn, 0, prewarm)
		for i := 0; i < prewarm; i++ {
			c, err := db.Conn(ctx)
			if err != nil {
				break
			}
			warm = append(warm, c)
		}
		for _, c := range warm {
			_ = c.Close()
		}
	}

	rdb := redis.NewClient(&redis.Options{
		Addr:     net.JoinHostPort(cfg.RedisHost, strconv.Itoa(cfg.RedisPort)),
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	})
	if err := rdb.Ping(ctx).Err(); err != nil {
		_ = db.Close()
		_ = rdb.Close()
		return nil, fmt.Errorf("ping redis: %w", err)
	}

	s := &Store{
		DB: db, Redis: rdb,
		sendCodeCooldown:  cfg.SendCodeCooldown,
		maxSendCodePerIP:  cfg.MaxSendCodePerIP,
		maxSendCodeGlobal: cfg.MaxSendCodeGlobal,
	}
	if s.sendCodeCooldown <= 0 {
		s.sendCodeCooldown = 60 * time.Second
	}
	if s.maxSendCodePerIP <= 0 {
		s.maxSendCodePerIP = 7 // 支持新引入的功能 应放宽一些 实际应以生产需求为准
	}
	//maxSendCodeGlobal <= 0
	if err := s.ensureSchema(ctx); err != nil {
		_ = db.Close()
		_ = rdb.Close()
		return nil, fmt.Errorf("schema: %w", err)
	}
	s.startSendBatcher()
	return s, nil
}

// close pool
func (s *Store) Close() error {
	s.stopSendBatcher()
	if s.Redis != nil {
		_ = s.Redis.Close()
	}
	if s.DB != nil {
		return s.DB.Close()
	}
	return nil
}

// 初始表
func (s *Store) ensureSchema(ctx context.Context) error {
	schema := []string{
		`CREATE TABLE IF NOT EXISTS users (
			id BIGINT PRIMARY KEY AUTO_INCREMENT,
			phone VARCHAR(32) NOT NULL UNIQUE,
			username VARCHAR(64) DEFAULT NULL,
			login_email VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin DEFAULT NULL,
			login_email_version BIGINT NOT NULL DEFAULT 0,
			login_email_reset_at BIGINT NOT NULL DEFAULT 0,
			login_email_reset_for BINARY(32) DEFAULT NULL,
			access_hash BIGINT NOT NULL DEFAULT 0,
			UNIQUE KEY uk_username (username),
			UNIQUE KEY uk_login_email (login_email),
			first_name VARCHAR(128) NOT NULL DEFAULT '',
			last_name VARCHAR(128) NOT NULL DEFAULT '',
			bio VARCHAR(140) NOT NULL DEFAULT '',
			lang_pack VARCHAR(32) NOT NULL DEFAULT '',
			lang_code VARCHAR(16) NOT NULL DEFAULT '',
			birthday_day TINYINT UNSIGNED NOT NULL DEFAULT 0,
			birthday_month TINYINT UNSIGNED NOT NULL DEFAULT 0,
			birthday_year SMALLINT UNSIGNED NOT NULL DEFAULT 0,
			profile_photo_id BIGINT NOT NULL DEFAULT 0,
			profile_photo_dc INT NOT NULL DEFAULT 0,
			premium TINYINT NOT NULL DEFAULT 0,
			profile_photo_thumb MEDIUMBLOB DEFAULT NULL,
			last_seen_at BIGINT NOT NULL DEFAULT 0,
			deleted_at BIGINT NOT NULL DEFAULT 0,
			deletion_source VARCHAR(32) NOT NULL DEFAULT '',
			deletion_reason VARCHAR(1024) NOT NULL DEFAULT '',
			created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS basic_groups (
			id BIGINT PRIMARY KEY,
			title VARCHAR(128) NOT NULL,
			about VARCHAR(255) NOT NULL DEFAULT '',
			photo_id BIGINT NOT NULL DEFAULT 0,
			default_banned_rights BIGINT UNSIGNED NOT NULL DEFAULT 0,
			default_rights_until INT NOT NULL DEFAULT 0,
			creator_id BIGINT NOT NULL,
			version INT NOT NULL DEFAULT 1,
			created_at INT NOT NULL,
			no_forwards TINYINT NOT NULL DEFAULT 0,
			ttl_period INT NOT NULL DEFAULT 0,
			pre_history_hidden TINYINT NOT NULL DEFAULT 1,
			active_call_id BIGINT NOT NULL DEFAULT 0,
			active_call_access_hash BIGINT NOT NULL DEFAULT 0,
			call_not_empty TINYINT NOT NULL DEFAULT 0,
			KEY idx_creator (creator_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS basic_group_members (
			chat_id BIGINT NOT NULL,
			user_id BIGINT NOT NULL,
			inviter_id BIGINT NOT NULL,
			role VARCHAR(16) NOT NULL DEFAULT 'member',
			joined_at INT NOT NULL,
			available_min_id BIGINT NOT NULL DEFAULT 0,
			invite_key VARCHAR(96) NOT NULL DEFAULT '',
			rank_title VARCHAR(64) NOT NULL DEFAULT '',
			PRIMARY KEY (chat_id, user_id),
			KEY idx_user (user_id, chat_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS basic_group_id_sequence (
			id TINYINT PRIMARY KEY,
			next_id BIGINT NOT NULL
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS basic_group_invites (
			invite_key VARCHAR(96) PRIMARY KEY,
			chat_id BIGINT NOT NULL,
			creator_id BIGINT NOT NULL,
			created_at INT NOT NULL,
			expire_date INT NOT NULL DEFAULT 0,
			usage_limit INT NOT NULL DEFAULT 0,
			usage_count INT NOT NULL DEFAULT 0,
			title VARCHAR(128) NOT NULL DEFAULT '',
			request_needed TINYINT NOT NULL DEFAULT 0,
			revoked TINYINT NOT NULL DEFAULT 0,
			KEY idx_chat_created (chat_id, created_at)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS basic_group_join_requests (
			chat_id BIGINT NOT NULL,
			user_id BIGINT NOT NULL,
			invite_key VARCHAR(96) NOT NULL,
			date INT NOT NULL,
			about VARCHAR(140) NOT NULL DEFAULT '',
			PRIMARY KEY (chat_id, user_id),
			KEY idx_invite (chat_id, invite_key)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS basic_group_photo_previews (
			user_id BIGINT NOT NULL,
			chat_id BIGINT NOT NULL,
			photo_id BIGINT NOT NULL,
			granted_at INT NOT NULL,
			PRIMARY KEY (user_id, chat_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS basic_group_read_events (
			group_id BIGINT NOT NULL,
			user_id BIGINT NOT NULL,
			max_id BIGINT NOT NULL,
			read_at INT NOT NULL,
			PRIMARY KEY (group_id, user_id, max_id),
			KEY idx_group_read_at (group_id, read_at),
			KEY idx_read_at (read_at)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS auth_keys (
			auth_key_id VARCHAR(32) PRIMARY KEY,
			auth_key BLOB NOT NULL,
			user_id BIGINT DEFAULT NULL,
			key_type INT NOT NULL DEFAULT 1,
			server_salt BIGINT NOT NULL DEFAULT 0,
			expires_in INT NOT NULL DEFAULT 0,
			expires_at BIGINT NOT NULL DEFAULT 0,
			created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			KEY idx_user (user_id),
			KEY idx_expiry (key_type, expires_at)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS temp_key_bindings (
			temp_auth_key_id VARCHAR(32) PRIMARY KEY,
			perm_auth_key_id VARCHAR(32) NOT NULL,
			expires_at BIGINT NOT NULL DEFAULT 0,
			KEY idx_expiry (expires_at),
			KEY idx_perm (perm_auth_key_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS authorizations (
			auth_key_id VARCHAR(32) NOT NULL,
			user_id BIGINT NOT NULL,
			hash BIGINT NOT NULL DEFAULT 0,
			layer INT NOT NULL DEFAULT 0,
			device_model VARCHAR(128) NOT NULL DEFAULT '',
			platform VARCHAR(64) NOT NULL DEFAULT '',
			system_version VARCHAR(64) NOT NULL DEFAULT '',
			api_id INT NOT NULL DEFAULT 0,
			app_version VARCHAR(64) NOT NULL DEFAULT '',
			ip VARCHAR(64) NOT NULL DEFAULT '',
			password_pending TINYINT(1) NOT NULL DEFAULT 0,
			pending_cancelled TINYINT(1) NOT NULL DEFAULT 0,
			encrypted_requests_disabled TINYINT(1) NOT NULL DEFAULT 0,
			call_requests_disabled TINYINT(1) NOT NULL DEFAULT 0,
			unconfirmed TINYINT(1) NOT NULL DEFAULT 0,
			ttl_days INT NOT NULL DEFAULT 0,
			created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			active_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (auth_key_id),
			UNIQUE KEY uk_user_hash (user_id, hash),
			KEY idx_user_active (user_id, active_at),
			KEY idx_ttl (ttl_days, active_at)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS revoked_auth_keys (
			auth_key_id VARCHAR(32) NOT NULL,
			user_id BIGINT NOT NULL DEFAULT 0,
			revoked_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (auth_key_id),
			KEY idx_revoked (revoked_at)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS messages (
			id BIGINT PRIMARY KEY AUTO_INCREMENT,
			from_id BIGINT NOT NULL,
			to_id BIGINT NOT NULL,
			text MEDIUMTEXT NOT NULL,
			date INT NOT NULL,
			silent TINYINT NOT NULL DEFAULT 0,
			random_id BIGINT DEFAULT NULL,
			reply_markup MEDIUMBLOB DEFAULT NULL,
			KEY idx_from (from_id, id),
			KEY idx_to (to_id, id),
			UNIQUE KEY uk_from_random (from_id, random_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS scheduled_messages (
			owner_id BIGINT NOT NULL,
			scheduled_id INT NOT NULL,
			peer_id BIGINT NOT NULL,
			random_id BIGINT NOT NULL DEFAULT 0,
			text MEDIUMTEXT NOT NULL,
			silent TINYINT NOT NULL DEFAULT 0,
			reply_to_id BIGINT NOT NULL DEFAULT 0,
			schedule_date INT NOT NULL DEFAULT 0,
			send_when_online TINYINT NOT NULL DEFAULT 0,
			state VARCHAR(16) NOT NULL DEFAULT 'pending',
			sent_msg_id BIGINT NOT NULL DEFAULT 0,
			lease_until INT NOT NULL DEFAULT 0,
			last_error VARCHAR(255) NOT NULL DEFAULT '',
			created_at INT NOT NULL DEFAULT 0,
			updated_at INT NOT NULL DEFAULT 0,
			PRIMARY KEY (owner_id, scheduled_id),
			KEY idx_due (state, send_when_online, schedule_date),
			KEY idx_online (send_when_online, state, peer_id),
			KEY idx_random (owner_id, random_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS message_pins (
			owner_id BIGINT NOT NULL,
			peer_id BIGINT NOT NULL,
			msg_id BIGINT NOT NULL,
			PRIMARY KEY (owner_id, msg_id),
			KEY idx_owner_peer (owner_id, peer_id, msg_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS user_state (
			user_id BIGINT PRIMARY KEY,
			pts INT NOT NULL DEFAULT 0,
			seq INT NOT NULL DEFAULT 0,
			date INT NOT NULL DEFAULT 0
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS user_privacy (			user_id BIGINT NOT NULL,
			pkey VARCHAR(32) NOT NULL,
			rules JSON NOT NULL,
			updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
			PRIMARY KEY (user_id, pkey)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS files (
			id BIGINT PRIMARY KEY AUTO_INCREMENT,
			owner_id BIGINT NOT NULL,
			client_id BIGINT NOT NULL,
			parts INT NOT NULL DEFAULT 0,
			size BIGINT NOT NULL DEFAULT 0,
			md5 CHAR(32) NOT NULL DEFAULT '',
			path VARCHAR(255) NOT NULL DEFAULT '',
			status TINYINT NOT NULL DEFAULT 0,
			created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			UNIQUE KEY uk_owner_client (owner_id, client_id),
			KEY idx_status_created (status, created_at)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS photos (
			id BIGINT PRIMARY KEY,
			owner_id BIGINT NOT NULL,
			file_id BIGINT NOT NULL,
			access_hash BIGINT NOT NULL,
			file_reference VARBINARY(32) NOT NULL,
			date INT NOT NULL,
			dc_id INT NOT NULL DEFAULT 2,
			width INT NOT NULL DEFAULT 0,
			height INT NOT NULL DEFAULT 0,
			size BIGINT NOT NULL DEFAULT 0,
			sizes JSON DEFAULT NULL,
			thumb MEDIUMBLOB DEFAULT NULL,
			deleted_at DATETIME DEFAULT NULL,
			created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			KEY idx_owner_live (owner_id, deleted_at, id),
			KEY idx_owner_date (owner_id, deleted_at, date, id),
			KEY idx_file (file_id),
			KEY idx_deleted (deleted_at)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS admin_accounts (
			id BIGINT PRIMARY KEY AUTO_INCREMENT,
			username VARCHAR(64) NOT NULL,
			password_hash VARCHAR(255) NOT NULL,
			totp_secret VARCHAR(64) NOT NULL DEFAULT '',
			totp_enabled TINYINT(1) NOT NULL DEFAULT 0,
			role VARCHAR(16) NOT NULL DEFAULT 'admin',
			disabled TINYINT(1) NOT NULL DEFAULT 0,
			permissions TEXT,
			created_at BIGINT NOT NULL DEFAULT 0,
			UNIQUE KEY uk_admin_username (username)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS otp_webhook_settings (
			id TINYINT PRIMARY KEY,
			enabled TINYINT(1) NOT NULL DEFAULT 0,
			endpoint VARCHAR(2048) NOT NULL DEFAULT '',
			signing_secret VARBINARY(512) NOT NULL DEFAULT '',
			timeout_seconds SMALLINT UNSIGNED NOT NULL DEFAULT 5,
			revision BIGINT NOT NULL DEFAULT 0,
			updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`INSERT IGNORE INTO otp_webhook_settings (id) VALUES (1)`,
		`CREATE TABLE IF NOT EXISTS admin_audit_logs (
			id BIGINT PRIMARY KEY AUTO_INCREMENT,
			admin_id BIGINT NOT NULL DEFAULT 0,
			admin_username VARCHAR(64) NOT NULL DEFAULT '',
			action VARCHAR(64) NOT NULL,
			target_user_id BIGINT NOT NULL DEFAULT 0,
			detail TEXT,
			created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			KEY idx_target (target_user_id, id),
			KEY idx_action (action, id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS user_contacts (
			owner_id BIGINT NOT NULL,
			contact_id BIGINT NOT NULL,
			first_name VARCHAR(128) NOT NULL DEFAULT '',
			last_name VARCHAR(128) NOT NULL DEFAULT '',
			note VARCHAR(512) NOT NULL DEFAULT '',
			date INT NOT NULL DEFAULT 0,
			created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
			PRIMARY KEY (owner_id, contact_id),
			KEY idx_contact (contact_id, owner_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS contact_avatars (
			owner_id BIGINT NOT NULL,
			target_id BIGINT NOT NULL,
			photo_id BIGINT NOT NULL DEFAULT 0,
			date INT NOT NULL DEFAULT 0,
			PRIMARY KEY (owner_id, target_id),
			KEY idx_photo (photo_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS birthday_suggestions (
			owner_id BIGINT NOT NULL,
			target_id BIGINT NOT NULL,
			day INT NOT NULL DEFAULT 0,
			month INT NOT NULL DEFAULT 0,
			year INT NOT NULL DEFAULT 0,
			date INT NOT NULL DEFAULT 0,
			PRIMARY KEY (owner_id, target_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS saved_music (
			user_id BIGINT NOT NULL,
			document_id BIGINT NOT NULL,
			sort_order INT NOT NULL DEFAULT 0,
			created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (user_id, document_id),
			KEY idx_saved_music_order (user_id, sort_order)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS user_passwords (
			user_id BIGINT PRIMARY KEY,
			has_password TINYINT(1) NOT NULL DEFAULT 0,
			srp_id BIGINT NOT NULL DEFAULT 0,
			srp_verifier VARBINARY(256) NOT NULL DEFAULT '',
			srp_b VARBINARY(256) NOT NULL DEFAULT '',
			srp_b_secret VARBINARY(256) NOT NULL DEFAULT '',
			current_salt1 VARBINARY(64) NOT NULL DEFAULT '',
			current_salt2 VARBINARY(64) NOT NULL DEFAULT '',
			current_g INT NOT NULL DEFAULT 0,
			current_p VARBINARY(256) NOT NULL DEFAULT '',
			hint VARCHAR(255) NOT NULL DEFAULT '',
			recovery_email VARCHAR(255) NOT NULL DEFAULT '',
			email_confirmed TINYINT(1) NOT NULL DEFAULT 0,
			email_unconfirmed_pattern VARCHAR(255) NOT NULL DEFAULT '',
			pending_reset_date INT NOT NULL DEFAULT 0,
			reset_message_id BIGINT NOT NULL DEFAULT 0,
			enabled_notice_pending TINYINT(1) NOT NULL DEFAULT 0,
			secure_random VARBINARY(256) NOT NULL DEFAULT '',
			password_changed_at BIGINT NOT NULL DEFAULT 0,
			updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS account_deletion_requests (
			id BIGINT PRIMARY KEY AUTO_INCREMENT,
			user_id BIGINT NOT NULL,
			requester_auth_key_id VARCHAR(64) NOT NULL DEFAULT '',
			state VARCHAR(16) NOT NULL DEFAULT 'pending',
			reason VARCHAR(1024) NOT NULL DEFAULT '',
			confirm_hash_digest VARBINARY(32) NOT NULL,
			requested_at BIGINT NOT NULL,
			execute_at BIGINT NOT NULL,
			completed_at BIGINT NOT NULL DEFAULT 0,
			message_id BIGINT NOT NULL DEFAULT 0,
			KEY idx_user_state (user_id, state),
			KEY idx_state_execute (state, execute_at)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
	}
	for _, stmt := range schema {
		if _, err := s.DB.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	if _, err := s.DB.ExecContext(ctx, `INSERT IGNORE INTO basic_group_id_sequence (id, next_id) VALUES (1, -1000000000)`); err != nil {
		return fmt.Errorf("initialize basic group id sequence: %w", err)
	}
	columns := []string{
		`ALTER TABLE auth_keys ADD COLUMN expires_at BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE users ADD COLUMN last_seen_at BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE users ADD COLUMN bio VARCHAR(140) NOT NULL DEFAULT ''`,
		`ALTER TABLE users ADD COLUMN birthday_day TINYINT UNSIGNED NOT NULL DEFAULT 0`,
		`ALTER TABLE users ADD COLUMN birthday_month TINYINT UNSIGNED NOT NULL DEFAULT 0`,
		`ALTER TABLE users ADD COLUMN birthday_year SMALLINT UNSIGNED NOT NULL DEFAULT 0`,
		`ALTER TABLE users ADD COLUMN profile_photo_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE users ADD COLUMN profile_photo_dc INT NOT NULL DEFAULT 0`,
		`ALTER TABLE users ADD COLUMN premium TINYINT NOT NULL DEFAULT 0`,
		`ALTER TABLE basic_groups ADD COLUMN about VARCHAR(255) NOT NULL DEFAULT ''`,
		`ALTER TABLE basic_groups ADD COLUMN photo_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE basic_groups ADD KEY idx_photo (photo_id)`,
		`ALTER TABLE basic_groups ADD COLUMN default_banned_rights BIGINT UNSIGNED NOT NULL DEFAULT 0`,
		`ALTER TABLE basic_groups ADD COLUMN default_rights_until INT NOT NULL DEFAULT 0`,
		`ALTER TABLE basic_groups ADD COLUMN no_forwards TINYINT NOT NULL DEFAULT 0`,
		`ALTER TABLE basic_groups ADD COLUMN pre_history_hidden TINYINT NOT NULL DEFAULT 1`,
		`ALTER TABLE basic_groups ADD COLUMN active_call_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE basic_groups ADD COLUMN active_call_access_hash BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE basic_groups ADD COLUMN call_not_empty TINYINT NOT NULL DEFAULT 0`,
		`ALTER TABLE basic_group_members ADD COLUMN available_min_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE basic_group_members ADD COLUMN invite_key VARCHAR(96) NOT NULL DEFAULT ''`,
		`ALTER TABLE basic_group_members ADD KEY idx_invite_key (chat_id, invite_key, joined_at)`,
		`ALTER TABLE basic_group_members ADD COLUMN rank_title VARCHAR(64) NOT NULL DEFAULT ''`,
		`ALTER TABLE basic_group_invites ADD COLUMN request_needed TINYINT NOT NULL DEFAULT 0`,
		`ALTER TABLE basic_group_read_events ADD KEY idx_read_at (read_at), ALGORITHM=INPLACE, LOCK=NONE`,
		`ALTER TABLE photos ADD COLUMN sizes JSON DEFAULT NULL`,
		`ALTER TABLE photos ADD COLUMN thumb MEDIUMBLOB DEFAULT NULL`,
		`ALTER TABLE photos ADD KEY idx_owner_date (owner_id, deleted_at, date, id)`,
		`ALTER TABLE users ADD COLUMN profile_photo_thumb MEDIUMBLOB DEFAULT NULL`,
		`ALTER TABLE users ADD COLUMN access_hash BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE users ADD UNIQUE KEY uk_username (username)`,
		`ALTER TABLE users ADD COLUMN login_email VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin DEFAULT NULL`,
		`ALTER TABLE users ADD COLUMN login_email_version BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE users ADD COLUMN login_email_reset_at BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE users ADD COLUMN login_email_reset_for BINARY(32) DEFAULT NULL`,
		`ALTER TABLE users ADD UNIQUE KEY uk_login_email (login_email)`,
		`ALTER TABLE messages ADD COLUMN service_action BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD COLUMN action_int INT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD COLUMN action_long BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD COLUMN reply_to_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD COLUMN silent TINYINT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD COLUMN random_id BIGINT DEFAULT NULL`,
		`ALTER TABLE messages ADD UNIQUE KEY uk_from_random (from_id, random_id)`,
		`ALTER TABLE contact_avatars ADD KEY idx_photo (photo_id)`,
		`ALTER TABLE authorizations ADD KEY idx_ttl (ttl_days, active_at)`,
		`ALTER TABLE temp_key_bindings ADD KEY idx_perm (perm_auth_key_id)`,
		`ALTER TABLE messages ADD COLUMN reply_markup MEDIUMBLOB DEFAULT NULL`,
		`ALTER TABLE user_passwords ADD COLUMN reset_message_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE user_passwords ADD COLUMN enabled_notice_pending TINYINT(1) NOT NULL DEFAULT 0`,
		`ALTER TABLE user_passwords ADD COLUMN password_changed_at BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE account_deletion_requests ADD COLUMN message_id BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE authorizations ADD COLUMN pending_cancelled TINYINT(1) NOT NULL DEFAULT 0`,
		`ALTER TABLE users ADD COLUMN deleted_at BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE users ADD COLUMN deletion_source VARCHAR(32) NOT NULL DEFAULT ''`,
		`ALTER TABLE users ADD COLUMN deletion_reason VARCHAR(1024) NOT NULL DEFAULT ''`,
		`ALTER TABLE users MODIFY COLUMN deletion_reason VARCHAR(1024) NOT NULL DEFAULT ''`,
	}
	for _, ddl := range columns {
		if err := s.addColumn(ctx, ddl); err != nil {
			return err
		}
	}
	if err := s.backfillAccessHashes(ctx); err != nil {
		return err
	}
	normalize := []string{
		`UPDATE photos SET dc_id=2 WHERE dc_id<>2`,
		`UPDATE users SET profile_photo_dc=2 WHERE profile_photo_id<>0 AND profile_photo_dc<>2`,
		`ALTER TABLE messages MODIFY COLUMN service_action BIGINT NOT NULL DEFAULT 0`,
	}
	for _, stmt := range normalize {
		if _, err := s.DB.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	if err := s.ensureMediaSchema(ctx); err != nil {
		return err
	}
	// 失败降级为警告 不影响启动
	if err := s.ensureGeoSchema(ctx); err != nil {
		slog.Warn("database: geo/venue tables unavailable, location messages disabled", "err", err)
	}
	if err := s.ensureReplySchema(ctx); err != nil {
		return err
	}
	if err := s.ensureForwardSchema(ctx); err != nil {
		return err
	}
	if err := s.ensureLangSchema(ctx); err != nil {
		return err
	}
	if err := s.ensureUpdatesSchema(ctx); err != nil {
		return err
	}
	if err := s.ensureDialogMetaSchema(ctx); err != nil {
		return err
	}
	if err := s.ensureDialogFiltersSchema(ctx); err != nil {
		return err
	}
	if err := s.ensureHistoryTTLSchema(ctx); err != nil {
		return err
	}
	if err := s.ensureDeveloperAppsSchema(ctx); err != nil {
		return err
	}
	if err := s.ensureCallsSchema(ctx); err != nil {
		return err
	}
	if err := s.ensureGroupCallsSchema(ctx); err != nil {
		return err
	}
	if err := s.ensureAuthDeliveryReportsSchema(ctx); err != nil {
		return err
	}
	if err := s.ensureThemesSchema(ctx); err != nil {
		return err
	}
	if err := s.ensureWallPapersSchema(ctx); err != nil {
		return err
	}
	if err := s.SeedDeveloperApps(ctx); err != nil {
		return err
	}
	if err := s.BackfillEmptyBasicGroupMessages(ctx); err != nil {
		return fmt.Errorf("backfill basic group create messages: %w", err)
	}
	if err := s.BackfillBasicGroupInvites(ctx); err != nil {
		return fmt.Errorf("backfill basic group invite links: %w", err)
	}
	return nil
}

func (s *Store) addColumn(ctx context.Context, ddl string) error {
	if _, err := s.DB.ExecContext(ctx, ddl); err != nil {
		var me *mysql.MySQLError
		if !errors.As(err, &me) || (me.Number != 1060 && me.Number != 1061) {
			return err
		}
	}
	return nil
}

func (s *Store) backfillAccessHashes(ctx context.Context) error {
	rows, err := s.DB.QueryContext(ctx, `SELECT id FROM users WHERE access_hash=0`)
	if err != nil {
		return err
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		ids = append(ids, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, id := range ids {
		h, err := newAccessHash()
		if err != nil {
			return err
		}
		if _, err := s.DB.ExecContext(ctx, `UPDATE users SET access_hash=? WHERE id=?`, h, id); err != nil {
			return err
		}
	}
	return nil
}
