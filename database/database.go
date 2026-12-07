package database

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/redis/go-redis/v9"
)

//redis and db config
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
}

//store
type Store struct {
	DB    *sql.DB
	Redis *redis.Client

	sendCodeCooldown  time.Duration
	maxSendCodePerIP  int
	maxSendCodeGlobal int
}

//open connects
func Open(cfg Config) (*Store, error) {
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=utf8mb4&parseTime=True&loc=Local",
		cfg.MySQLUser, cfg.MySQLPassword, cfg.MySQLHost, cfg.MySQLPort, cfg.MySQLDatabase)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("open mysql: %w", err)
	}
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(4)
	db.SetConnMaxLifetime(30 * time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping mysql: %w", err)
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
		s.maxSendCodePerIP = 3
	}
	//maxSendCodeGlobal <= 0
	if err := s.ensureSchema(ctx); err != nil {
		_ = db.Close()
		_ = rdb.Close()
		return nil, fmt.Errorf("schema: %w", err)
	}
	return s, nil
}

//close pool
func (s *Store) Close() error {
	if s.Redis != nil {
		_ = s.Redis.Close()
	}
	if s.DB != nil {
		return s.DB.Close()
	}
	return nil
}

//初始表
func (s *Store) ensureSchema(ctx context.Context) error {
	schema := []string{
		`CREATE TABLE IF NOT EXISTS users (
			id BIGINT PRIMARY KEY AUTO_INCREMENT,
			phone VARCHAR(32) NOT NULL UNIQUE,
			username VARCHAR(64) DEFAULT NULL,
			first_name VARCHAR(128) NOT NULL DEFAULT '',
			last_name VARCHAR(128) NOT NULL DEFAULT '',
			bio VARCHAR(140) NOT NULL DEFAULT '',
			birthday_day TINYINT UNSIGNED NOT NULL DEFAULT 0,
			birthday_month TINYINT UNSIGNED NOT NULL DEFAULT 0,
			birthday_year SMALLINT UNSIGNED NOT NULL DEFAULT 0,
			created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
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
			KEY idx_expiry (expires_at)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
	}
	for _, stmt := range schema {
		if _, err := s.DB.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	columns := []string{
		`ALTER TABLE auth_keys ADD COLUMN expires_at BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE users ADD COLUMN bio VARCHAR(140) NOT NULL DEFAULT ''`,
		`ALTER TABLE users ADD COLUMN birthday_day TINYINT UNSIGNED NOT NULL DEFAULT 0`,
		`ALTER TABLE users ADD COLUMN birthday_month TINYINT UNSIGNED NOT NULL DEFAULT 0`,
		`ALTER TABLE users ADD COLUMN birthday_year SMALLINT UNSIGNED NOT NULL DEFAULT 0`,
	}
	for _, ddl := range columns {
		if err := s.addColumn(ctx, ddl); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) addColumn(ctx context.Context, ddl string) error {
	if _, err := s.DB.ExecContext(ctx, ddl); err != nil {
		var me *mysql.MySQLError
		if !errors.As(err, &me) || me.Number != 1060 {
			return err
		}
	}
	return nil
}
