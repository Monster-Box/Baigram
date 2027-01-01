package database

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/Monster-Box/Baigram/otpdelivery"
)

var ErrOTPWebhookConflict = errors.New("email webhook settings have changed")

const readOTPWebhook = `SELECT enabled, endpoint, signing_secret, timeout_seconds, revision
	FROM otp_webhook_settings WHERE id=1`

func scanOTPWebhook(row *sql.Row) (otpdelivery.WebhookConfig, error) {
	var cfg otpdelivery.WebhookConfig
	err := row.Scan(&cfg.Enabled, &cfg.URL, &cfg.Secret, &cfg.TimeoutSeconds, &cfg.Revision)
	return cfg, err
}

func (s *Store) OTPWebhook(ctx context.Context) (otpdelivery.WebhookConfig, error) {
	return scanOTPWebhook(s.DB.QueryRowContext(ctx, readOTPWebhook))
}

// Update the single route and its audit record together. An empty key means
// keep the current one unless the administrator explicitly requested deletion.
func (s *Store) UpdateOTPWebhook(ctx context.Context, cfg otpdelivery.WebhookConfig, clearSecret bool,
	adminID int64, username string) (otpdelivery.WebhookConfig, error) {
	var zero otpdelivery.WebhookConfig
	if err := cfg.Validate(); err != nil {
		return zero, err
	}
	if clearSecret && cfg.Secret != "" {
		return zero, errors.New("conflicting webhook secret updates")
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `UPDATE otp_webhook_settings
		SET enabled=?, endpoint=?, timeout_seconds=?, signing_secret=IF(?, ?, signing_secret), revision=revision+1
		WHERE id=1 AND revision=?`, cfg.Enabled, cfg.URL, cfg.TimeoutSeconds, clearSecret || cfg.Secret != "", cfg.Secret, cfg.Revision)
	if err != nil {
		return zero, err
	}
	if n, err := res.RowsAffected(); err != nil {
		return zero, err
	} else if n != 1 {
		return zero, ErrOTPWebhookConflict
	}
	current, err := scanOTPWebhook(tx.QueryRowContext(ctx, readOTPWebhook))
	if err != nil {
		return zero, err
	}
	detail := fmt.Sprintf("revision=%d enabled=%t secret_changed=%t", current.Revision, current.Enabled, clearSecret || cfg.Secret != "")
	if _, err := tx.ExecContext(ctx, `INSERT INTO admin_audit_logs (admin_id,admin_username,action,detail)
		VALUES (?,?,'otp_webhook.update',?)`, adminID, username, detail); err != nil {
		return zero, err
	}
	if err := tx.Commit(); err != nil {
		return zero, err
	}
	return current, nil
}
