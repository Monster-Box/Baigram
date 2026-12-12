package database

import (
	"context"
	"database/sql"
)

func (s *Store) SetUserLanguage(ctx context.Context, userID int64, langPack, langCode string) error {
	if userID == 0 {
		return nil
	}
	_, err := s.DB.ExecContext(ctx,
		`UPDATE users SET lang_pack=?, lang_code=? WHERE id=?`,
		langPack, langCode, userID)
	return err
}

func (s *Store) UserLanguage(ctx context.Context, userID int64) (string, string, error) {
	var pack, code string
	err := s.DB.QueryRowContext(ctx,
		`SELECT lang_pack, lang_code FROM users WHERE id=?`, userID).Scan(&pack, &code)
	return pack, code, err
}

func (s *Store) SetPeerTranslationsDisabled(ctx context.Context, ownerID, peerID int64, disabled bool) error {
	if ownerID == 0 || peerID == 0 {
		return nil
	}
	_, err := s.DB.ExecContext(ctx,
		`INSERT INTO peer_translations (owner_id, peer_id, disabled) VALUES (?,?,?)
		 ON DUPLICATE KEY UPDATE disabled=VALUES(disabled)`,
		ownerID, peerID, boolInt(disabled))
	return err
}

func (s *Store) PeerTranslationsDisabled(ctx context.Context, ownerID, peerID int64) (bool, error) {
	var v int
	err := s.DB.QueryRowContext(ctx,
		`SELECT disabled FROM peer_translations WHERE owner_id=? AND peer_id=?`,
		ownerID, peerID).Scan(&v)
	if err != nil {
		if err == sql.ErrNoRows {
			return false, nil
		}
		return false, err
	}
	return v != 0, nil
}

func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}
