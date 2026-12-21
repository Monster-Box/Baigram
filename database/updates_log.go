package database

import (
	"context"
	"database/sql"
)

const (
	UpdateKindNewMessage = 1
	UpdateKindEdit       = 2
	UpdateKindDelete     = 3
	UpdateKindReadInbox  = 4
	UpdateKindReadOutbox = 5
)

type UpdateRow struct {
	UserID    int64
	Pts       int64
	Date      int
	Kind      int
	MessageID int64
	PeerID    int64
	Payload   []byte
}

func nextPtsTx(ctx context.Context, tx *sql.Tx, userID int64, date int) (int, error) {
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO user_state (user_id, pts, seq, date) VALUES (?,0,0,0)
		 ON DUPLICATE KEY UPDATE user_id=VALUES(user_id)`, userID); err != nil {
		return 0, err
	}
	var pts int
	if err := tx.QueryRowContext(ctx, `SELECT pts FROM user_state WHERE user_id=? FOR UPDATE`, userID).Scan(&pts); err != nil {
		return 0, err
	}
	pts++
	if _, err := tx.ExecContext(ctx, `UPDATE user_state SET pts=?, date=? WHERE user_id=?`, pts, date, userID); err != nil {
		return 0, err
	}
	return pts, nil
}

func appendUpdateTx(ctx context.Context, tx *sql.Tx, userID int64, pts int, date, kind int, messageID, peerID int64) error {
	return appendUpdateTxPayload(ctx, tx, userID, pts, date, kind, messageID, peerID, nil)
}

//insert update row with payload
func appendUpdateTxPayload(ctx context.Context, tx *sql.Tx, userID int64, pts int, date, kind int, messageID, peerID int64, payload []byte) error {
	_, err := tx.ExecContext(ctx,
		`INSERT IGNORE INTO user_updates (user_id, pts, date, kind, message_id, peer_id, payload) VALUES (?,?,?,?,?,?,?)`,
		userID, pts, date, kind, messageID, peerID, payload)
	return err
}

func (s *Store) UpdatesSince(ctx context.Context, userID, pts int64, limit int) ([]UpdateRow, error) {
	rows, err := s.DB.QueryContext(ctx,
		`SELECT user_id, pts, date, kind, message_id, peer_id, payload FROM user_updates
		 WHERE user_id=? AND pts>? ORDER BY pts LIMIT ?`, userID, pts, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []UpdateRow
	for rows.Next() {
		var u UpdateRow
		if err := rows.Scan(&u.UserID, &u.Pts, &u.Date, &u.Kind, &u.MessageID, &u.PeerID, &u.Payload); err != nil {
			return nil, err
		}
		out = append(out, u)
	}
	return out, rows.Err()
}
