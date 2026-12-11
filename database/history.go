package database

import (
	"context"
	"database/sql"
	"errors"
)

const messageCols = `id, from_id, to_id, text, date, service_action, reply_to_id, silent, random_id, media_kind, media_id, media_flags, grouped_id, entities, edit_date`

const hiddenFilter = ` AND NOT EXISTS (SELECT 1 FROM message_hidden h WHERE h.user_id=? AND h.message_id=m.id)`

const hiddenFilterM2 = ` AND NOT EXISTS (SELECT 1 FROM message_hidden h WHERE h.user_id=? AND h.message_id=m2.id)`

func (s *Store) CountConversation(ctx context.Context, userID, peerID int64) (int, error) {
	var n int
	err := s.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM messages m
		 WHERE ((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?))`+hiddenFilter,
		userID, peerID, peerID, userID, userID).Scan(&n)
	return n, err
}

func (s *Store) GetHistoryNewer(ctx context.Context, userID, peerID, minID int64, limit int) ([]Message, error) {
	rows, err := s.DB.QueryContext(ctx,
		`SELECT `+messageCols+` FROM messages m
		 WHERE ((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?))
		   AND m.id > ?`+hiddenFilter+` ORDER BY m.id ASC LIMIT ?`,
		userID, peerID, peerID, userID, minID, userID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMessages(rows)
}

func (s *Store) GetHistoryBeforeDate(ctx context.Context, userID, peerID int64, offsetDate, limit int) ([]Message, error) {
	rows, err := s.DB.QueryContext(ctx,
		`SELECT `+messageCols+` FROM messages m
		 WHERE ((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?))
		   AND m.date < ?`+hiddenFilter+` ORDER BY m.id DESC LIMIT ?`,
		userID, peerID, peerID, userID, offsetDate, userID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMessages(rows)
}

func (s *Store) MaxVisibleMessageID(ctx context.Context, userID, peerID int64) (int64, error) {
	var id int64
	err := s.DB.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(m.id),0) FROM messages m
		 WHERE ((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?))`+hiddenFilter,
		userID, peerID, peerID, userID, userID).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return id, err
}

func (s *Store) ReadState(ctx context.Context, ownerID, peerID int64) (inbox, outbox int64, err error) {
	err = s.DB.QueryRowContext(ctx,
		`SELECT read_inbox_max_id, read_outbox_max_id FROM dialog_read WHERE owner_id=? AND peer_id=?`,
		ownerID, peerID).Scan(&inbox, &outbox)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}
	return inbox, outbox, nil
}

func (s *Store) UnreadCount(ctx context.Context, viewerID, peerID, readInboxMaxID int64) (int, error) {
	var n int
	err := s.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM messages m
		 WHERE ((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?))
		   AND m.id > ?
		   AND m.from_id <> ?`+hiddenFilter,
		viewerID, peerID, peerID, viewerID, readInboxMaxID, viewerID, viewerID).Scan(&n)
	return n, err
}

func (s *Store) MarkReadTx(ctx context.Context, ownerID, peerID int64, maxID int64, date int) (ownerPts, peerPts int, err error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, 0, err
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx,
		`INSERT INTO dialog_read (owner_id, peer_id, read_inbox_max_id, read_outbox_max_id)
		 VALUES (?,?,GREATEST(0,?),0)
		 ON DUPLICATE KEY UPDATE read_inbox_max_id=GREATEST(read_inbox_max_id,VALUES(read_inbox_max_id))`,
		ownerID, peerID, maxID); err != nil {
		return 0, 0, err
	}
	ownerPts, err = nextPtsTx(ctx, tx, ownerID, date)
	if err != nil {
		return 0, 0, err
	}
	if err := appendUpdateTx(ctx, tx, ownerID, ownerPts, date, UpdateKindReadInbox, maxID, peerID); err != nil {
		return 0, 0, err
	}
	peerPts = 0
	if peerID != ownerID {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO dialog_read (owner_id, peer_id, read_inbox_max_id, read_outbox_max_id)
			 VALUES (?,?,0,GREATEST(0,?))
			 ON DUPLICATE KEY UPDATE read_outbox_max_id=GREATEST(read_outbox_max_id,VALUES(read_outbox_max_id))`,
			peerID, ownerID, maxID); err != nil {
			return 0, 0, err
		}
		peerPts, err = nextPtsTx(ctx, tx, peerID, date)
		if err != nil {
			return 0, 0, err
		}
		if err := appendUpdateTx(ctx, tx, peerID, peerPts, date, UpdateKindReadOutbox, maxID, ownerID); err != nil {
			return 0, 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, 0, err
	}
	return ownerPts, peerPts, nil
}

func (s *Store) CountDialogs(ctx context.Context, userID int64) (int, error) {
	var n int
	err := s.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM (
			SELECT CASE WHEN m.from_id=? THEN m.to_id ELSE m.from_id END AS peer
			FROM messages m
			WHERE (m.from_id=? OR m.to_id=?)`+hiddenFilter+`
			GROUP BY peer) x`,
		userID, userID, userID, userID).Scan(&n)
	return n, err
}

func (s *Store) GetDialogsPage(ctx context.Context, userID, offsetID, offsetDate int64, limit int) ([]Message, error) {
	q := `SELECT ` + messageCols + ` FROM messages m
		JOIN (
			SELECT CASE WHEN from_id=? THEN to_id ELSE from_id END AS peer, MAX(id) AS mid
			FROM messages m2
			WHERE (from_id=? OR to_id=?)` + hiddenFilterM2 + `
			GROUP BY peer
		) t ON m.id=t.mid
		WHERE 1=1`
	args := []any{userID, userID, userID, userID}
	if offsetID > 0 {
		q += ` AND m.id < ?`
		args = append(args, offsetID)
	}
	if offsetDate > 0 {
		q += ` AND m.date < ?`
		args = append(args, offsetDate)
	}
	q += ` ORDER BY m.id DESC LIMIT ?`
	args = append(args, limit)
	rows, err := s.DB.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMessages(rows)
}

func (s *Store) GetVisibleMessage(ctx context.Context, userID, id int64) (*Message, error) {
	row := s.DB.QueryRowContext(ctx,
		`SELECT `+messageCols+` FROM messages m
		 WHERE m.id=? AND (m.from_id=? OR m.to_id=?)`+hiddenFilter,
		id, userID, userID, userID)
	var m Message
	var rid sql.NullInt64
	if err := row.Scan(&m.ID, &m.FromID, &m.ToID, &m.Text, &m.Date, &m.ServiceAction, &m.ReplyToID, &m.Silent, &rid, &m.MediaKind, &m.MediaID, &m.MediaFlags, &m.GroupedID, &m.Entities, &m.EditDate); err != nil {
		return nil, err
	}
	m.RandomID = rid.Int64
	return &m, nil
}
