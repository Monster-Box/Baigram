package database

import (
	"context"
	"database/sql"
	"errors"
	"strings"
)

type Message struct {
	ID            int64
	FromID        int64
	ToID          int64
	Text          string
	Date          int
	ServiceAction int
	ReplyToID     int64
}

func (s *Store) SendMessage(ctx context.Context, fromID, toID int64, text string, date int) (*Message, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	res, err := tx.ExecContext(ctx,
		`INSERT INTO messages (from_id, to_id, text, date) VALUES (?,?,?,?)`,
		fromID, toID, text, date)
	if err != nil {
		return nil, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return nil, err
	}
	users := []int64{fromID}
	if toID != fromID {
		users = append(users, toID)
	}
	for _, uid := range users {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO user_state (user_id, pts, seq, date) VALUES (?,?,1,?)
			 ON DUPLICATE KEY UPDATE pts=GREATEST(pts,VALUES(pts)), seq=seq+1, date=VALUES(date)`,
			uid, id, date); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &Message{ID: id, FromID: fromID, ToID: toID, Text: text, Date: date}, nil
}

func (s *Store) GetUserState(ctx context.Context, userID int64) (pts, seq, date int, err error) {
	err = s.DB.QueryRowContext(ctx,
		`SELECT pts, seq, date FROM user_state WHERE user_id=?`, userID).Scan(&pts, &seq, &date)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, 0, nil
	}
	if err != nil {
		return 0, 0, 0, err
	}
	return pts, seq, date, nil
}

func (s *Store) MessagesSince(ctx context.Context, userID, pts int64, limit int) ([]Message, error) {
	rows, err := s.DB.QueryContext(ctx,
		`SELECT id, from_id, to_id, text, date, service_action, reply_to_id FROM messages
		 WHERE (from_id=? OR to_id=?) AND id > ? ORDER BY id LIMIT ?`,
		userID, userID, pts, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMessages(rows)
}

func (s *Store) GetDialogs(ctx context.Context, userID int64, limit int) ([]Message, error) {
	rows, err := s.DB.QueryContext(ctx,
		`SELECT m.id, m.from_id, m.to_id, m.text, m.date, m.service_action, m.reply_to_id
		 FROM messages m
		 JOIN (
		   SELECT CASE WHEN from_id=? THEN to_id ELSE from_id END AS peer, MAX(id) AS mid
		   FROM messages WHERE from_id=? OR to_id=? GROUP BY peer
		 ) t ON m.id=t.mid
		 ORDER BY m.id DESC LIMIT ?`,
		userID, userID, userID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMessages(rows)
}

func (s *Store) GetHistoryPage(ctx context.Context, userID, peerID int64, offsetID, addOffset, maxID, limit int) ([]Message, error) {
	if limit <= 0 {
		return nil, nil
	}
	if addOffset >= 0 {
		return s.historyBackward(ctx, userID, peerID, offsetID, maxID, addOffset, limit)
	}
	if addOffset+limit > 0 {
		fwd, err := s.historyForward(ctx, userID, peerID, offsetID, -addOffset, false)
		if err != nil {
			return nil, err
		}
		back, err := s.historyBackward(ctx, userID, peerID, offsetID, maxID, 0, limit+addOffset)
		if err != nil {
			return nil, err
		}
		out := make([]Message, 0, len(fwd)+len(back))
		for i := len(fwd) - 1; i >= 0; i-- {
			out = append(out, fwd[i])
		}
		return append(out, back...), nil
	}
	skip := -addOffset - limit
	fwd, err := s.historyForward(ctx, userID, peerID, offsetID, skip+limit, true)
	if err != nil {
		return nil, err
	}
	if skip >= len(fwd) {
		return nil, nil
	}
	fwd = fwd[skip:]
	out := make([]Message, 0, len(fwd))
	for i := len(fwd) - 1; i >= 0; i-- {
		out = append(out, fwd[i])
	}
	return out, nil
}

func (s *Store) historyBackward(ctx context.Context, userID, peerID int64, offsetID, maxID, skip, limit int) ([]Message, error) {
	upper := offsetID
	if maxID > 0 && (upper == 0 || maxID < upper) {
		upper = maxID
	}
	q := `SELECT id, from_id, to_id, text, date, service_action, reply_to_id FROM messages
		WHERE ((from_id=? AND to_id=?) OR (from_id=? AND to_id=?))`
	args := []any{userID, peerID, peerID, userID}
	if upper > 0 {
		q += ` AND id < ?`
		args = append(args, upper)
	}
	q += ` ORDER BY id DESC LIMIT ? OFFSET ?`
	args = append(args, limit, skip)
	rows, err := s.DB.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMessages(rows)
}

func (s *Store) historyForward(ctx context.Context, userID, peerID int64, offsetID, count int, inclusive bool) ([]Message, error) {
	q := `SELECT id, from_id, to_id, text, date, service_action, reply_to_id FROM messages
		WHERE ((from_id=? AND to_id=?) OR (from_id=? AND to_id=?))`
	args := []any{userID, peerID, peerID, userID}
	if offsetID > 0 {
		if inclusive {
			q += ` AND id >= ?`
		} else {
			q += ` AND id > ?`
		}
		args = append(args, offsetID)
	}
	q += ` ORDER BY id ASC LIMIT ?`
	args = append(args, count)
	rows, err := s.DB.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMessages(rows)
}

func scanMessages(rows *sql.Rows) ([]Message, error) {
	var out []Message
	for rows.Next() {
		var m Message
		if err := rows.Scan(&m.ID, &m.FromID, &m.ToID, &m.Text, &m.Date, &m.ServiceAction, &m.ReplyToID); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) AddServiceMessage(ctx context.Context, fromID, toID int64, action int, replyTo int64, date int) (*Message, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	res, err := tx.ExecContext(ctx,
		`INSERT INTO messages (from_id, to_id, text, date, service_action, reply_to_id) VALUES (?,?,?,?,?,?)`,
		fromID, toID, "", date, action, replyTo)
	if err != nil {
		return nil, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return nil, err
	}
	users := []int64{fromID}
	if toID != fromID {
		users = append(users, toID)
	}
	for _, uid := range users {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO user_state (user_id, pts, seq, date) VALUES (?,?,1,?)
			 ON DUPLICATE KEY UPDATE pts=GREATEST(pts,VALUES(pts)), seq=seq+1, date=VALUES(date)`,
			uid, id, date); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &Message{ID: id, FromID: fromID, ToID: toID, Date: date, ServiceAction: action, ReplyToID: replyTo}, nil
}

func (s *Store) GetMessageInConv(ctx context.Context, userID, peerID, msgID int64) (*Message, error) {
	row := s.DB.QueryRowContext(ctx,
		`SELECT id, from_id, to_id, text, date, service_action, reply_to_id FROM messages
		 WHERE id=? AND ((from_id=? AND to_id=?) OR (from_id=? AND to_id=?))`,
		msgID, userID, peerID, peerID, userID)
	var m Message
	if err := row.Scan(&m.ID, &m.FromID, &m.ToID, &m.Text, &m.Date, &m.ServiceAction, &m.ReplyToID); err != nil {
		return nil, err
	}
	return &m, nil
}

func (s *Store) GetMessagesInConv(ctx context.Context, userID int64, ids []int64) ([]Message, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	ph := make([]string, len(ids))
	args := make([]any, 0, len(ids)+2)
	for i, id := range ids {
		ph[i] = "?"
		args = append(args, id)
	}
	args = append(args, userID, userID)
	q := `SELECT id, from_id, to_id, text, date, service_action, reply_to_id FROM messages
		WHERE id IN (` + strings.Join(ph, ",") + `) AND (from_id=? OR to_id=?) ORDER BY id`
	rows, err := s.DB.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMessages(rows)
}

func (s *Store) SearchMessages(ctx context.Context, userID, peerID int64, query string, pinnedOnly bool, offsetID, maxID, minID int64, addOffset, limit int) (int, []Message, error) {
	base := ` FROM messages m`
	args := make([]any, 0, 10)
	if pinnedOnly {
		base += ` JOIN message_pins p ON p.msg_id=m.id AND p.owner_id=? AND p.peer_id=?`
		args = append(args, userID, peerID)
	}
	base += ` WHERE ((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?))`
	args = append(args, userID, peerID, peerID, userID)
	if query != "" {
		base += ` AND m.text LIKE ?`
		args = append(args, "%"+escapeLike(query)+"%")
	}
	if maxID > 0 {
		base += ` AND m.id<=?`
		args = append(args, maxID)
	}
	if minID > 0 {
		base += ` AND m.id>=?`
		args = append(args, minID)
	}
	if offsetID > 0 {
		base += ` AND m.id<?`
		args = append(args, offsetID)
	}

	var total int
	if err := s.DB.QueryRowContext(ctx, `SELECT COUNT(*)`+base, args...).Scan(&total); err != nil {
		return 0, nil, err
	}

	pageArgs := append(append([]any{}, args...), limit)
	q := `SELECT m.id, m.from_id, m.to_id, m.text, m.date, m.service_action, m.reply_to_id` + base + ` ORDER BY m.id DESC LIMIT ?`
	if addOffset > 0 {
		q += ` OFFSET ?`
		pageArgs = append(pageArgs, addOffset)
	}
	rows, err := s.DB.QueryContext(ctx, q, pageArgs...)
	if err != nil {
		return 0, nil, err
	}
	defer rows.Close()
	msgs, err := scanMessages(rows)
	if err != nil {
		return 0, nil, err
	}
	return total, msgs, nil
}
