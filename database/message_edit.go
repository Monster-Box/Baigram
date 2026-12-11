package database

import (
	"context"
	"database/sql"
	"errors"
)

var ErrMessageNotOwned = errors.New("database: message not owned")

func (s *Store) EditMessage(ctx context.Context, messageID, editorID int64, text string, setText, invert bool, entities []byte, date int) (*Message, int, int, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, 0, 0, err
	}
	defer tx.Rollback()

	var fromID, toID int64
	err = tx.QueryRowContext(ctx,
		`SELECT from_id, to_id FROM messages WHERE id=? FOR UPDATE`, messageID).Scan(&fromID, &toID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, 0, 0, sql.ErrNoRows
	}
	if err != nil {
		return nil, 0, 0, err
	}
	if fromID != editorID {
		return nil, 0, 0, ErrMessageNotOwned
	}

	invertValue := 0
	if invert {
		invertValue = MediaFlagInvert
	}
	if setText {
		_, err = tx.ExecContext(ctx,
			`UPDATE messages SET text=?, entities=?, edit_date=?, media_flags=(media_flags & ~?) | ? WHERE id=?`,
			text, entities, date, MediaFlagInvert, invertValue, messageID)
	} else {
		_, err = tx.ExecContext(ctx,
			`UPDATE messages SET edit_date=?, media_flags=(media_flags & ~?) | ? WHERE id=?`,
			date, MediaFlagInvert, invertValue, messageID)
	}
	if err != nil {
		return nil, 0, 0, err
	}

	row := tx.QueryRowContext(ctx,
		`SELECT id, from_id, to_id, text, date, service_action, reply_to_id, silent, random_id,
		        media_kind, media_id, media_flags, grouped_id, entities, edit_date
		 FROM messages WHERE id=?`, messageID)
	var msg Message
	var randomID sql.NullInt64
	if err := row.Scan(&msg.ID, &msg.FromID, &msg.ToID, &msg.Text, &msg.Date, &msg.ServiceAction,
		&msg.ReplyToID, &msg.Silent, &randomID, &msg.MediaKind, &msg.MediaID, &msg.MediaFlags,
		&msg.GroupedID, &msg.Entities, &msg.EditDate); err != nil {
		return nil, 0, 0, err
	}
	msg.RandomID = randomID.Int64

	editorPts, err := nextPtsTx(ctx, tx, editorID, date)
	if err != nil {
		return nil, 0, 0, err
	}
	if err := appendUpdateTx(ctx, tx, editorID, editorPts, date, UpdateKindEdit, messageID, toID); err != nil {
		return nil, 0, 0, err
	}
	peerPts := 0
	if toID != editorID {
		peerPts, err = nextPtsTx(ctx, tx, toID, date)
		if err != nil {
			return nil, 0, 0, err
		}
		if err := appendUpdateTx(ctx, tx, toID, peerPts, date, UpdateKindEdit, messageID, fromID); err != nil {
			return nil, 0, 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, 0, 0, err
	}
	return &msg, editorPts, peerPts, nil
}
