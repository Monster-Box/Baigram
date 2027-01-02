package database

import (
	"context"
	"database/sql"
	"errors"
)

var ErrMessageNotOwned = errors.New("database: message not owned")

func (s *Store) EditMessage(ctx context.Context, messageID, editorID int64, text string, setText bool, entities []byte, date int, flags MessageEditFlags) (*Message, int, int, error) {
	var msg *Message
	var editorPts, peerPts int
	err := retryOnLockConflict(ctx, 3, func() error {
		var e error
		msg, editorPts, peerPts, e = s.editMessageOnce(ctx, messageID, editorID, text, setText, entities, date, flags)
		return e
	})
	if err != nil {
		return nil, 0, 0, err
	}
	return msg, editorPts, peerPts, nil
}

func (s *Store) editMessageOnce(ctx context.Context, messageID, editorID int64, text string, setText bool, entities []byte, date int, flags MessageEditFlags) (*Message, int, int, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, 0, 0, err
	}
	defer tx.Rollback()

	var fromID, toID int64
	var serviceAction int
	err = tx.QueryRowContext(ctx,
		`SELECT from_id, to_id, service_action FROM messages WHERE id=? FOR UPDATE`, messageID).Scan(&fromID, &toID, &serviceAction)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, 0, 0, sql.ErrNoRows
	}
	if err != nil {
		return nil, 0, 0, err
	}
	if serviceAction != 0 {
		return nil, 0, 0, sql.ErrNoRows
	}
	if fromID != editorID {
		return nil, 0, 0, ErrMessageNotOwned
	}

	// invertValue := 0
	// if invert {
	// 	invertValue = MediaFlagInvert
	// }
	if flags.SetMedia {
		if setText {
			_, err = tx.ExecContext(ctx,
				`UPDATE messages SET text=?, entities=?, media_kind=?, media_id=?, media_flags=?, grouped_id=0, edit_date=? WHERE id=?`,
				text, entities, flags.MediaKind, flags.MediaID, flags.MediaFlags, date, messageID)
		} else {
			_, err = tx.ExecContext(ctx,
				`UPDATE messages SET media_kind=?, media_id=?, media_flags=?, grouped_id=0, edit_date=? WHERE id=?`,
				flags.MediaKind, flags.MediaID, flags.MediaFlags, date, messageID)
		}
	} else if setText {
		_, err = tx.ExecContext(ctx,
			`UPDATE messages SET text=?, entities=?, edit_date=?, media_flags=(media_flags & ~?) | ? WHERE id=?`,
			text, entities, date, flags.Clear, flags.Set, messageID)
	} else {
		_, err = tx.ExecContext(ctx,
			`UPDATE messages SET edit_date=?, media_flags=(media_flags & ~?) | ? WHERE id=?`,
			date, flags.Clear, flags.Set, messageID)
	}
	if err == nil && flags.SetReplyMarkup {
		_, err = tx.ExecContext(ctx, `UPDATE messages SET reply_markup=? WHERE id=?`,
			nullableBytes(flags.ReplyMarkup), messageID)
	}
	if err != nil {
		return nil, 0, 0, err
	}

	row := tx.QueryRowContext(ctx,
		`SELECT `+messageCols+` FROM messages WHERE id=?`, messageID)
	msg, err := scanMessage(row)
	if err != nil {
		return nil, 0, 0, err
	}

	firstID, secondID := editorID, toID
	if secondID != firstID && secondID < firstID {
		firstID, secondID = secondID, firstID
	}
	firstPts, err := nextPtsTx(ctx, tx, firstID, date)
	if err != nil {
		return nil, 0, 0, err
	}
	secondPts := 0
	if secondID != firstID {
		secondPts, err = nextPtsTx(ctx, tx, secondID, date)
		if err != nil {
			return nil, 0, 0, err
		}
	}
	editorPts, peerPts := firstPts, secondPts
	if editorID != firstID {
		editorPts, peerPts = secondPts, firstPts
	}
	if err := appendUpdateTx(ctx, tx, editorID, editorPts, date, UpdateKindEdit, messageID, toID); err != nil {
		return nil, 0, 0, err
	}
	if toID != editorID {
		if err := appendUpdateTx(ctx, tx, toID, peerPts, date, UpdateKindEdit, messageID, fromID); err != nil {
			return nil, 0, 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, 0, 0, err
	}
	return msg, editorPts, peerPts, nil
}
