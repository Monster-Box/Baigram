package database

import (
	"context"
	"database/sql"
	"errors"
)

const messageCols = `id, from_id, to_id, text, date, service_action, action_int, action_long, reply_to_id, reply_peer_id, reply_story_id, quote_text, quote_entities, quote_offset, reply_external, reply_media_kind, reply_media_id, reply_media_flags, silent, random_id, media_kind, media_id, media_flags, grouped_id, entities, edit_date, fwd_from_id, fwd_from_name, fwd_date, fwd_saved_from_id, fwd_saved_from_msg_id, fwd_saved_out, fwd_source_id, fwd_saved_from_uid, fwd_saved_from_name, fwd_saved_date, fwd_source_peer_id, fwd_drop_captions, fwd_drop_author, fwd_source_group_id, ttl_period, reply_markup`

const messageColsM = `m.id, m.from_id, m.to_id, m.text, m.date, m.service_action, m.action_int, m.action_long, m.reply_to_id, m.reply_peer_id, m.reply_story_id, m.quote_text, m.quote_entities, m.quote_offset, m.reply_external, m.reply_media_kind, m.reply_media_id, m.reply_media_flags, m.silent, m.random_id, m.media_kind, m.media_id, m.media_flags, m.grouped_id, m.entities, m.edit_date, m.fwd_from_id, m.fwd_from_name, m.fwd_date, m.fwd_saved_from_id, m.fwd_saved_from_msg_id, m.fwd_saved_out, m.fwd_source_id, m.fwd_saved_from_uid, m.fwd_saved_from_name, m.fwd_saved_date, m.fwd_source_peer_id, m.fwd_drop_captions, m.fwd_drop_author, m.fwd_source_group_id, m.ttl_period, m.reply_markup`

const hiddenFilter = ` AND NOT EXISTS (SELECT 1 FROM message_hidden h WHERE h.user_id=? AND h.message_id=m.id)`

const hiddenFilterM2 = ` AND NOT EXISTS (SELECT 1 FROM message_hidden h WHERE h.user_id=? AND h.message_id=m2.id)`

func (s *Store) CountConversation(ctx context.Context, userID, peerID int64) (int, error) {
	var n int
	af, afArgs := messageAuthKeyFilter(ctx, "m")
	args := []any{userID, peerID, peerID, userID, userID}
	args = append(args, afArgs...)
	err := s.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM messages m
		 WHERE ((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?))`+hiddenFilter+af,
		args...).Scan(&n)
	return n, err
}

// ConversationHasUserMessage reports whether userA and userB have ever
// exchanged a regular (non-service) message.
func (s *Store) ConversationHasUserMessage(ctx context.Context, userA, userB int64) (bool, error) {
	var one int
	err := s.DB.QueryRowContext(ctx,
		`SELECT 1 FROM messages
		 WHERE ((from_id=? AND to_id=?) OR (from_id=? AND to_id=?))
		   AND service_action=0 LIMIT 1`,
		userA, userB, userB, userA).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func (s *Store) GetHistoryNewer(ctx context.Context, userID, peerID, minID int64, limit int) ([]Message, error) {
	af, afArgs := messageAuthKeyFilter(ctx, "m")
	args := []any{userID, peerID, peerID, userID, minID, userID}
	args = append(args, afArgs...)
	args = append(args, limit)
	rows, err := s.DB.QueryContext(ctx,
		`SELECT `+messageCols+` FROM messages m
		 WHERE ((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?))
		   AND m.id > ?`+hiddenFilter+af+` ORDER BY m.id ASC LIMIT ?`,
		args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMessages(rows)
}

func (s *Store) GetHistoryBeforeDate(ctx context.Context, userID, peerID int64, offsetDate, limit int) ([]Message, error) {
	af, afArgs := messageAuthKeyFilter(ctx, "m")
	args := []any{userID, peerID, peerID, userID, offsetDate, userID}
	args = append(args, afArgs...)
	args = append(args, limit)
	rows, err := s.DB.QueryContext(ctx,
		`SELECT `+messageCols+` FROM messages m
		 WHERE ((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?))
		   AND m.date < ?`+hiddenFilter+af+` ORDER BY m.id DESC LIMIT ?`,
		args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMessages(rows)
}

func (s *Store) MaxVisibleMessageID(ctx context.Context, userID, peerID int64) (int64, error) {
	return s.MaxVisibleMessageIDAt(ctx, userID, peerID, 0)
}

// 限定已读边界 确保隐藏的messageid绝不会成为MaxID
func (s *Store) MaxVisibleMessageIDAt(ctx context.Context, userID, peerID, maxID int64) (int64, error) {
	return s.MaxVisibleMessageIDForKey(ctx, userID, peerID, maxID, MessageAuthKey(ctx))
}

// pash read state
func (s *Store) MaxVisibleMessageIDForKey(ctx context.Context, userID, peerID, maxID int64, key string) (int64, error) {
	var id int64
	af, afArgs := messageAuthKeyFilterForKey(key, "m")
	args := []any{userID, peerID, peerID, userID, peerID, userID, userID}
	q := `SELECT COALESCE(MAX(m.id),0) FROM messages m
		 WHERE (((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?))
		   AND m.to_id>-1000000000
		   OR (m.to_id=? AND ` + basicGroupVisibleFilter("m") + `))` + hiddenFilter
	if maxID > 0 {
		q += ` AND m.id <= ?`
		args = append(args, maxID)
	}
	q += af
	args = append(args, afArgs...)
	err := s.DB.QueryRowContext(ctx, q, args...).Scan(&id)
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
	// Read state is shared per user while visibility is per auth key; clamp
	// both boundaries to what the session's key can see so hidden message ids
	// never leak through dialog ReadInboxMaxID/ReadOutboxMaxID.
	if key := MessageAuthKey(ctx); key != "" {
		if inbox > 0 {
			if inbox, err = s.MaxVisibleMessageIDForKey(ctx, ownerID, peerID, inbox, key); err != nil {
				return 0, 0, err
			}
		}
		if outbox > 0 {
			if outbox, err = s.MaxVisibleMessageIDForKey(ctx, ownerID, peerID, outbox, key); err != nil {
				return 0, 0, err
			}
		}
	}
	return inbox, outbox, nil
}

func (s *Store) UnreadCountForKey(ctx context.Context, viewerID, peerID, readInboxMaxID int64, key string) (int, error) {
	if isBasicGroupPeerID(peerID) {
		return s.basicGroupUnreadCount(ctx, viewerID, peerID, readInboxMaxID, key, false)
	}
	var n int
	af, afArgs := messageAuthKeyFilterForKey(key, "m")
	args := []any{viewerID, peerID, peerID, viewerID, readInboxMaxID, viewerID, viewerID}
	args = append(args, afArgs...)
	err := s.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM messages m
		 WHERE ((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?))
		   AND m.id > ?
		   AND m.from_id <> ?`+hiddenFilter+af,
		args...).Scan(&n)
	return n, err
}

func (s *Store) UnreadCountForAnyAuthorization(ctx context.Context, viewerID, peerID, readInboxMaxID int64) (int, error) {
	if isBasicGroupPeerID(peerID) {
		return s.basicGroupUnreadCount(ctx, viewerID, peerID, readInboxMaxID, "", true)
	}
	var n int
	err := s.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM messages m
		 WHERE ((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?))
		   AND m.id > ?
		   AND m.from_id <> ?`+hiddenFilter+` AND `+visibleForAnyAuthorizationCond("m"),
		viewerID, peerID, peerID, viewerID, readInboxMaxID, viewerID, viewerID, viewerID).Scan(&n)
	return n, err
}

// basicGroupUnreadCount counts unread messages in a basic group for a viewer,
// honoring group visibility, the per-member history boundary and message
// visibility for the session auth key (or any of the viewer's auth keys).
func (s *Store) basicGroupUnreadCount(ctx context.Context, viewerID, groupID, readInboxMaxID int64, key string, anyAuth bool) (int, error) {
	var n int
	var af string
	var afArgs []any
	if anyAuth {
		af = " AND " + visibleForAnyAuthorizationCond("m")
		afArgs = []any{viewerID}
	} else {
		af, afArgs = messageAuthKeyFilterForKey(key, "m")
	}
	args := []any{groupID, readInboxMaxID, viewerID, viewerID, viewerID}
	args = append(args, afArgs...)
	err := s.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM messages m
		 WHERE m.to_id=? AND m.id > ? AND m.from_id <> ?
		   AND `+basicGroupVisibleFilter("m")+hiddenFilter+af,
		args...).Scan(&n)
	return n, err
}

func (s *Store) UnreadCount(ctx context.Context, viewerID, peerID, readInboxMaxID int64) (int, error) {
	return s.UnreadCountForKey(ctx, viewerID, peerID, readInboxMaxID, MessageAuthKey(ctx))
}

func (s *Store) MarkReadTx(ctx context.Context, ownerID, peerID int64, maxID int64, date int) (ownerPts, peerPts int, err error) {
	err = retryOnLockConflict(ctx, 3, func() error {
		ownerPts, peerPts, err = s.markReadTxOnce(ctx, ownerID, peerID, maxID, date)
		return err
	})
	if err != nil {
		return 0, 0, err
	}
	return ownerPts, peerPts, nil
}

func (s *Store) markReadTxOnce(ctx context.Context, ownerID, peerID int64, maxID int64, date int) (ownerPts, peerPts int, err error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, 0, err
	}
	defer tx.Rollback()

	applyOwner := func() error {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO dialog_read (owner_id, peer_id, read_inbox_max_id, read_outbox_max_id)
			 VALUES (?,?,GREATEST(0,?),0)
			 ON DUPLICATE KEY UPDATE read_inbox_max_id=GREATEST(read_inbox_max_id,VALUES(read_inbox_max_id))`,
			ownerID, peerID, maxID); err != nil {
			return err
		}
		var ptsErr error
		ownerPts, ptsErr = nextPtsTx(ctx, tx, ownerID, date)
		if ptsErr != nil {
			return ptsErr
		}
		return appendUpdateTx(ctx, tx, ownerID, ownerPts, date, UpdateKindReadInbox, maxID, peerID)
	}
	applyPeer := func() error {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO dialog_read (owner_id, peer_id, read_inbox_max_id, read_outbox_max_id)
			 VALUES (?,?,0,GREATEST(0,?))
			 ON DUPLICATE KEY UPDATE read_outbox_max_id=GREATEST(read_outbox_max_id,VALUES(read_outbox_max_id))`,
			peerID, ownerID, maxID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE messages SET read_outbox_at=?
			 WHERE from_id=? AND to_id=? AND id<=? AND read_outbox_at=0`,
			date, peerID, ownerID, maxID); err != nil {
			return err
		}
		var ptsErr error
		peerPts, ptsErr = nextPtsTx(ctx, tx, peerID, date)
		if ptsErr != nil {
			return ptsErr
		}
		return appendUpdateTx(ctx, tx, peerID, peerPts, date, UpdateKindReadOutbox, maxID, ownerID)
	}
	if peerID != ownerID && peerID < ownerID {
		if err := applyPeer(); err != nil {
			return 0, 0, err
		}
		if err := applyOwner(); err != nil {
			return 0, 0, err
		}
	} else {
		if err := applyOwner(); err != nil {
			return 0, 0, err
		}
		if peerID != ownerID {
			if err := applyPeer(); err != nil {
				return 0, 0, err
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, 0, err
	}
	return ownerPts, peerPts, nil
}

func (s *Store) CountDialogs(ctx context.Context, userID int64) (int, error) {
	var n int
	af, afArgs := messageAuthKeyFilter(ctx, "m")
	args := []any{userID, userID, userID, userID}
	args = append(args, afArgs...)
	err := s.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM (
			SELECT CASE WHEN m.from_id=? THEN m.to_id ELSE m.from_id END AS peer
			FROM messages m
			WHERE (m.from_id=? OR m.to_id=?)`+hiddenFilter+af+`
			GROUP BY peer) x`,
		args...).Scan(&n)
	return n, err
}

func (s *Store) GetDialogsPage(ctx context.Context, userID, offsetID, offsetDate int64, limit int) ([]Message, error) {
	af, afArgs := messageAuthKeyFilter(ctx, "m2")
	q := `SELECT ` + messageCols + ` FROM messages m
		JOIN (
			SELECT CASE WHEN from_id=? THEN to_id ELSE from_id END AS peer, MAX(id) AS mid
			FROM messages m2
			WHERE (from_id=? OR to_id=?)` + hiddenFilterM2 + af + `
			GROUP BY peer
		) t ON m.id=t.mid
		WHERE 1=1`
	args := []any{userID, userID, userID, userID}
	args = append(args, afArgs...)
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
	af, afArgs := messageAuthKeyFilter(ctx, "m")
	args := []any{id, userID, userID, userID, userID}
	args = append(args, afArgs...)
	row := s.DB.QueryRowContext(ctx,
		`SELECT `+messageCols+` FROM messages m
		 WHERE m.id=? AND (`+privateMessageBranch+` OR (`+basicGroupVisibleFilter("m")+`))`+hiddenFilter+af,
		args...)
	return scanMessage(row)
}

func (s *Store) OutboxReadDate(ctx context.Context, fromID, toID, msgID int64) (int, bool, error) {
	var date int
	err := s.DB.QueryRowContext(ctx,
		`SELECT read_outbox_at FROM messages WHERE id=? AND from_id=? AND to_id=?`,
		msgID, fromID, toID).Scan(&date)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return date, true, nil
}
