package database

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

const (
	ScheduledStatePending     = "pending"
	ScheduledStateDispatching = "dispatching"
	ScheduledStateSent        = "sent"
	ScheduledStateDeleted     = "deleted"

	maxScheduledPerPeer          = 100
	scheduledRetryBackoffSeconds = 30
)

var (
	ErrScheduledTooMuch  = errors.New("scheduled message limit reached")
	ErrScheduledNotFound = errors.New("scheduled message not found")
	ErrScheduledOwner    = errors.New("scheduled message owner not found")
)

type ScheduledMessage struct {
	OwnerID              int64
	ID                   int
	PeerID               int64
	RandomID             int64
	Text                 string
	Silent               bool
	Reply                ReplyInfo
	Forward              MessageForward
	ForwardSourceID      int64
	ForwardSourcePeerID  int64
	ForwardDropCaptions  bool
	ForwardDropAuthor    bool
	ForwardSourceGroupID int64
	ScheduleDate         int
	SendWhenOnline       bool
	State                string
	SentMsgID            int64
	LeaseUntil           int
	LastError            string
	CreatedAt            int
	UpdatedAt            int
	MediaKind            string
	MediaID              int64
	MediaFlags           int
	GroupedID            int64
	Entities             []byte
}

type CreateScheduledMessageRequest struct {
	OwnerID              int64
	PeerID               int64
	RandomID             int64
	Text                 string
	Silent               bool
	Reply                ReplyInfo
	Forward              MessageForward
	ForwardSourceID      int64
	ForwardSourcePeerID  int64
	ForwardDropCaptions  bool
	ForwardDropAuthor    bool
	ForwardSourceGroupID int64
	ScheduleDate         int
	SendWhenOnline       bool
	Date                 int
	MediaKind            string
	MediaID              int64
	MediaFlags           int
	GroupedID            int64
	Entities             []byte
}

type EditScheduledMessageRequest struct {
	OwnerID         int64
	PeerID          int64
	ID              int
	Text            string
	SetText         bool
	Flags           MessageEditFlags
	Entities        []byte
	ScheduleDate    int
	SetScheduleDate bool
	SendWhenOnline  bool
	Date            int
}

const scheduledMessageColumns = `owner_id, scheduled_id, peer_id, random_id, text, silent, reply_to_id,
	reply_peer_id, reply_story_id, quote_text, quote_entities, quote_offset, reply_external,
	reply_media_kind, reply_media_id, reply_media_flags,
	schedule_date, send_when_online, state, sent_msg_id, lease_until, last_error, created_at, updated_at,
	media_kind, media_id, media_flags, grouped_id, entities,
	fwd_from_id, fwd_from_name, fwd_date, fwd_saved_from_id, fwd_saved_from_msg_id, fwd_saved_out, fwd_source_id, fwd_saved_from_uid, fwd_saved_from_name, fwd_saved_date, fwd_source_peer_id, fwd_drop_captions, fwd_drop_author, fwd_source_group_id`

func (s *Store) CreateScheduledMessage(ctx context.Context, req CreateScheduledMessageRequest) (ScheduledMessage, bool, error) {
	if req.OwnerID == 0 || req.PeerID == 0 || req.Date == 0 {
		return ScheduledMessage{}, false, fmt.Errorf("create scheduled message: invalid request")
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return ScheduledMessage{}, false, err
	}
	defer tx.Rollback()

	if err := lockUserTx(ctx, tx, req.OwnerID); err != nil {
		return ScheduledMessage{}, false, err
	}
	if req.RandomID != 0 {
		existing, ok, err := scheduledByRandomTx(ctx, tx, req.OwnerID, req.RandomID)
		if err != nil {
			return ScheduledMessage{}, false, err
		}
		if ok {
			if !sameScheduledRequest(existing, req) {
				return ScheduledMessage{}, false, ErrRandomIDDuplicate
			}
			if err := tx.Commit(); err != nil {
				return ScheduledMessage{}, false, err
			}
			return existing, true, nil
		}
	}
	var count int
	if err := tx.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM scheduled_messages WHERE owner_id=? AND peer_id=? AND state IN (?,?)`,
		req.OwnerID, req.PeerID, ScheduledStatePending, ScheduledStateDispatching).Scan(&count); err != nil {
		return ScheduledMessage{}, false, err
	}
	if count >= maxScheduledPerPeer {
		return ScheduledMessage{}, false, ErrScheduledTooMuch
	}
	var nextID int
	if err := tx.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(scheduled_id),0)+1 FROM scheduled_messages WHERE owner_id=?`,
		req.OwnerID).Scan(&nextID); err != nil {
		return ScheduledMessage{}, false, err
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO scheduled_messages (
			owner_id, scheduled_id, peer_id, random_id, text, silent, reply_to_id,
			reply_peer_id, reply_story_id, quote_text, quote_entities, quote_offset, reply_external,
			reply_media_kind, reply_media_id, reply_media_flags,
			schedule_date, send_when_online, state, created_at, updated_at,
			media_kind, media_id, media_flags, grouped_id, entities,
			fwd_from_id, fwd_from_name, fwd_date, fwd_saved_from_id, fwd_saved_from_msg_id, fwd_saved_out, fwd_source_id,
			fwd_saved_from_uid, fwd_saved_from_name, fwd_saved_date,
			fwd_source_peer_id, fwd_drop_captions, fwd_drop_author, fwd_source_group_id
		) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		req.OwnerID, nextID, req.PeerID, req.RandomID, req.Text, req.Silent,
		req.Reply.MsgID, req.Reply.PeerID, req.Reply.StoryID,
		nullableText(req.Reply.QuoteText), req.Reply.QuoteEntities, req.Reply.QuoteOffset, req.Reply.External,
		req.Reply.MediaKind, req.Reply.MediaID, req.Reply.MediaFlags,
		req.ScheduleDate, req.SendWhenOnline, ScheduledStatePending, req.Date, req.Date,
		req.MediaKind, req.MediaID, req.MediaFlags, req.GroupedID, req.Entities,
		req.Forward.FromID, req.Forward.FromName, req.Forward.Date, req.Forward.SavedFromID, req.Forward.SavedFromMsgID, req.Forward.SavedOut, req.ForwardSourceID,
		req.Forward.SavedFromUserID, req.Forward.SavedFromUserName, req.Forward.SavedDate,
		req.ForwardSourcePeerID, req.ForwardDropCaptions, req.ForwardDropAuthor, req.ForwardSourceGroupID); err != nil {
		return ScheduledMessage{}, false, err
	}
	msg, ok, err := scheduledByIDTx(ctx, tx, req.OwnerID, nextID)
	if err != nil {
		return ScheduledMessage{}, false, err
	}
	if !ok {
		return ScheduledMessage{}, false, fmt.Errorf("create scheduled message: inserted row missing")
	}
	if err := tx.Commit(); err != nil {
		return ScheduledMessage{}, false, err
	}
	return msg, false, nil
}

func (s *Store) ListScheduledMessages(ctx context.Context, ownerID, peerID int64, ids []int, limit int) ([]ScheduledMessage, error) {
	if ownerID == 0 || peerID == 0 {
		return nil, nil
	}
	if limit <= 0 || limit > maxScheduledPerPeer {
		limit = maxScheduledPerPeer
	}
	args := []any{ownerID, peerID, ScheduledStatePending, ScheduledStateDispatching}
	q := `SELECT ` + scheduledMessageColumns + ` FROM scheduled_messages
		WHERE owner_id=? AND peer_id=? AND state IN (?,?)`
	if len(ids) > 0 {
		q += ` AND scheduled_id IN (` + placeholders(len(ids)) + `)`
		for _, id := range ids {
			args = append(args, id)
		}
	}
	q += ` ORDER BY schedule_date, scheduled_id LIMIT ?`
	args = append(args, limit)
	rows, err := s.DB.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanScheduledMessages(rows)
}

func (s *Store) EditScheduledMessage(ctx context.Context, req EditScheduledMessageRequest) (ScheduledMessage, error) {
	if req.OwnerID == 0 || req.PeerID == 0 || req.ID <= 0 || req.Date == 0 {
		return ScheduledMessage{}, ErrScheduledNotFound
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return ScheduledMessage{}, err
	}
	defer tx.Rollback()

	if err := lockUserTx(ctx, tx, req.OwnerID); err != nil {
		return ScheduledMessage{}, err
	}
	current, ok, err := scheduledPendingForUpdateTx(ctx, tx, req.OwnerID, req.PeerID, req.ID)
	if err != nil {
		return ScheduledMessage{}, err
	}
	if !ok {
		return ScheduledMessage{}, ErrScheduledNotFound
	}
	text := current.Text
	entities := current.Entities
	if req.SetText {
		text = req.Text
		entities = req.Entities
	}
	scheduleDate := current.ScheduleDate
	sendWhenOnline := current.SendWhenOnline
	if req.SetScheduleDate {
		scheduleDate = req.ScheduleDate
		sendWhenOnline = req.SendWhenOnline
	}
	// invertValue := 0
	// if req.Invert {
	// 	invertValue = MediaFlagInvert
	// }
	if _, err := tx.ExecContext(ctx,
		`UPDATE scheduled_messages SET text=?, entities=?, schedule_date=?, send_when_online=?, media_flags=(media_flags & ~?) | ?, updated_at=?
		 WHERE owner_id=? AND peer_id=? AND scheduled_id=? AND state=?`,
		text, entities, scheduleDate, sendWhenOnline, req.Flags.Clear, req.Flags.Set, req.Date,
		req.OwnerID, req.PeerID, req.ID, ScheduledStatePending); err != nil {
		return ScheduledMessage{}, err
	}
	msg, ok, err := scheduledByIDTx(ctx, tx, req.OwnerID, req.ID)
	if err != nil {
		return ScheduledMessage{}, err
	}
	if !ok {
		return ScheduledMessage{}, ErrScheduledNotFound
	}
	if err := tx.Commit(); err != nil {
		return ScheduledMessage{}, err
	}
	return msg, nil
}

func (s *Store) DeleteScheduledMessages(ctx context.Context, ownerID, peerID int64, ids []int, date int) ([]ScheduledMessage, error) {
	if ownerID == 0 || peerID == 0 || len(ids) == 0 {
		return nil, nil
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	if err := lockUserTx(ctx, tx, ownerID); err != nil {
		return nil, err
	}
	args := []any{ownerID, peerID, ScheduledStatePending, ScheduledStateDispatching}
	for _, id := range ids {
		args = append(args, id)
	}
	rows, err := tx.QueryContext(ctx,
		`SELECT `+scheduledMessageColumns+` FROM scheduled_messages
		 WHERE owner_id=? AND peer_id=? AND state IN (?,?)
		   AND scheduled_id IN (`+placeholders(len(ids))+`)
		 FOR UPDATE`, args...)
	if err != nil {
		return nil, err
	}
	deleted, err := scanScheduledMessages(rows)
	if err != nil {
		return nil, err
	}
	if len(deleted) == 0 {
		if err := tx.Commit(); err != nil {
			return nil, err
		}
		return nil, nil
	}
	updateArgs := []any{date, ownerID, peerID}
	for _, msg := range deleted {
		updateArgs = append(updateArgs, msg.ID)
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE scheduled_messages SET state=?, updated_at=?
		 WHERE owner_id=? AND peer_id=? AND scheduled_id IN (`+placeholders(len(deleted))+`)`,
		append([]any{ScheduledStateDeleted}, updateArgs...)...); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return deleted, nil
}

func (s *Store) ClaimScheduledMessages(ctx context.Context, ownerID, peerID int64, ids []int, now, leaseUntil int) ([]ScheduledMessage, error) {
	if ownerID == 0 || peerID == 0 || len(ids) == 0 {
		return nil, nil
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	args := []any{ownerID, peerID, ScheduledStatePending, ScheduledStateDispatching, now}
	for _, id := range ids {
		args = append(args, id)
	}
	rows, err := tx.QueryContext(ctx,
		`SELECT `+scheduledMessageColumns+` FROM scheduled_messages
		 WHERE owner_id=? AND peer_id=?
		   AND (state=? OR (state=? AND lease_until<=?))
		   AND scheduled_id IN (`+placeholders(len(ids))+`)
		 FOR UPDATE`, args...)
	if err != nil {
		return nil, err
	}
	claimed, err := scanScheduledMessages(rows)
	if err != nil {
		return nil, err
	}
	if len(claimed) == 0 {
		if err := tx.Commit(); err != nil {
			return nil, err
		}
		return nil, nil
	}
	for i := range claimed {
		if _, err := tx.ExecContext(ctx,
			`UPDATE scheduled_messages SET state=?, lease_until=?, updated_at=?, last_error=''
			 WHERE owner_id=? AND scheduled_id=?`,
			ScheduledStateDispatching, leaseUntil, now, claimed[i].OwnerID, claimed[i].ID); err != nil {
			return nil, err
		}
		claimed[i].State = ScheduledStateDispatching
		claimed[i].LeaseUntil = leaseUntil
		claimed[i].UpdatedAt = now
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return claimed, nil
}

func (s *Store) ClaimDueScheduledMessages(ctx context.Context, now, limit, leaseSeconds int) ([]ScheduledMessage, error) {
	if now <= 0 || limit <= 0 {
		return nil, nil
	}
	if limit > maxScheduledPerPeer {
		limit = maxScheduledPerPeer
	}
	if leaseSeconds <= 0 {
		leaseSeconds = 60
	}
	leaseUntil := now + leaseSeconds
	retryFloor := now - scheduledRetryBackoffSeconds
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx,
		`SELECT `+scheduledMessageColumns+` FROM scheduled_messages
		 WHERE send_when_online=0 AND schedule_date<=?
		   AND ((state=? AND (last_error='' OR updated_at<=?))
		        OR (state=? AND lease_until<=?))
		 ORDER BY schedule_date, owner_id, scheduled_id
		 LIMIT ? FOR UPDATE SKIP LOCKED`,
		now, ScheduledStatePending, retryFloor, ScheduledStateDispatching, now, limit)
	if err != nil {
		return nil, err
	}
	claimed, err := scanScheduledMessages(rows)
	if err != nil {
		return nil, err
	}
	if len(claimed) == 0 {
		if err := tx.Commit(); err != nil {
			return nil, err
		}
		return nil, nil
	}
	for i := range claimed {
		if _, err := tx.ExecContext(ctx,
			`UPDATE scheduled_messages SET state=?, lease_until=?, updated_at=?, last_error=''
			 WHERE owner_id=? AND scheduled_id=?`,
			ScheduledStateDispatching, leaseUntil, now, claimed[i].OwnerID, claimed[i].ID); err != nil {
			return nil, err
		}
		claimed[i].State = ScheduledStateDispatching
		claimed[i].LeaseUntil = leaseUntil
		claimed[i].UpdatedAt = now
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return claimed, nil
}

func (s *Store) ClaimOnlineScheduledMessages(ctx context.Context, peerID int64, now, limit, leaseSeconds int) ([]ScheduledMessage, error) {
	if peerID == 0 || now <= 0 || limit <= 0 {
		return nil, nil
	}
	if limit > maxScheduledPerPeer {
		limit = maxScheduledPerPeer
	}
	if leaseSeconds <= 0 {
		leaseSeconds = 60
	}
	leaseUntil := now + leaseSeconds
	retryFloor := now - scheduledRetryBackoffSeconds
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx,
		`SELECT `+scheduledMessageColumns+` FROM scheduled_messages
		 WHERE send_when_online=1 AND peer_id=?
		   AND ((state=? AND (last_error='' OR updated_at<=?))
		        OR (state=? AND lease_until<=?))
		 ORDER BY created_at, owner_id, scheduled_id
		 LIMIT ? FOR UPDATE SKIP LOCKED`,
		peerID, ScheduledStatePending, retryFloor, ScheduledStateDispatching, now, limit)
	if err != nil {
		return nil, err
	}
	claimed, err := scanScheduledMessages(rows)
	if err != nil {
		return nil, err
	}
	if len(claimed) == 0 {
		if err := tx.Commit(); err != nil {
			return nil, err
		}
		return nil, nil
	}
	for i := range claimed {
		if _, err := tx.ExecContext(ctx,
			`UPDATE scheduled_messages SET state=?, lease_until=?, updated_at=?, last_error=''
			 WHERE owner_id=? AND scheduled_id=?`,
			ScheduledStateDispatching, leaseUntil, now, claimed[i].OwnerID, claimed[i].ID); err != nil {
			return nil, err
		}
		claimed[i].State = ScheduledStateDispatching
		claimed[i].LeaseUntil = leaseUntil
		claimed[i].UpdatedAt = now
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return claimed, nil
}

func (s *Store) ScheduledOnlinePeerIDs(ctx context.Context, afterPeerID int64, limit int) ([]int64, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.DB.QueryContext(ctx,
		`SELECT DISTINCT peer_id FROM scheduled_messages
		 WHERE send_when_online=1 AND state IN (?,?) AND peer_id>?
		 ORDER BY peer_id LIMIT ?`,
		ScheduledStatePending, ScheduledStateDispatching, afterPeerID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

func (s *Store) MarkScheduledMessageSent(ctx context.Context, ownerID int64, id int, sentMsgID int64, date int) error {
	if ownerID == 0 || id <= 0 {
		return nil
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := lockUserTx(ctx, tx, ownerID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE scheduled_messages SET state=?, sent_msg_id=?, lease_until=0, updated_at=?
		 WHERE owner_id=? AND scheduled_id=?`,
		ScheduledStateSent, sentMsgID, date, ownerID, id); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) ReleaseScheduledMessage(ctx context.Context, ownerID int64, id int, errText string, date int) error {
	if ownerID == 0 || id <= 0 {
		return nil
	}
	if len(errText) > 255 {
		errText = truncateRunes(errText, 255)
	}
	_, err := s.DB.ExecContext(ctx,
		`UPDATE scheduled_messages SET state=?, lease_until=0, last_error=?, updated_at=?
		 WHERE owner_id=? AND scheduled_id=? AND state=?`,
		ScheduledStatePending, errText, date, ownerID, id, ScheduledStateDispatching)
	return err
}

func sameScheduledRequest(m ScheduledMessage, req CreateScheduledMessageRequest) bool {
	return m.PeerID == req.PeerID &&
		m.Text == req.Text &&
		m.Silent == req.Silent &&
		m.Reply.Equal(req.Reply) &&
		m.Forward.Equal(req.Forward) &&
		m.ForwardSourceID == req.ForwardSourceID &&
		m.ForwardSourcePeerID == req.ForwardSourcePeerID && m.ForwardDropCaptions == req.ForwardDropCaptions &&
		m.ForwardDropAuthor == req.ForwardDropAuthor && m.ForwardSourceGroupID == req.ForwardSourceGroupID &&
		m.ScheduleDate == req.ScheduleDate &&
		m.SendWhenOnline == req.SendWhenOnline &&
		m.MediaKind == req.MediaKind &&
		m.MediaID == req.MediaID &&
		m.MediaFlags == req.MediaFlags &&
		m.GroupedID == req.GroupedID &&
		bytes.Equal(m.Entities, req.Entities)
}

func truncateRunes(s string, n int) string {
	if n <= 0 {
		return ""
	}
	runes := []rune(s)
	if len(runes) <= n {
		return s
	}
	return string(runes[:n])
}

func lockUserTx(ctx context.Context, tx *sql.Tx, userID int64) error {
	var id int64
	err := tx.QueryRowContext(ctx, `SELECT id FROM users WHERE id=? FOR UPDATE`, userID).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrScheduledOwner
	}
	return err
}

func scheduledByRandomTx(ctx context.Context, tx *sql.Tx, ownerID, randomID int64) (ScheduledMessage, bool, error) {
	row := tx.QueryRowContext(ctx,
		`SELECT `+scheduledMessageColumns+` FROM scheduled_messages
		 WHERE owner_id=? AND random_id=? AND random_id<>0 AND state IN (?,?)
		 ORDER BY scheduled_id LIMIT 1`,
		ownerID, randomID, ScheduledStatePending, ScheduledStateDispatching)
	msg, err := scanScheduledMessage(row)
	if err == nil {
		return msg, true, nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return ScheduledMessage{}, false, nil
	}
	return ScheduledMessage{}, false, err
}

func (s *Store) CountActiveScheduled(ctx context.Context, ownerID, peerID int64) (int, error) {
	var n int
	err := s.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM scheduled_messages WHERE owner_id=? AND peer_id=? AND state IN (?,?)`,
		ownerID, peerID, ScheduledStatePending, ScheduledStateDispatching).Scan(&n)
	return n, err
}

func (s *Store) FindScheduledByRandomID(ctx context.Context, ownerID, randomID int64) (ScheduledMessage, bool, error) {
	if ownerID == 0 || randomID == 0 {
		return ScheduledMessage{}, false, nil
	}
	row := s.DB.QueryRowContext(ctx,
		`SELECT `+scheduledMessageColumns+` FROM scheduled_messages
		 WHERE owner_id=? AND random_id=? AND random_id<>0 AND state IN (?,?)
		 ORDER BY scheduled_id LIMIT 1`,
		ownerID, randomID, ScheduledStatePending, ScheduledStateDispatching)
	msg, err := scanScheduledMessage(row)
	if err == nil {
		return msg, true, nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return ScheduledMessage{}, false, nil
	}
	return ScheduledMessage{}, false, err
}

func (s *Store) FindScheduledByRandomIDs(ctx context.Context, ownerID int64, randomIDs []int64) (map[int64]ScheduledMessage, error) {
	out := make(map[int64]ScheduledMessage, len(randomIDs))
	if ownerID == 0 || len(randomIDs) == 0 {
		return out, nil
	}
	args := make([]any, 0, len(randomIDs)+3)
	args = append(args, ownerID, ScheduledStatePending, ScheduledStateDispatching)
	ph := make([]string, 0, len(randomIDs))
	seen := make(map[int64]bool, len(randomIDs))
	for _, id := range randomIDs {
		if id == 0 || seen[id] {
			continue
		}
		seen[id] = true
		ph = append(ph, "?")
		args = append(args, id)
	}
	if len(ph) == 0 {
		return out, nil
	}
	rows, err := s.DB.QueryContext(ctx,
		`SELECT `+scheduledMessageColumns+` FROM scheduled_messages
		 WHERE owner_id=? AND state IN (?,?) AND random_id<>0 AND random_id IN (`+strings.Join(ph, ",")+`)
		 ORDER BY scheduled_id`, args...)
	if err != nil {
		return nil, err
	}
	msgs, err := scanScheduledMessages(rows)
	if err != nil {
		return nil, err
	}
	for i := range msgs {
		if _, ok := out[msgs[i].RandomID]; !ok {
			out[msgs[i].RandomID] = msgs[i]
		}
	}
	return out, nil
}

func scheduledByIDTx(ctx context.Context, tx *sql.Tx, ownerID int64, id int) (ScheduledMessage, bool, error) {
	row := tx.QueryRowContext(ctx,
		`SELECT `+scheduledMessageColumns+` FROM scheduled_messages WHERE owner_id=? AND scheduled_id=?`,
		ownerID, id)
	msg, err := scanScheduledMessage(row)
	if err == nil {
		return msg, true, nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return ScheduledMessage{}, false, nil
	}
	return ScheduledMessage{}, false, err
}

func scheduledPendingForUpdateTx(ctx context.Context, tx *sql.Tx, ownerID, peerID int64, id int) (ScheduledMessage, bool, error) {
	row := tx.QueryRowContext(ctx,
		`SELECT `+scheduledMessageColumns+` FROM scheduled_messages
		 WHERE owner_id=? AND peer_id=? AND scheduled_id=? AND state=?
		 FOR UPDATE`, ownerID, peerID, id, ScheduledStatePending)
	msg, err := scanScheduledMessage(row)
	if err == nil {
		return msg, true, nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return ScheduledMessage{}, false, nil
	}
	return ScheduledMessage{}, false, err
}

func scanScheduledMessages(rows *sql.Rows) ([]ScheduledMessage, error) {
	defer rows.Close()
	var out []ScheduledMessage
	for rows.Next() {
		msg, err := scanScheduledMessage(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, msg)
	}
	return out, rows.Err()
}

func scanScheduledMessage(scanner interface{ Scan(...any) error }) (ScheduledMessage, error) {
	var msg ScheduledMessage
	var silent, sendWhenOnline, savedOut, dropCaptions, dropAuthor int
	var quote sql.NullString
	if err := scanner.Scan(
		&msg.OwnerID, &msg.ID, &msg.PeerID, &msg.RandomID, &msg.Text, &silent,
		&msg.Reply.MsgID, &msg.Reply.PeerID, &msg.Reply.StoryID,
		&quote, &msg.Reply.QuoteEntities, &msg.Reply.QuoteOffset, &msg.Reply.External,
		&msg.Reply.MediaKind, &msg.Reply.MediaID, &msg.Reply.MediaFlags,
		&msg.ScheduleDate, &sendWhenOnline, &msg.State, &msg.SentMsgID, &msg.LeaseUntil, &msg.LastError,
		&msg.CreatedAt, &msg.UpdatedAt, &msg.MediaKind, &msg.MediaID, &msg.MediaFlags, &msg.GroupedID, &msg.Entities,
		&msg.Forward.FromID, &msg.Forward.FromName, &msg.Forward.Date, &msg.Forward.SavedFromID, &msg.Forward.SavedFromMsgID, &savedOut, &msg.ForwardSourceID,
		&msg.Forward.SavedFromUserID, &msg.Forward.SavedFromUserName, &msg.Forward.SavedDate,
		&msg.ForwardSourcePeerID, &dropCaptions, &dropAuthor, &msg.ForwardSourceGroupID,
	); err != nil {
		return ScheduledMessage{}, err
	}
	msg.Reply.QuoteText = quote.String
	msg.Forward.SavedOut = savedOut != 0
	msg.ForwardDropCaptions = dropCaptions != 0
	msg.ForwardDropAuthor = dropAuthor != 0
	msg.Silent = silent != 0
	msg.SendWhenOnline = sendWhenOnline != 0
	return msg, nil
}

func placeholders(n int) string {
	if n <= 0 {
		return ""
	}
	return strings.TrimSuffix(strings.Repeat("?,", n), ",")
}
