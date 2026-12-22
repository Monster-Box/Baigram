package database

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/go-sql-driver/mysql"
)

var ErrRandomIDDuplicate = errors.New("random id duplicate")

type MessageForward struct {
	FromID            int64
	FromName          string
	Date              int
	SavedFromID       int64
	SavedFromMsgID    int64
	SavedOut          bool
	SavedFromUserID   int64
	SavedFromUserName string
	SavedDate         int
}

func (f MessageForward) Empty() bool {
	return f.FromID == 0 && f.FromName == "" && f.Date == 0 && f.SavedFromID == 0 && f.SavedFromMsgID == 0 && !f.SavedOut && f.SavedFromUserID == 0 && f.SavedFromUserName == "" && f.SavedDate == 0
}

func (f MessageForward) Equal(o MessageForward) bool {
	return f == o
}

type Message struct {
	ID                   int64
	FromID               int64
	ToID                 int64
	Text                 string
	Date                 int
	Silent               bool
	RandomID             int64
	ServiceAction        int
	ActionInt            int32
	ActionLong           int64
	Reply                ReplyInfo
	Forward              MessageForward
	ForwardSourceID      int64
	ForwardSourcePeerID  int64
	ForwardDropCaptions  bool
	ForwardDropAuthor    bool
	ForwardSourceGroupID int64
	MediaKind            string
	MediaID              int64
	MediaFlags           int
	GroupedID            int64
	Entities             []byte
	EditDate             int
}

type SendMessageRequest struct {
	FromID               int64
	ToID                 int64
	Text                 string
	Date                 int
	Silent               bool
	Reply                ReplyInfo
	Forward              MessageForward
	ForwardSourceID      int64
	ForwardSourcePeerID  int64
	ForwardDropCaptions  bool
	ForwardDropAuthor    bool
	ForwardSourceGroupID int64
	RandomID             int64
	MediaKind            string
	MediaID              int64
	MediaFlags           int
	GroupedID            int64
	Entities             []byte
}

func (s *Store) SendMessage(ctx context.Context, fromID, toID int64, text string, date int) (*Message, error) {
	msg, _, err := s.SendMessageEx(ctx, SendMessageRequest{FromID: fromID, ToID: toID, Text: text, Date: date})
	return msg, err
}

func (s *Store) SendMessageEx(ctx context.Context, req SendMessageRequest) (*Message, bool, error) {
	msg, dup, _, _, err := s.SendMessageExPts(ctx, req)
	return msg, dup, err
}

func (s *Store) SendMessageExPts(ctx context.Context, req SendMessageRequest) (*Message, bool, int, int, error) {
	if req.RandomID != 0 {
		existing, ok, err := s.messageByRandomID(ctx, req.FromID, req.RandomID)
		if err != nil {
			return nil, false, 0, 0, err //pts may be must 0
		}
		if ok {
			if !sameSendRequest(existing, req) {
				return nil, false, 0, 0, ErrRandomIDDuplicate
			}
			return existing, true, 0, 0, nil
		}
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, false, 0, 0, err
	}
	defer tx.Rollback()

	var randomArg any
	if req.RandomID != 0 {
		randomArg = req.RandomID
	}
	res, err := tx.ExecContext(ctx,
		`INSERT INTO messages (from_id, to_id, text, date, silent, reply_to_id, reply_peer_id, reply_story_id,
			quote_text, quote_entities, quote_offset, reply_external, reply_media_kind, reply_media_id, reply_media_flags,
			random_id, media_kind, media_id, media_flags, grouped_id, entities,
			fwd_from_id, fwd_from_name, fwd_date, fwd_saved_from_id, fwd_saved_from_msg_id, fwd_saved_out, fwd_source_id,
			fwd_saved_from_uid, fwd_saved_from_name, fwd_saved_date,
			fwd_source_peer_id, fwd_drop_captions, fwd_drop_author, fwd_source_group_id)
		 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		req.FromID, req.ToID, req.Text, req.Date, req.Silent,
		req.Reply.MsgID, req.Reply.PeerID, req.Reply.StoryID,
		nullableText(req.Reply.QuoteText), req.Reply.QuoteEntities, req.Reply.QuoteOffset, req.Reply.External,
		req.Reply.MediaKind, req.Reply.MediaID, req.Reply.MediaFlags,
		randomArg, req.MediaKind, req.MediaID, req.MediaFlags, req.GroupedID, req.Entities,
		req.Forward.FromID, req.Forward.FromName, req.Forward.Date, req.Forward.SavedFromID, req.Forward.SavedFromMsgID, req.Forward.SavedOut, req.ForwardSourceID,
		req.Forward.SavedFromUserID, req.Forward.SavedFromUserName, req.Forward.SavedDate,
		req.ForwardSourcePeerID, req.ForwardDropCaptions, req.ForwardDropAuthor, req.ForwardSourceGroupID)
	if err != nil {
		_ = tx.Rollback()
		var me *mysql.MySQLError
		if errors.As(err, &me) && me.Number == 1062 && req.RandomID != 0 {
			existing, ok, qerr := s.messageByRandomID(ctx, req.FromID, req.RandomID)
			if qerr != nil {
				return nil, false, 0, 0, qerr
			}
			if ok {
				if !sameSendRequest(existing, req) {
					return nil, false, 0, 0, ErrRandomIDDuplicate
				}
				return existing, true, 0, 0, nil
			}
		}
		return nil, false, 0, 0, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return nil, false, 0, 0, err
	}
	firstID, secondID := req.FromID, req.ToID
	if secondID != firstID && secondID < firstID {
		firstID, secondID = secondID, firstID
	}
	firstPts, err := nextPtsTx(ctx, tx, firstID, req.Date)
	if err != nil {
		return nil, false, 0, 0, err
	}
	secondPts := 0
	if secondID != firstID {
		secondPts, err = nextPtsTx(ctx, tx, secondID, req.Date)
		if err != nil {
			return nil, false, 0, 0, err
		}
	}
	senderPts, peerPts := firstPts, secondPts
	if req.FromID != firstID {
		senderPts, peerPts = secondPts, firstPts
	}
	if err := appendUpdateTx(ctx, tx, req.FromID, senderPts, req.Date, UpdateKindNewMessage, id, req.ToID); err != nil {
		return nil, false, 0, 0, err
	}
	if req.ToID != req.FromID {
		if err := appendUpdateTx(ctx, tx, req.ToID, peerPts, req.Date, UpdateKindNewMessage, id, req.FromID); err != nil {
			return nil, false, 0, 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, false, 0, 0, err
	}
	return &Message{
		ID: id, FromID: req.FromID, ToID: req.ToID, Text: req.Text,
		Date: req.Date, Silent: req.Silent, RandomID: req.RandomID, Reply: req.Reply, Forward: req.Forward,
		ForwardSourceID:      req.ForwardSourceID,
		ForwardSourcePeerID:  req.ForwardSourcePeerID,
		ForwardDropCaptions:  req.ForwardDropCaptions,
		ForwardDropAuthor:    req.ForwardDropAuthor,
		ForwardSourceGroupID: req.ForwardSourceGroupID,
		MediaKind:            req.MediaKind, MediaID: req.MediaID, MediaFlags: req.MediaFlags, GroupedID: req.GroupedID,
		Entities: req.Entities,
	}, false, senderPts, peerPts, nil
}

func sameSendRequest(m *Message, req SendMessageRequest) bool {
	return m.ToID == req.ToID && m.Text == req.Text && m.Silent == req.Silent &&
		m.Reply.Equal(req.Reply) && m.Forward.Equal(req.Forward) && m.ForwardSourceID == req.ForwardSourceID &&
		m.ForwardSourcePeerID == req.ForwardSourcePeerID && m.ForwardDropCaptions == req.ForwardDropCaptions &&
		m.ForwardDropAuthor == req.ForwardDropAuthor && m.ForwardSourceGroupID == req.ForwardSourceGroupID &&
		m.MediaKind == req.MediaKind &&
		m.MediaID == req.MediaID && m.MediaFlags == req.MediaFlags && m.GroupedID == req.GroupedID &&
		bytes.Equal(m.Entities, req.Entities)
}

func (s *Store) messageByRandomID(ctx context.Context, fromID, randomID int64) (*Message, bool, error) {
	row := s.DB.QueryRowContext(ctx,
		`SELECT `+messageCols+` FROM messages WHERE from_id=? AND random_id=? LIMIT 1`, fromID, randomID)
	m, err := scanMessage(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return m, true, nil
}

func (s *Store) MessageHiddenFor(ctx context.Context, userID, msgID int64) (bool, error) {
	var found int
	err := s.DB.QueryRowContext(ctx,
		`SELECT 1 FROM message_hidden WHERE user_id=? AND message_id=? LIMIT 1`, userID, msgID).Scan(&found)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func (s *Store) FindMessageByRandomID(ctx context.Context, fromID, randomID int64) (*Message, bool, error) {
	if fromID == 0 || randomID == 0 {
		return nil, false, nil
	}
	return s.messageByRandomID(ctx, fromID, randomID)
}

func (s *Store) FindMessagesByRandomIDs(ctx context.Context, fromID int64, randomIDs []int64) (map[int64]*Message, error) {
	out := make(map[int64]*Message, len(randomIDs))
	if fromID == 0 || len(randomIDs) == 0 {
		return out, nil
	}
	args := make([]any, 0, len(randomIDs)+1)
	args = append(args, fromID)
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
		`SELECT `+messageCols+` FROM messages WHERE from_id=? AND random_id IN (`+strings.Join(ph, ",")+`)`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	msgs, err := scanMessages(rows)
	if err != nil {
		return nil, err
	}
	for i := range msgs {
		out[msgs[i].RandomID] = &msgs[i]
	}
	return out, nil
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
		`SELECT `+messageCols+` FROM messages
		 WHERE (from_id=? OR to_id=?) AND id > ? ORDER BY id LIMIT ?`,
		userID, userID, pts, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMessages(rows)
}

func (s *Store) GetDialogs(ctx context.Context, userID int64, limit int) ([]Message, error) {
	return s.GetDialogsPage(ctx, userID, 0, 0, limit)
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
	q := `SELECT ` + messageCols + ` FROM messages m
		WHERE ((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?))` + hiddenFilter
	args := []any{userID, peerID, peerID, userID, userID}
	if upper > 0 {
		q += ` AND m.id < ?`
		args = append(args, upper)
	}
	q += ` ORDER BY m.id DESC LIMIT ? OFFSET ?`
	args = append(args, limit, skip)
	rows, err := s.DB.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMessages(rows)
}

func (s *Store) historyForward(ctx context.Context, userID, peerID int64, offsetID, count int, inclusive bool) ([]Message, error) {
	q := `SELECT ` + messageCols + ` FROM messages m
		WHERE ((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?))` + hiddenFilter
	args := []any{userID, peerID, peerID, userID, userID}
	if offsetID > 0 {
		if inclusive {
			q += ` AND m.id >= ?`
		} else {
			q += ` AND m.id > ?`
		}
		args = append(args, offsetID)
	}
	q += ` ORDER BY m.id ASC LIMIT ?`
	args = append(args, count)
	rows, err := s.DB.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMessages(rows)
}

func scanMessage(scanner interface{ Scan(...any) error }) (*Message, error) {
	var m Message
	var rid sql.NullInt64
	var quote sql.NullString
	var savedOut, dropCaptions, dropAuthor int
	if err := scanner.Scan(
		&m.ID, &m.FromID, &m.ToID, &m.Text, &m.Date, &m.ServiceAction,
		&m.ActionInt, &m.ActionLong,
		&m.Reply.MsgID, &m.Reply.PeerID, &m.Reply.StoryID,
		&quote, &m.Reply.QuoteEntities, &m.Reply.QuoteOffset, &m.Reply.External,
		&m.Reply.MediaKind, &m.Reply.MediaID, &m.Reply.MediaFlags,
		&m.Silent, &rid, &m.MediaKind, &m.MediaID, &m.MediaFlags, &m.GroupedID, &m.Entities, &m.EditDate,
		&m.Forward.FromID, &m.Forward.FromName, &m.Forward.Date, &m.Forward.SavedFromID, &m.Forward.SavedFromMsgID, &savedOut, &m.ForwardSourceID,
		&m.Forward.SavedFromUserID, &m.Forward.SavedFromUserName, &m.Forward.SavedDate,
		&m.ForwardSourcePeerID, &dropCaptions, &dropAuthor, &m.ForwardSourceGroupID,
	); err != nil {
		return nil, err
	}
	m.RandomID = rid.Int64
	m.Reply.QuoteText = quote.String
	m.Forward.SavedOut = savedOut != 0
	m.ForwardDropCaptions = dropCaptions != 0
	m.ForwardDropAuthor = dropAuthor != 0
	return &m, nil
}

func nullableText(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func scanMessages(rows *sql.Rows) ([]Message, error) {
	var out []Message
	for rows.Next() {
		m, err := scanMessage(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *m)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

type ServiceMessageRequest struct {
	FromID     int64
	ToID       int64
	Text       string
	Action     int
	ActionInt  int32
	ActionLong int64
	MediaKind  string
	MediaID    int64
	ReplyTo    int64
	Date       int
}

func (s *Store) AddServiceMessage(ctx context.Context, fromID, toID int64, action int, replyTo int64, date int) (*Message, int, int, error) {
	return s.AddServiceMessageEx(ctx, ServiceMessageRequest{
		FromID: fromID, ToID: toID, Action: action, ReplyTo: replyTo, Date: date,
	})
}

func (s *Store) AddServiceMessageEx(ctx context.Context, req ServiceMessageRequest) (*Message, int, int, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, 0, 0, err
	}
	defer tx.Rollback()

	res, err := tx.ExecContext(ctx,
		`INSERT INTO messages (from_id, to_id, text, date, service_action, action_int, action_long, media_kind, media_id, reply_to_id)
		 VALUES (?,?,?,?,?,?,?,?,?,?)`,
		req.FromID, req.ToID, req.Text, req.Date, req.Action, req.ActionInt, req.ActionLong, req.MediaKind, req.MediaID, req.ReplyTo)
	if err != nil {
		return nil, 0, 0, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return nil, 0, 0, err
	}
	firstID, secondID := req.FromID, req.ToID
	if secondID != firstID && secondID < firstID {
		firstID, secondID = secondID, firstID
	}
	firstPts, err := nextPtsTx(ctx, tx, firstID, req.Date)
	if err != nil {
		return nil, 0, 0, err
	}
	secondPts := 0
	if secondID != firstID {
		secondPts, err = nextPtsTx(ctx, tx, secondID, req.Date)
		if err != nil {
			return nil, 0, 0, err
		}
	}
	fromPts, toPts := firstPts, secondPts
	if req.FromID != firstID {
		fromPts, toPts = secondPts, firstPts
	}
	if err := appendUpdateTx(ctx, tx, req.FromID, fromPts, req.Date, UpdateKindNewMessage, id, req.ToID); err != nil {
		return nil, 0, 0, err
	}
	if req.ToID != req.FromID {
		if err := appendUpdateTx(ctx, tx, req.ToID, toPts, req.Date, UpdateKindNewMessage, id, req.FromID); err != nil {
			return nil, 0, 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, 0, 0, err
	}
	return &Message{
		ID: id, FromID: req.FromID, ToID: req.ToID, Text: req.Text, Date: req.Date,
		ServiceAction: req.Action, ActionInt: req.ActionInt, ActionLong: req.ActionLong,
		MediaKind: req.MediaKind, MediaID: req.MediaID, Reply: ReplyInfo{MsgID: req.ReplyTo},
	}, fromPts, toPts, nil
}

func (s *Store) GetMessageInConv(ctx context.Context, userID, peerID, msgID int64) (*Message, error) {
	row := s.DB.QueryRowContext(ctx,
		`SELECT `+messageCols+` FROM messages m
		 WHERE m.id=? AND ((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?))`+hiddenFilter,
		msgID, userID, peerID, peerID, userID, userID)
	return scanMessage(row)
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
	args = append(args, userID, userID, userID)
	q := `SELECT ` + messageCols + ` FROM messages m
		WHERE m.id IN (` + strings.Join(ph, ",") + `) AND (m.from_id=? OR m.to_id=?)` + hiddenFilter + ` ORDER BY m.id`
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
	// Service messages store JSON/text payloads (theme, wallpaper, etc.) in
	// messages.text; they must never surface in message search results.
	base += ` WHERE ((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?))` + hiddenFilter + ` AND m.service_action=0`
	args = append(args, userID, peerID, peerID, userID, userID)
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
	q := `SELECT ` + messageColsM + base + ` ORDER BY m.id DESC LIMIT ?`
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
