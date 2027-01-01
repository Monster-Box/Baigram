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
	TTLPeriod            int
	// ReplyMarkup is the JSON-encoded database.ReplyMarkup attached to the
	// message (inline keyboard buttons); nil when the message has none.
	ReplyMarkup []byte
}

// InlineButton is one inline keyboard button stored in Message.ReplyMarkup.
type InlineButton struct {
	Text string `json:"text"`
	Data string `json:"data"`
}

// ReplyMarkup is the JSON payload persisted in messages.reply_markup.
type ReplyMarkup struct {
	Inline [][]InlineButton `json:"inline,omitempty"`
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
	TTLPeriod            int
	// ReplyMarkup, when non-nil, is the JSON-encoded database.ReplyMarkup
	// attached to the message (inline keyboard buttons).
	ReplyMarkup []byte
	// AutoTTLAction, when non-zero, enables applying the participants' default
	// history TTL to a brand-new conversation: the TTL is frozen and a
	// messageActionSetMessagesTTL service message (with this action) is
	// inserted in the same transaction before this message.
	AutoTTLAction int
	// VisibleForAuthKeys, when non-nil, restricts the message to the listed
	// session auth keys: every other device, including ones that log in later,
	// never sees it (e.g. the New Login notice, visible only to devices that
	// were already authorized before that login). The list must be non-empty
	// and must include the sender's own auth key; an empty non-nil list writes
	// no restriction rows and therefore falls back to visible-to-all.
	VisibleForAuthKeys []string
}

// SendMessageResult carries the persisted message plus any auto-TTL service
// message created atomically with it.
type SendMessageResult struct {
	Message          *Message
	Dup              bool
	SenderPts        int
	PeerPts          int
	AutoTTL          *Message
	AutoTTLSenderPts int
	AutoTTLPeerPts   int
}

func (s *Store) SendMessage(ctx context.Context, fromID, toID int64, text string, date int) (*Message, error) {
	msg, _, err := s.SendMessageEx(ctx, SendMessageRequest{FromID: fromID, ToID: toID, Text: text, Date: date})
	return msg, err
}

func (s *Store) SendMessageEx(ctx context.Context, req SendMessageRequest) (*Message, bool, error) {
	res, err := s.SendMessageExPts(ctx, req)
	if err != nil {
		return nil, false, err
	}
	return res.Message, res.Dup, nil
}

func (s *Store) SendMessageExPts(ctx context.Context, req SendMessageRequest) (*SendMessageResult, error) {
	var res *SendMessageResult
	err := retryOnLockConflict(ctx, 3, func() error {
		var e error
		res, e = s.sendMessageExPtsOnce(ctx, req)
		return e
	})
	if err != nil {
		return nil, err
	}
	return res, nil
}

func (s *Store) sendMessageExPtsOnce(ctx context.Context, req SendMessageRequest) (*SendMessageResult, error) {
	if s.sendCh != nil {
		return s.sendMessageExPtsBatched(ctx, req)
	}
	if req.RandomID != 0 {
		existing, ok, err := s.messageByRandomID(ctx, req.FromID, req.RandomID)
		if err != nil {
			return nil, err
		}
		if ok {
			if !sameSendRequest(existing, req) {
				return nil, ErrRandomIDDuplicate
			}
			return &SendMessageResult{Message: existing, Dup: true}, nil
		}
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	resolved, err := s.sendMessageExPtsTx(ctx, tx, req)
	if err != nil {
		var me *mysql.MySQLError
		if errors.As(err, &me) && me.Number == 1062 && req.RandomID != 0 {
			existing, ok, qerr := s.messageByRandomID(ctx, req.FromID, req.RandomID)
			if qerr != nil {
				return nil, qerr
			}
			if ok {
				if !sameSendRequest(existing, req) {
					return nil, ErrRandomIDDuplicate
				}
				return &SendMessageResult{Message: existing, Dup: true}, nil
			}
		}
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return resolved, nil
}

// sendMessageExPtsTx performs one send inside an existing transaction. It does
// not commit; callers either commit alone or group-commit several sends.
func (s *Store) sendMessageExPtsTx(ctx context.Context, tx *sql.Tx, req SendMessageRequest) (*SendMessageResult, error) {
	resolved := &SendMessageResult{}
	ttlPeriod := req.TTLPeriod
	if isBasicGroupPeerID(req.ToID) {
		if ttlPeriod <= 0 {
			if err := tx.QueryRowContext(ctx, `SELECT ttl_period FROM basic_groups WHERE id=?`, req.ToID).Scan(&ttlPeriod); err != nil && !errors.Is(err, sql.ErrNoRows) {
				return nil, err
			}
		}
	} else if ttlPeriod <= 0 {
		period, found, err := chatHistoryTTLTx(ctx, tx, req.FromID, req.ToID)
		if err != nil {
			return nil, err
		}
		ttlPeriod = period
		if !found && req.AutoTTLAction != 0 && req.FromID != req.ToID {
			// Default TTL only applies to brand-new conversations. Check the
			// participants' defaults first so the common no-default case never
			// scans the conversation history.
			senderDefault, err := userDefaultHistoryTTLTx(ctx, tx, req.FromID)
			if err != nil {
				return nil, err
			}
			recipientDefault := 0
			if senderDefault <= 0 {
				recipientDefault, err = userDefaultHistoryTTLTx(ctx, tx, req.ToID)
				if err != nil {
					return nil, err
				}
			}
			if senderDefault > 0 || recipientDefault > 0 {
				empty, err := conversationEmptyTx(ctx, tx, req.FromID, req.ToID)
				if err != nil {
					return nil, err
				}
				if empty {
					period := senderDefault
					autoFrom := req.FromID
					if period <= 0 {
						period = recipientDefault
						autoFrom = req.ToID
					}
					claimed, err := claimNewChatTTLTx(ctx, tx, req.FromID, req.ToID, period)
					if err != nil {
						return nil, err
					}
					if claimed {
						ttlPeriod = period
						resolved.AutoTTL, resolved.AutoTTLSenderPts, resolved.AutoTTLPeerPts, err = addServiceMessageTx(ctx, tx, ServiceMessageRequest{
							FromID:     req.FromID,
							ToID:       req.ToID,
							Action:     req.AutoTTLAction,
							ActionInt:  int32(period),
							ActionLong: autoFrom,
							Date:       req.Date,
							NoTTL:      true,
						})
						if err != nil {
							return nil, err
						}
					} else {
						// Another concurrent first send won the claim; use its TTL
						// and do not emit a second service message. Read with a
						// locking read: the plain read above used the transaction's
						// older snapshot, which may predate the winner's commit.
						period, _, err := chatHistoryTTLLockTx(ctx, tx, req.FromID, req.ToID)
						if err != nil {
							return nil, err
						}
						ttlPeriod = period
					}
				}
			}
		}
	}
	if isOfficialConversation(req.FromID, req.ToID) {
		ttlPeriod = 0
	}
	expiresAt := 0
	if ttlPeriod > 0 {
		expiresAt = req.Date + ttlPeriod
	}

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
			fwd_source_peer_id, fwd_drop_captions, fwd_drop_author, fwd_source_group_id, ttl_period, expires_at, reply_markup)
		 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		req.FromID, req.ToID, req.Text, req.Date, req.Silent,
		req.Reply.MsgID, req.Reply.PeerID, req.Reply.StoryID,
		nullableText(req.Reply.QuoteText), req.Reply.QuoteEntities, req.Reply.QuoteOffset, req.Reply.External,
		req.Reply.MediaKind, req.Reply.MediaID, req.Reply.MediaFlags,
		randomArg, req.MediaKind, req.MediaID, req.MediaFlags, req.GroupedID, req.Entities,
		req.Forward.FromID, req.Forward.FromName, req.Forward.Date, req.Forward.SavedFromID, req.Forward.SavedFromMsgID, req.Forward.SavedOut, req.ForwardSourceID,
		req.Forward.SavedFromUserID, req.Forward.SavedFromUserName, req.Forward.SavedDate,
		req.ForwardSourcePeerID, req.ForwardDropCaptions, req.ForwardDropAuthor, req.ForwardSourceGroupID, ttlPeriod, expiresAt,
		nullableBytes(req.ReplyMarkup))
	if err != nil {
		return nil, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return nil, err
	}
	for _, rawKey := range req.VisibleForAuthKeys {
		key := strings.ToLower(strings.TrimSpace(rawKey))
		if key == "" {
			continue
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT IGNORE INTO message_auth_key_visible (message_id, auth_key_id) VALUES (?,?)`, id, key); err != nil {
			return nil, err
		}
	}
	senderPts, peerPts, err := allocateMessagePtsTx(ctx, tx, req.FromID, req.ToID, id, req.Date)
	if err != nil {
		return nil, err
	}
	resolved.Message = &Message{
		ID: id, FromID: req.FromID, ToID: req.ToID, Text: req.Text,
		Date: req.Date, Silent: req.Silent, RandomID: req.RandomID, Reply: req.Reply, Forward: req.Forward,
		ForwardSourceID:      req.ForwardSourceID,
		ForwardSourcePeerID:  req.ForwardSourcePeerID,
		ForwardDropCaptions:  req.ForwardDropCaptions,
		ForwardDropAuthor:    req.ForwardDropAuthor,
		ForwardSourceGroupID: req.ForwardSourceGroupID,
		MediaKind:            req.MediaKind, MediaID: req.MediaID, MediaFlags: req.MediaFlags, GroupedID: req.GroupedID,
		Entities: req.Entities, TTLPeriod: ttlPeriod, ReplyMarkup: req.ReplyMarkup,
	}
	resolved.SenderPts = senderPts
	resolved.PeerPts = peerPts
	return resolved, nil
}

// allocateMessagePtsTx allocates pts and appends the NewMessage update for the
// sender and the peer. A basic group peer is a chat, not a user: its members
// receive their own pts rows separately, so no row is written for the negative
// chat id. It returns the sender pts and the peer pts (0 for group peers).
func allocateMessagePtsTx(ctx context.Context, tx *sql.Tx, fromID, toID, messageID int64, date int) (int, int, error) {
	groupPeer := isBasicGroupPeerID(toID)
	firstID, secondID := fromID, toID
	if groupPeer {
		secondID = 0
	}
	if secondID != 0 && secondID != firstID && secondID < firstID {
		firstID, secondID = secondID, firstID
	}
	firstPts, err := nextPtsTx(ctx, tx, firstID, date)
	if err != nil {
		return 0, 0, err
	}
	secondPts := 0
	if secondID != 0 && secondID != firstID {
		secondPts, err = nextPtsTx(ctx, tx, secondID, date)
		if err != nil {
			return 0, 0, err
		}
	}
	senderPts, peerPts := firstPts, secondPts
	if fromID != firstID {
		senderPts, peerPts = secondPts, firstPts
	}
	if err := appendUpdateTx(ctx, tx, fromID, senderPts, date, UpdateKindNewMessage, messageID, toID); err != nil {
		return 0, 0, err
	}
	if toID != fromID && !groupPeer {
		if err := appendUpdateTx(ctx, tx, toID, peerPts, date, UpdateKindNewMessage, messageID, fromID); err != nil {
			return 0, 0, err
		}
	}
	return senderPts, peerPts, nil
}

func messageByRandomIDTx(ctx context.Context, tx *sql.Tx, fromID, randomID int64) (*Message, bool, error) {
	row := tx.QueryRowContext(ctx,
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

func sameSendRequest(m *Message, req SendMessageRequest) bool {
	return m.ToID == req.ToID && m.Text == req.Text && m.Silent == req.Silent &&
		m.Reply.Equal(req.Reply) && m.Forward.Equal(req.Forward) && m.ForwardSourceID == req.ForwardSourceID &&
		m.ForwardSourcePeerID == req.ForwardSourcePeerID && m.ForwardDropCaptions == req.ForwardDropCaptions &&
		m.ForwardDropAuthor == req.ForwardDropAuthor && m.ForwardSourceGroupID == req.ForwardSourceGroupID &&
		m.MediaKind == req.MediaKind &&
		m.MediaID == req.MediaID && m.MediaFlags == req.MediaFlags && m.GroupedID == req.GroupedID &&
		(req.TTLPeriod == 0 || m.TTLPeriod == req.TTLPeriod) &&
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
	af, afArgs := messageAuthKeyFilter(ctx, "m")
	args := []any{userID, userID, pts}
	args = append(args, afArgs...)
	args = append(args, limit)
	rows, err := s.DB.QueryContext(ctx,
		`SELECT `+messageColsM+` FROM messages m
		 WHERE (m.from_id=? OR m.to_id=?) AND m.id > ?`+af+` ORDER BY m.id LIMIT ?`,
		args...)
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
	af, afArgs := messageAuthKeyFilter(ctx, "m")
	q := `SELECT ` + messageCols + ` FROM messages m
		WHERE ((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?))` + hiddenFilter + af
	args := []any{userID, peerID, peerID, userID, userID}
	args = append(args, afArgs...)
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
	af, afArgs := messageAuthKeyFilter(ctx, "m")
	q := `SELECT ` + messageCols + ` FROM messages m
		WHERE ((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?))` + hiddenFilter + af
	args := []any{userID, peerID, peerID, userID, userID}
	args = append(args, afArgs...)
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
		&m.ForwardSourcePeerID, &dropCaptions, &dropAuthor, &m.ForwardSourceGroupID, &m.TTLPeriod,
		&m.ReplyMarkup,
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

func nullableBytes(b []byte) any {
	if len(b) == 0 {
		return nil
	}
	return b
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
	RandomID   int64
	Date       int
	// NoTTL keeps the service message outside the conversation's auto-delete
	// timer (used by the messageActionSetMessagesTTL announcements).
	NoTTL bool
	// VisibleForAuthKeys, when non-nil, restricts the service message to the
	// listed session auth keys, same semantics as SendMessageRequest: an empty
	// non-nil list falls back to visible-to-all, so callers that must hide the
	// message from everyone should not create it at all.
	VisibleForAuthKeys []string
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
	msg, fromPts, toPts, err := addServiceMessageTx(ctx, tx, req)
	if err != nil {
		return nil, 0, 0, err
	}
	if err := tx.Commit(); err != nil {
		return nil, 0, 0, err
	}
	return msg, fromPts, toPts, nil
}

func addServiceMessageTx(ctx context.Context, tx *sql.Tx, req ServiceMessageRequest) (*Message, int, int, error) {
	ttlPeriod := 0
	if !req.NoTTL {
		var err error
		ttlPeriod, err = sendHistoryTTLPeriodTx(ctx, tx, req.FromID, req.ToID)
		if err != nil {
			return nil, 0, 0, err
		}
	}
	if isOfficialConversation(req.FromID, req.ToID) {
		ttlPeriod = 0
	}
	expiresAt := 0
	if ttlPeriod > 0 {
		expiresAt = req.Date + ttlPeriod
	}

	var randomArg any
	if req.RandomID != 0 {
		randomArg = req.RandomID
	}
	res, err := tx.ExecContext(ctx,
		`INSERT INTO messages (from_id, to_id, text, date, service_action, action_int, action_long, media_kind, media_id, reply_to_id, ttl_period, expires_at, random_id)
		 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		req.FromID, req.ToID, req.Text, req.Date, req.Action, req.ActionInt, req.ActionLong, req.MediaKind, req.MediaID, req.ReplyTo, ttlPeriod, expiresAt, randomArg)
	if err != nil {
		return nil, 0, 0, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return nil, 0, 0, err
	}
	for _, rawKey := range req.VisibleForAuthKeys {
		key := strings.ToLower(strings.TrimSpace(rawKey))
		if key == "" {
			continue
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT IGNORE INTO message_auth_key_visible (message_id, auth_key_id) VALUES (?,?)`, id, key); err != nil {
			return nil, 0, 0, err
		}
	}
	fromPts, toPts, err := allocateMessagePtsTx(ctx, tx, req.FromID, req.ToID, id, req.Date)
	if err != nil {
		return nil, 0, 0, err
	}
	return &Message{
		ID: id, FromID: req.FromID, ToID: req.ToID, Text: req.Text, Date: req.Date,
		RandomID:      req.RandomID,
		ServiceAction: req.Action, ActionInt: req.ActionInt, ActionLong: req.ActionLong,
		MediaKind: req.MediaKind, MediaID: req.MediaID, Reply: ReplyInfo{MsgID: req.ReplyTo},
		TTLPeriod: ttlPeriod,
	}, fromPts, toPts, nil
}

// ServiceMessageResult is the outcome of AddServiceMessageRandom. Dup reports
// that an identical service message with the same random_id already existed;
// SenderPts/PeerPts then carry the original update pts for replay responses.
type ServiceMessageResult struct {
	Message   *Message
	Dup       bool
	SenderPts int
	PeerPts   int
}

func sameServiceMessageRequest(m *Message, req ServiceMessageRequest) bool {
	return m.ToID == req.ToID && m.Text == req.Text &&
		m.ServiceAction == req.Action && m.ActionInt == req.ActionInt && m.ActionLong == req.ActionLong &&
		m.MediaKind == req.MediaKind && m.MediaID == req.MediaID
}

func (s *Store) messageUpdatePts(ctx context.Context, userID, msgID int64) (int, error) {
	var pts int
	err := s.DB.QueryRowContext(ctx,
		`SELECT pts FROM user_updates WHERE user_id=? AND kind=? AND message_id=? ORDER BY pts LIMIT 1`,
		userID, UpdateKindNewMessage, msgID).Scan(&pts)
	if errors.Is(err, sql.ErrNoRows) {
		cur, _, _, uerr := s.GetUserState(ctx, userID)
		if uerr != nil {
			return 0, uerr
		}
		return cur, nil
	}
	if err != nil {
		return 0, err
	}
	return pts, nil
}

// AddServiceMessageRandom inserts a private service message with optional
// random_id idempotency. An exact replay returns the original message and pts
// without creating another message or update event.
func (s *Store) AddServiceMessageRandom(ctx context.Context, req ServiceMessageRequest) (*ServiceMessageResult, error) {
	if req.RandomID != 0 {
		existing, ok, err := s.messageByRandomID(ctx, req.FromID, req.RandomID)
		if err != nil {
			return nil, err
		}
		if ok {
			if !sameServiceMessageRequest(existing, req) {
				return nil, ErrRandomIDDuplicate
			}
			senderPts, err := s.messageUpdatePts(ctx, req.FromID, existing.ID)
			if err != nil {
				return nil, err
			}
			peerPts, err := s.messageUpdatePts(ctx, req.ToID, existing.ID)
			if err != nil {
				return nil, err
			}
			return &ServiceMessageResult{Message: existing, Dup: true, SenderPts: senderPts, PeerPts: peerPts}, nil
		}
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	msg, fromPts, toPts, err := addServiceMessageTx(ctx, tx, req)
	if err != nil {
		var me *mysql.MySQLError
		if errors.As(err, &me) && me.Number == 1062 && req.RandomID != 0 {
			existing, ok, qerr := s.messageByRandomID(ctx, req.FromID, req.RandomID)
			if qerr != nil {
				return nil, qerr
			}
			if ok {
				if !sameServiceMessageRequest(existing, req) {
					return nil, ErrRandomIDDuplicate
				}
				senderPts, perr := s.messageUpdatePts(ctx, req.FromID, existing.ID)
				if perr != nil {
					return nil, perr
				}
				peerPts, perr := s.messageUpdatePts(ctx, req.ToID, existing.ID)
				if perr != nil {
					return nil, perr
				}
				return &ServiceMessageResult{Message: existing, Dup: true, SenderPts: senderPts, PeerPts: peerPts}, nil
			}
		}
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &ServiceMessageResult{Message: msg, SenderPts: fromPts, PeerPts: toPts}, nil
}

func (s *Store) GetMessageInConv(ctx context.Context, userID, peerID, msgID int64) (*Message, error) {
	if peerID <= BasicGroupIDStart && peerID > -1000000000000 {
		msg, err := s.GetVisibleMessage(ctx, userID, msgID)
		if err != nil {
			return nil, err
		}
		if msg.ToID != peerID {
			return nil, sql.ErrNoRows
		}
		return msg, nil
	}
	af, afArgs := messageAuthKeyFilter(ctx, "m")
	args := []any{msgID, userID, peerID, peerID, userID, userID}
	args = append(args, afArgs...)
	row := s.DB.QueryRowContext(ctx,
		`SELECT `+messageCols+` FROM messages m
		 WHERE m.id=? AND ((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?))`+hiddenFilter+af,
		args...)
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
	args = append(args, userID, userID, userID, userID)
	af, afArgs := messageAuthKeyFilter(ctx, "m")
	args = append(args, afArgs...)
	q := `SELECT ` + messageCols + ` FROM messages m
		WHERE m.id IN (` + strings.Join(ph, ",") + `) AND (` + privateMessageBranch + ` OR (` + basicGroupVisibleFilter("m") + `))` + hiddenFilter + af + ` ORDER BY m.id`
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
	af, afArgs := messageAuthKeyFilter(ctx, "m")
	base += ` WHERE ((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?))` + hiddenFilter + af + ` AND m.service_action=0`
	args = append(args, userID, peerID, peerID, userID, userID)
	args = append(args, afArgs...)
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
