package database

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

// 官方服务账号ID
const OfficialServiceUserID int64 = 777000

var ErrOfficialHistoryTTLForbidden = errors.New("history ttl with official service account is forbidden")

func isOfficialConversation(userA, userB int64) bool {
	return userA == OfficialServiceUserID || userB == OfficialServiceUserID
}

// history contains the database schema
func (s *Store) ensureHistoryTTLSchema(ctx context.Context) error {
	if _, err := s.DB.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS chat_history_ttl (
		user_a BIGINT NOT NULL,
		user_b BIGINT NOT NULL,
		ttl_period INT NOT NULL DEFAULT 0,
		updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
		PRIMARY KEY (user_a, user_b),
		KEY idx_pair_b (user_b, user_a)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`); err != nil {
		return err
	}
	ddl := []string{
		`ALTER TABLE chat_history_ttl ADD KEY idx_pair_b (user_b, user_a)`,
		`ALTER TABLE user_dialog_settings ADD COLUMN default_history_ttl INT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD COLUMN ttl_period INT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD COLUMN expires_at BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE basic_groups ADD COLUMN ttl_period INT NOT NULL DEFAULT 0`,
		`ALTER TABLE messages ADD KEY idx_ttl_expires (expires_at)`,
		`ALTER TABLE messages ADD KEY idx_conv_pair (from_id, to_id, id)`,
		`ALTER TABLE message_pins ADD KEY idx_pin_msg (msg_id)`,
		`ALTER TABLE message_hidden ADD KEY idx_hidden_msg (message_id)`,
	}
	for _, stmt := range ddl {
		if err := s.addColumn(ctx, stmt); err != nil {
			return err
		}
	}
	// One-time backfill for messages stored before expires_at existed.
	if err := s.runMigration(ctx, "backfill_messages_ttl_expires_at",
		`UPDATE messages SET expires_at = date + ttl_period WHERE ttl_period > 0 AND expires_at = 0`); err != nil {
		return err
	}

	if _, err := s.DB.ExecContext(ctx,
		`DELETE FROM chat_history_ttl WHERE user_a=? OR user_b=?`,
		OfficialServiceUserID, OfficialServiceUserID); err != nil {
		return err
	}
	if _, err := s.DB.ExecContext(ctx,
		`UPDATE messages SET ttl_period=0, expires_at=0
		 WHERE ((from_id=? AND to_id=?) OR (from_id=? AND to_id=?)) AND (ttl_period>0 OR expires_at>0)`,
		OfficialServiceUserID, OfficialServiceUserID, OfficialServiceUserID, OfficialServiceUserID); err != nil {
		return err
	}
	return nil
}

func historyTTLPair(userA, userB int64) (int64, int64) {
	if userA > userB {
		return userB, userA
	}
	return userA, userB
}

// ChatHistoryTTL returns the shared auto-delete period of a conversation.
// found is false when the conversation has no stored setting yet.
func (s *Store) ChatHistoryTTL(ctx context.Context, userA, userB int64) (period int, found bool, err error) {
	if isOfficialConversation(userA, userB) {
		return 0, false, nil
	}
	a, b := historyTTLPair(userA, userB)
	err = s.DB.QueryRowContext(ctx,
		`SELECT ttl_period FROM chat_history_ttl WHERE user_a=? AND user_b=?`, a, b).Scan(&period)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return period, true, nil
}

// ChatHistoryTTLs batch loads the shared auto-delete period for the given peers.
func (s *Store) ChatHistoryTTLs(ctx context.Context, userID int64, peerIDs []int64) (map[int64]int, error) {
	out := make(map[int64]int, len(peerIDs))
	if len(peerIDs) == 0 {
		return out, nil
	}
	want := make(map[int64]bool, len(peerIDs))
	uniq := make([]int64, 0, len(peerIDs))
	for _, id := range peerIDs {
		if id == 0 || want[id] || id == OfficialServiceUserID || userID == OfficialServiceUserID {
			continue
		}
		want[id] = true
		uniq = append(uniq, id)
	}
	if len(uniq) == 0 {
		return out, nil
	}
	ph := strings.TrimSuffix(strings.Repeat("?,", len(uniq)), ",")
	args := make([]any, 0, 2+2*len(uniq))
	args = append(args, userID)
	for _, id := range uniq {
		args = append(args, id)
	}
	args = append(args, userID)
	for _, id := range uniq {
		args = append(args, id)
	}
	rows, err := s.DB.QueryContext(ctx,
		`SELECT user_b AS peer, ttl_period FROM chat_history_ttl
		 WHERE user_a=? AND ttl_period>0 AND user_b IN (`+ph+`)
		 UNION ALL
		 SELECT user_a AS peer, ttl_period FROM chat_history_ttl
		 WHERE user_b=? AND ttl_period>0 AND user_a IN (`+ph+`)`,
		args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var peer int64
		var period int
		if err := rows.Scan(&peer, &period); err != nil {
			return nil, err
		}
		out[peer] = period
	}
	return out, rows.Err()
}

// SetChatHistoryTTL stores the shared auto-delete period for a conversation.
func (s *Store) SetChatHistoryTTL(ctx context.Context, userA, userB int64, period int) error {
	if isOfficialConversation(userA, userB) && period > 0 {
		return ErrOfficialHistoryTTLForbidden
	}
	a, b := historyTTLPair(userA, userB)
	_, err := s.DB.ExecContext(ctx,
		`INSERT INTO chat_history_ttl (user_a, user_b, ttl_period) VALUES (?,?,?)
		 ON DUPLICATE KEY UPDATE ttl_period=VALUES(ttl_period)`, a, b, period)
	return err
}

// SetChatHistoryTTLWithService atomically changes the conversation TTL and
// appends the messageActionSetMessagesTTL service message. Concurrent setters
// serialize on the chat_history_ttl primary key, so at most one caller sees
// changed=true for a given period. changed is false when the stored period
// already equals period (no row is created in that case).
func (s *Store) SetChatHistoryTTLWithService(ctx context.Context, viewerID, peerID int64, period, action, date int) (changed bool, svc *Message, fromPts, toPts int, err error) {
	err = retryOnLockConflict(ctx, 3, func() error {
		changed, svc, fromPts, toPts, err = s.setChatHistoryTTLWithServiceOnce(ctx, viewerID, peerID, period, action, date)
		return err
	})
	if err != nil {
		return false, nil, 0, 0, err
	}
	return changed, svc, fromPts, toPts, nil
}

func (s *Store) setChatHistoryTTLWithServiceOnce(ctx context.Context, viewerID, peerID int64, period, action, date int) (bool, *Message, int, int, error) {
	if isOfficialConversation(viewerID, peerID) && period > 0 {
		return false, nil, 0, 0, ErrOfficialHistoryTTLForbidden
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, nil, 0, 0, err
	}
	defer tx.Rollback()

	a, b := historyTTLPair(viewerID, peerID)
	// Claim or lock the row. A freshly inserted row returns RowsAffected==1;
	// concurrent setters block on the primary key and see 0.
	res, err := tx.ExecContext(ctx,
		`INSERT INTO chat_history_ttl (user_a, user_b, ttl_period) VALUES (?,?,?)
		 ON DUPLICATE KEY UPDATE user_a=user_a`, a, b, period)
	if err != nil {
		return false, nil, 0, 0, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, nil, 0, 0, err
	}
	created := n == 1
	cur := period
	if !created {
		if err := tx.QueryRowContext(ctx,
			`SELECT ttl_period FROM chat_history_ttl WHERE user_a=? AND user_b=? FOR UPDATE`, a, b).Scan(&cur); err != nil {
			return false, nil, 0, 0, err
		}
		if cur == period {
			return false, nil, 0, 0, nil
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE chat_history_ttl SET ttl_period=? WHERE user_a=? AND user_b=?`, period, a, b); err != nil {
			return false, nil, 0, 0, err
		}
	}
	if period == 0 && created {
		// Explicit disable on a conversation without a stored setting: there is
		// no period change to announce (0 -> 0), but keep the row so it
		// overrides default_history_ttl for new conversations.
		if err := tx.Commit(); err != nil {
			return false, nil, 0, 0, err
		}
		return false, nil, 0, 0, nil
	}
	svc, fromPts, toPts, err := addServiceMessageTx(ctx, tx, ServiceMessageRequest{
		FromID:    viewerID,
		ToID:      peerID,
		Action:    action,
		ActionInt: int32(period),
		Date:      date,
		NoTTL:     true,
	})
	if err != nil {
		return false, nil, 0, 0, err
	}
	if err := tx.Commit(); err != nil {
		return false, nil, 0, 0, err
	}
	return true, svc, fromPts, toPts, nil
}

// ConversationExists reports whether the two users have any message between
// them (regular or service).
func (s *Store) ConversationExists(ctx context.Context, userA, userB int64) (bool, error) {
	var one int
	err := s.DB.QueryRowContext(ctx,
		`SELECT 1 FROM messages m WHERE ((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?))
		   AND (NOT EXISTS (SELECT 1 FROM message_auth_key_visible v WHERE v.message_id=m.id)
		        OR EXISTS (SELECT 1 FROM message_auth_key_visible v2
		                   JOIN authorizations a ON a.auth_key_id=v2.auth_key_id AND a.user_id IN (?,?)
		                   WHERE v2.message_id=m.id))
		 LIMIT 1`,
		userA, userB, userB, userA, userA, userB).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// PrecedingAutoTTLService returns the conversation message immediately before
// msg if it is the auto-TTL service message (action matches and
// auto_setting_from is set), so replayed send responses can include it.
func (s *Store) PrecedingAutoTTLService(ctx context.Context, msg *Message, action int) (*Message, error) {
	row := s.DB.QueryRowContext(ctx,
		`SELECT `+messageCols+` FROM messages m
		 WHERE ((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?)) AND m.id < ?
		 ORDER BY m.id DESC LIMIT 1`,
		msg.FromID, msg.ToID, msg.ToID, msg.FromID, msg.ID)
	prev, err := scanMessage(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if prev.ServiceAction != action || prev.ActionLong == 0 {
		return nil, nil
	}
	// The auto-TTL service message is written in the same transaction and
	// with the same direction and timestamp as the first message it announced,
	// so require those to match. This avoids attributing a stale service
	// message to a later message after the original first message was deleted.
	if prev.FromID != msg.FromID || prev.ToID != msg.ToID || prev.Date != msg.Date {
		return nil, nil
	}
	return prev, nil
}

// chatHistoryTTLTx reads the conversation's explicit TTL inside a transaction.
// found is false when no row exists.
func chatHistoryTTLTx(ctx context.Context, tx *sql.Tx, fromID, toID int64) (period int, found bool, err error) {
	if isOfficialConversation(fromID, toID) {
		return 0, true, nil
	}
	a, b := historyTTLPair(fromID, toID)
	err = tx.QueryRowContext(ctx,
		`SELECT ttl_period FROM chat_history_ttl WHERE user_a=? AND user_b=?`, a, b).Scan(&period)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	if period < 0 {
		return 0, true, nil
	}
	return period, true, nil
}

// chatHistoryTTLLockTx behaves like chatHistoryTTLTx but reads the latest
// committed row with a lock (current read), so a transaction that lost the
// new-chat claim race does not observe its stale snapshot.
func chatHistoryTTLLockTx(ctx context.Context, tx *sql.Tx, fromID, toID int64) (period int, found bool, err error) {
	a, b := historyTTLPair(fromID, toID)
	err = tx.QueryRowContext(ctx,
		`SELECT ttl_period FROM chat_history_ttl WHERE user_a=? AND user_b=? FOR UPDATE`, a, b).Scan(&period)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	if period < 0 {
		return 0, true, nil
	}
	return period, true, nil
}

// sendHistoryTTLPeriodTx resolves the TTL of a message sent in a conversation
// inside the send transaction: the conversation's explicit TTL. The default
// history TTL only applies to new conversations and is frozen into
// chat_history_ttl inside SendMessageExPts.
func sendHistoryTTLPeriodTx(ctx context.Context, tx *sql.Tx, fromID, toID int64) (int, error) {
	period, _, err := chatHistoryTTLTx(ctx, tx, fromID, toID)
	return period, err
}

// userDefaultHistoryTTLTx returns the user's default history TTL (0 when unset).
func userDefaultHistoryTTLTx(ctx context.Context, tx *sql.Tx, userID int64) (int, error) {
	var period int
	err := tx.QueryRowContext(ctx,
		`SELECT default_history_ttl FROM user_dialog_settings WHERE user_id=?`, userID).Scan(&period)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if period < 0 {
		return 0, nil
	}
	return period, nil
}

// conversationEmptyTx reports whether the two users have no messages at all.
func conversationEmptyTx(ctx context.Context, tx *sql.Tx, fromID, toID int64) (bool, error) {
	var one int
	err := tx.QueryRowContext(ctx,
		`SELECT 1 FROM messages m WHERE ((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?))
		   AND (NOT EXISTS (SELECT 1 FROM message_auth_key_visible v WHERE v.message_id=m.id)
		        OR EXISTS (SELECT 1 FROM message_auth_key_visible v2
		                   JOIN authorizations a ON a.auth_key_id=v2.auth_key_id AND a.user_id IN (?,?)
		                   WHERE v2.message_id=m.id))
		 LIMIT 1`,
		fromID, toID, toID, fromID, fromID, toID).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return false, nil
}

// claimNewChatTTLTx freezes period on a brand-new conversation. It returns
// true only for the transaction that inserted the row; concurrent claimers
// lose and must not emit another auto-TTL service message.
func claimNewChatTTLTx(ctx context.Context, tx *sql.Tx, fromID, toID int64, period int) (bool, error) {
	a, b := historyTTLPair(fromID, toID)
	res, err := tx.ExecContext(ctx,
		`INSERT INTO chat_history_ttl (user_a, user_b, ttl_period) VALUES (?,?,?)
		 ON DUPLICATE KEY UPDATE user_a=user_a`, a, b, period)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

// DefaultHistoryTTL returns the user's default auto-delete period applied to new chats.
func (s *Store) DefaultHistoryTTL(ctx context.Context, userID int64) (int, error) {
	var period int
	err := s.DB.QueryRowContext(ctx,
		`SELECT default_history_ttl FROM user_dialog_settings WHERE user_id=?`, userID).Scan(&period)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return period, nil
}

// SetDefaultHistoryTTL stores the user's default auto-delete period for new chats.
func (s *Store) SetDefaultHistoryTTL(ctx context.Context, userID int64, period int) error {
	_, err := s.DB.ExecContext(ctx,
		`INSERT INTO user_dialog_settings (user_id, default_history_ttl) VALUES (?,?)
		 ON DUPLICATE KEY UPDATE default_history_ttl=VALUES(default_history_ttl)`, userID, period)
	return err
}

// ExpiredDeletion records one participant update produced by deleting an
// expired message.
type ExpiredDeletion struct {
	UserID int64
	PeerID int64
	MsgID  int64
	Pts    int
}

// ExpireMessagesResult summarises deleted expired messages.
type ExpireMessagesResult struct {
	Deleted    []int64
	Candidates int
	Deletions  []ExpiredDeletion
	// ReadCorrections report unread incoming messages removed by expiry so
	// clients can advance their unread boundary without crossing live unread
	// messages.
	ReadCorrections []ExpiredReadCorrection
	Pairs           [][2]int64
}

// ExpiredReadCorrection is one participant's updateReadHistoryInbox produced
// when expiry removed unread incoming messages.
type ExpiredReadCorrection struct {
	UserID           int64
	PeerID           int64
	MaxID            int
	StillUnreadCount int
	Pts              int
}

// expiredMessageChunk bounds the messages committed in a single transaction so
// one slow batch cannot roll back and stall the sweeper forever.
const expiredMessageChunk = 50

type expireCandidate struct {
	id, fromID, toID int64
}

// ExpireMessages deletes up to limit messages whose auto-delete TTL elapsed at
// now, appending a delete update for every participant. Work is committed in
// bounded chunks; on error the already committed chunks are returned together
// with the error.
func (s *Store) ExpireMessages(ctx context.Context, now, limit int) (*ExpireMessagesResult, error) {
	if limit <= 0 {
		limit = 500
	}
	rows, err := s.DB.QueryContext(ctx,
		`SELECT id, from_id, to_id FROM messages
		 WHERE expires_at > 0 AND expires_at <= ? ORDER BY expires_at, id LIMIT ?`, now, limit)
	if err != nil {
		return nil, err
	}
	var cands []expireCandidate
	for rows.Next() {
		var c expireCandidate
		if err := rows.Scan(&c.id, &c.fromID, &c.toID); err != nil {
			rows.Close()
			return nil, err
		}
		cands = append(cands, c)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	res := &ExpireMessagesResult{Candidates: len(cands)}
	if len(cands) == 0 {
		return res, nil
	}

	for start := 0; start < len(cands); start += expiredMessageChunk {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		end := start + expiredMessageChunk
		if end > len(cands) {
			end = len(cands)
		}
		chunk := cands[start:end]
		var chunkRes *ExpireMessagesResult
		err := retryOnLockConflict(ctx, 3, func() error {
			var cerr error
			chunkRes, cerr = s.expireMessagesChunk(ctx, chunk, now)
			return cerr
		})
		if chunkRes != nil {
			mergeExpireResult(res, chunkRes)
		}
		if err != nil {
			return res, err
		}
	}
	return res, nil
}

func mergeExpireResult(dst, src *ExpireMessagesResult) {
	dst.Candidates += src.Candidates
	dst.Deleted = append(dst.Deleted, src.Deleted...)
	dst.Deletions = append(dst.Deletions, src.Deletions...)
	dst.ReadCorrections = append(dst.ReadCorrections, src.ReadCorrections...)
	seen := make(map[[2]int64]bool, len(dst.Pairs))
	for _, p := range dst.Pairs {
		seen[p] = true
	}
	for _, p := range src.Pairs {
		if !seen[p] {
			seen[p] = true
			dst.Pairs = append(dst.Pairs, p)
		}
	}
}

func (s *Store) expireMessagesChunk(ctx context.Context, cands []expireCandidate, now int) (*ExpireMessagesResult, error) {
	res := &ExpireMessagesResult{}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	deletedUnread := make(map[unreadCorrKey]map[int64]bool)
	seenPairs := make(map[[2]int64]bool)
	for _, c := range cands {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		r, err := tx.ExecContext(ctx,
			`DELETE FROM messages WHERE id=? AND expires_at > 0 AND expires_at <= ?`, c.id, now)
		if err != nil {
			return nil, err
		}
		n, err := r.RowsAffected()
		if err != nil {
			return nil, err
		}
		if n == 0 {
			continue
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM message_pins WHERE msg_id=?`, c.id); err != nil {
			return nil, err
		}
		if isBasicGroupPeerID(c.toID) {
			rows, err := tx.QueryContext(ctx, `SELECT user_id,available_min_id FROM basic_group_members WHERE chat_id=? ORDER BY user_id`, c.toID)
			if err != nil {
				return nil, err
			}
			type groupMember struct {
				uid   int64
				minID int64
			}
			var members []groupMember
			for rows.Next() {
				var m groupMember
				if err := rows.Scan(&m.uid, &m.minID); err != nil {
					rows.Close()
					return nil, err
				}
				members = append(members, m)
			}
			if err := rows.Close(); err != nil {
				return nil, err
			}
			if err := rows.Err(); err != nil {
				return nil, err
			}
			for _, m := range members {
				if c.id < m.minID {
					continue
				}
				pts, err := nextPtsTx(ctx, tx, m.uid, now)
				if err != nil {
					return nil, err
				}
				if err := appendUpdateTx(ctx, tx, m.uid, pts, now, UpdateKindDelete, c.id, c.toID); err != nil {
					return nil, err
				}
				res.Deletions = append(res.Deletions, ExpiredDeletion{
					UserID: m.uid, PeerID: c.toID, MsgID: c.id, Pts: pts,
				})
				pair := [2]int64{m.uid, c.toID}
				if pair[0] > pair[1] {
					pair[0], pair[1] = pair[1], pair[0]
				}
				if !seenPairs[pair] {
					seenPairs[pair] = true
					res.Pairs = append(res.Pairs, pair)
				}
			}
			if _, err := tx.ExecContext(ctx, `DELETE FROM message_hidden WHERE message_id=?`, c.id); err != nil {
				return nil, err
			}
			res.Deleted = append(res.Deleted, c.id)
			continue
		}
		participants := []int64{c.fromID}
		if c.toID != c.fromID {
			participants = append(participants, c.toID)
		}
		sort.Slice(participants, func(i, j int) bool { return participants[i] < participants[j] })
		for _, uid := range participants {
			other := c.toID
			if uid == c.toID {
				other = c.fromID
			}
			// Incoming unread messages removed for this participant need an
			// updateReadHistoryInbox correction below.
			if uid == c.toID && c.fromID != c.toID {
				var hidden int
				herr := tx.QueryRowContext(ctx,
					`SELECT 1 FROM message_hidden WHERE user_id=? AND message_id=?`, uid, c.id).Scan(&hidden)
				if herr != nil && !errors.Is(herr, sql.ErrNoRows) {
					return nil, herr
				}
				if errors.Is(herr, sql.ErrNoRows) {
					var readMax int64
					rerr := tx.QueryRowContext(ctx,
						`SELECT read_inbox_max_id FROM dialog_read WHERE owner_id=? AND peer_id=? FOR UPDATE`,
						uid, other).Scan(&readMax)
					if rerr != nil && !errors.Is(rerr, sql.ErrNoRows) {
						return nil, rerr
					}
					if c.id > readMax {
						k := unreadCorrKey{user: uid, peer: other}
						if deletedUnread[k] == nil {
							deletedUnread[k] = make(map[int64]bool)
						}
						deletedUnread[k][c.id] = true
					}
				}
			}
			pts, err := nextPtsTx(ctx, tx, uid, now)
			if err != nil {
				return nil, err
			}
			if err := appendUpdateTx(ctx, tx, uid, pts, now, UpdateKindDelete, c.id, other); err != nil {
				return nil, err
			}
			res.Deletions = append(res.Deletions, ExpiredDeletion{
				UserID: uid, PeerID: other, MsgID: c.id, Pts: pts,
			})
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM message_hidden WHERE message_id=?`, c.id); err != nil {
			return nil, err
		}
		//getDifference删除分支利用这些行来抑制针对不可见设备的删除事件
		res.Deleted = append(res.Deleted, c.id)
		pair := [2]int64{c.fromID, c.toID}
		if pair[0] > pair[1] {
			pair[0], pair[1] = pair[1], pair[0]
		}
		if !seenPairs[pair] {
			seenPairs[pair] = true
			res.Pairs = append(res.Pairs, pair)
		}
	}
	if len(deletedUnread) > 0 {
		corrections, err := applyDeletedUnreadCorrectionsTx(ctx, tx, deletedUnread, now)
		if err != nil {
			return nil, err
		}
		res.ReadCorrections = corrections
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return res, nil
}

// unreadCorrKey identifies one participant's view of a conversation (owner,
// peer) whose unread incoming messages were removed.
type unreadCorrKey struct {
	user int64
	peer int64
}

type readInboxUpdatePayload struct {
	StillUnread int `json:"still_unread"`
}

// applyDeletedUnreadCorrectionsTx emits updateReadHistoryInbox corrections for
// participants who lost unread incoming messages. The read boundary only
// advances over removed unread messages and never across a still-live unread
// message, otherwise the client would stop reporting the live one as read.
func applyDeletedUnreadCorrectionsTx(ctx context.Context, tx *sql.Tx, deletedUnread map[unreadCorrKey]map[int64]bool, date int) ([]ExpiredReadCorrection, error) {
	keys := make([]unreadCorrKey, 0, len(deletedUnread))
	for k := range deletedUnread {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].user != keys[j].user {
			return keys[i].user < keys[j].user
		}
		return keys[i].peer < keys[j].peer
	})
	var out []ExpiredReadCorrection
	for _, k := range keys {
		var readMax int64
		err := tx.QueryRowContext(ctx,
			`SELECT read_inbox_max_id FROM dialog_read WHERE owner_id=? AND peer_id=? FOR UPDATE`,
			k.user, k.peer).Scan(&readMax)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
		//dialog_read在同一用户的不同设备间共享 而消息的可见性则取决于具体的authkey
		var minLive sql.NullInt64
		if err := tx.QueryRowContext(ctx,
			`SELECT MIN(m.id) FROM messages m
			 WHERE ((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?))
			   AND m.id > ? AND m.from_id <> ?
			   AND NOT EXISTS (SELECT 1 FROM message_hidden h WHERE h.user_id=? AND h.message_id=m.id)
			   AND `+visibleForAnyAuthorizationCond("m"),
			k.peer, k.user, k.user, k.peer, readMax, k.user, k.user, k.user).Scan(&minLive); err != nil {
			return nil, err
		}
		boundary := int64(0)
		for id := range deletedUnread[k] {
			if id <= readMax {
				continue
			}
			if minLive.Valid && id >= minLive.Int64 {
				continue
			}
			if id > boundary {
				boundary = id
			}
		}
		if boundary <= readMax {
			continue
		}
		var stillUnread int
		if err := tx.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM messages m
			 WHERE ((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?))
			   AND m.id > ? AND m.from_id <> ?
			   AND NOT EXISTS (SELECT 1 FROM message_hidden h WHERE h.user_id=? AND h.message_id=m.id)
			   AND `+visibleForAnyAuthorizationCond("m"),
			k.peer, k.user, k.user, k.peer, boundary, k.user, k.user, k.user).Scan(&stillUnread); err != nil {
			return nil, err
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO dialog_read (owner_id, peer_id, read_inbox_max_id, read_outbox_max_id)
			 VALUES (?,?,?,0)
			 ON DUPLICATE KEY UPDATE read_inbox_max_id=GREATEST(read_inbox_max_id, VALUES(read_inbox_max_id))`,
			k.user, k.peer, boundary); err != nil {
			return nil, err
		}
		pts, err := nextPtsTx(ctx, tx, k.user, date)
		if err != nil {
			return nil, err
		}
		payload, err := json.Marshal(readInboxUpdatePayload{StillUnread: stillUnread})
		if err != nil {
			return nil, err
		}
		if err := appendUpdateTxPayload(ctx, tx, k.user, pts, date, UpdateKindReadInbox, boundary, k.peer, payload); err != nil {
			return nil, err
		}
		out = append(out, ExpiredReadCorrection{
			UserID:           k.user,
			PeerID:           k.peer,
			MaxID:            int(boundary),
			StillUnreadCount: stillUnread,
			Pts:              pts,
		})
	}
	return out, nil
}

// isMySQLLockConflict reports InnoDB deadlock / lock wait timeout errors.
func isMySQLLockConflict(err error) bool {
	var me *mysql.MySQLError
	return errors.As(err, &me) && (me.Number == 1213 || me.Number == 1205)
}

// retryOnLockConflict retries fn a few times with short backoff on deadlock.
func retryOnLockConflict(ctx context.Context, attempts int, fn func() error) error {
	var err error
	for i := 0; i < attempts; i++ {
		err = fn()
		if err == nil || !isMySQLLockConflict(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(time.Duration(i+1) * 20 * time.Millisecond):
		}
	}
	return err
}
