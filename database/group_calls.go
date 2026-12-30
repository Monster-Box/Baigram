package database

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/go-sql-driver/mysql"
)

var (
	ErrGroupCallInvalid        = errors.New("group call invalid")
	ErrGroupCallDiscarded      = errors.New("group call already discarded")
	ErrGroupCallAlreadyStarted = errors.New("group call already started")
	ErrGroupCallSSRCDuplicate  = errors.New("group call ssrc duplicate")
	ErrGroupCallNotJoined      = errors.New("group call participant missing")
	ErrConferenceChainInvalid  = errors.New("conference call chain invalid")
)

const (
	GroupCallStateActive    = "active"
	GroupCallStateDiscarded = "discarded"
)

const (
	GroupCallKindGroup      = "group"
	GroupCallKindConference = "conference"
)

const (
	GroupCallInvitePending  = "pending"
	GroupCallInviteAccepted = "accepted"
	GroupCallInviteDeclined = "declined"
	GroupCallInviteMissed   = "missed"
	GroupCallInviteRevoked  = "revoked"
)

// GroupCallChainBlockLatestOffset is the sentinel clients send to fetch the
// latest block of a conference sub-chain.
const GroupCallChainBlockLatestOffset = -1

// GroupCall is the authoritative state of one basic-group video chat.
type GroupCall struct {
	ID                      int64
	AccessHash              int64
	ChatID                  int64
	CreatorUserID           int64
	State                   string
	Title                   string
	JoinMuted               bool
	MessagesEnabled         bool
	SendPaidMessagesStars   int64
	RtmpStream              bool
	ScheduleDate            int
	ScheduleStartSubscribed bool
	Version                 int
	ParticipantsCount       int
	CreatedAt               int
	DiscardedAt             int
	Duration                int
	StartedMsgID            int64
	RecordStartDate         int
	RecordVideoActive       bool
	Kind                    string
	InviteSlug              string
	InviteLink              string
	RandomID                int64
	MigratedFromPhoneCallID int64
}

func (c GroupCall) Active() bool { return c.State == GroupCallStateActive }

func (c GroupCall) Conference() bool { return c.Kind == GroupCallKindConference }

// GroupCallParticipant is one participant row of a group call.
type GroupCallParticipant struct {
	CallID           int64
	UserID           int64
	JoinAsChatID     int64
	SSRC             int64
	JoinDate         int
	ActiveDate       int
	Muted            bool
	MutedByAdmin     bool
	VolumeByAdmin    int
	RaiseHandRating  int64
	VideoJSON        []byte
	PresentationJSON []byte
	PublicKey        []byte
	JoinBlock        []byte
	Left             bool
	LastCheckDate    int
}

type GroupCallMutation struct {
	Call        GroupCall
	Participant GroupCallParticipant
}

type GroupCallParticipantUpdate struct {
	Muted            *bool
	MutedByAdmin     *bool
	VolumeByAdmin    *int
	RaiseHandRating  *int64
	VideoJSON        *[]byte
	PresentationJSON *[]byte
	Now              int
}

type GroupCallParticipantOverride struct {
	MutedByYou bool
	Volume     int
}

type GroupCallParticipantPage struct {
	Count        int
	Participants []GroupCallParticipant
	NextOffset   string
	Version      int
}

type JoinGroupCallRequest struct {
	CallID       int64
	UserID       int64
	JoinAsChatID int64
	SSRC         int64
	Muted        bool
	IsAdmin      bool
	VideoJSON    []byte
	PublicKey    []byte
	JoinBlock    []byte
	Now          int
}

// GroupCallInvite is the durable index of a private conference invite message.
type GroupCallInvite struct {
	CallID        int64
	InviterUserID int64
	InviteeUserID int64
	MessageID     int64
	Status        string
	Video         bool
	CreatedAt     int
	UpdatedAt     int
}

// GroupCallChainBlock is one opaque E2E conference chain block.
type GroupCallChainBlock struct {
	CallID       int64
	SubChainID   int
	Offset       int
	AuthorUserID int64
	Block        []byte
	CreatedAt    int
}

type GroupCallChainBlockPage struct {
	Blocks     []GroupCallChainBlock
	NextOffset int
}

type RemoveConferenceCallParticipantsRequest struct {
	CallID        int64
	AuthorUserID  int64
	TargetUserIDs []int64
	OnlyLeft      bool
	Kick          bool
	Block         []byte
	Now           int
}

type RemoveConferenceCallParticipantsResult struct {
	Call                GroupCall
	ParticipantsChanged []GroupCallParticipant
	ChainBlock          GroupCallChainBlock
	ChainBlockAppended  bool
}

const groupCallColumns = `call_id, access_hash, chat_id, creator_user_id, state, title, join_muted, messages_enabled,
	send_paid_messages_stars, rtmp_stream, schedule_date, version, participants_count, created_at, discarded_at,
	duration, started_msg_id, record_start_date, record_video_active, kind, invite_slug, invite_link, random_id,
	migrated_from_phone_call_id`

const groupCallParticipantColumns = `call_id, user_id, join_as_chat_id, ssrc, join_date, active_date, muted, muted_by_admin,
	volume_by_admin, raise_hand_rating, video_json, presentation_json, public_key, join_block, left_call, last_check_date`

type rowScanner interface {
	Scan(dest ...any) error
}

func scanGroupCall(row rowScanner) (GroupCall, error) {
	var c GroupCall
	err := row.Scan(
		&c.ID, &c.AccessHash, &c.ChatID, &c.CreatorUserID, &c.State, &c.Title, &c.JoinMuted, &c.MessagesEnabled,
		&c.SendPaidMessagesStars, &c.RtmpStream,
		&c.ScheduleDate, &c.Version, &c.ParticipantsCount, &c.CreatedAt, &c.DiscardedAt, &c.Duration, &c.StartedMsgID,
		&c.RecordStartDate, &c.RecordVideoActive,
		&c.Kind, &c.InviteSlug, &c.InviteLink, &c.RandomID, &c.MigratedFromPhoneCallID,
	)
	return c, err
}

func scanGroupCallParticipant(row rowScanner) (GroupCallParticipant, error) {
	var p GroupCallParticipant
	var video, presentation sql.NullString
	var publicKey, joinBlock []byte
	if err := row.Scan(
		&p.CallID, &p.UserID, &p.JoinAsChatID, &p.SSRC, &p.JoinDate, &p.ActiveDate, &p.Muted, &p.MutedByAdmin,
		&p.VolumeByAdmin, &p.RaiseHandRating, &video, &presentation, &publicKey, &joinBlock, &p.Left, &p.LastCheckDate,
	); err != nil {
		return GroupCallParticipant{}, err
	}
	if video.Valid {
		p.VideoJSON = []byte(video.String)
	}
	if presentation.Valid {
		p.PresentationJSON = []byte(presentation.String)
	}
	if len(publicKey) > 0 {
		p.PublicKey = append([]byte(nil), publicKey...)
	}
	if len(joinBlock) > 0 {
		p.JoinBlock = append([]byte(nil), joinBlock...)
	}
	return p, nil
}

func groupCallNullableText(b []byte) any {
	if len(b) == 0 {
		return nil
	}
	return string(b)
}

func lockGroupCallTx(ctx context.Context, tx *sql.Tx, callID int64) (GroupCall, error) {
	call, err := scanGroupCall(tx.QueryRowContext(ctx, `SELECT `+groupCallColumns+` FROM group_calls WHERE call_id=? FOR UPDATE`, callID))
	if errors.Is(err, sql.ErrNoRows) {
		return GroupCall{}, ErrGroupCallInvalid
	}
	if err != nil {
		return GroupCall{}, err
	}
	return call, nil
}

func bumpGroupCallVersionTx(ctx context.Context, tx *sql.Tx, callID int64, countDelta int) (GroupCall, error) {
	if _, err := tx.ExecContext(ctx, `UPDATE group_calls SET version=version+1, participants_count=GREATEST(0, participants_count+?) WHERE call_id=?`, countDelta, callID); err != nil {
		return GroupCall{}, err
	}
	return scanGroupCall(tx.QueryRowContext(ctx, `SELECT `+groupCallColumns+` FROM group_calls WHERE call_id=?`, callID))
}

// bumpGroupCallParticipantsTx bumps the version and auto-discards a conference
// call when its last active participant leaves.
func bumpGroupCallParticipantsTx(ctx context.Context, tx *sql.Tx, callID int64, countDelta, now int) (GroupCall, error) {
	// MySQL evaluates single-table UPDATE assignments left to right and later
	// expressions see the already-updated columns. The auto-discard CASEs must
	// therefore run before participants_count and state are overwritten.
	if _, err := tx.ExecContext(ctx, `UPDATE group_calls SET
		discarded_at=CASE WHEN kind='conference' AND state='active' AND GREATEST(0, participants_count+?)=0 THEN ? ELSE discarded_at END,
		duration=CASE WHEN kind='conference' AND state='active' AND GREATEST(0, participants_count+?)=0 THEN GREATEST(0, ?-created_at) ELSE duration END,
		state=CASE WHEN kind='conference' AND state='active' AND GREATEST(0, participants_count+?)=0 THEN 'discarded' ELSE state END,
		participants_count=GREATEST(0, participants_count+?),
		version=version+1
		WHERE call_id=?`, countDelta, now, countDelta, now, countDelta, countDelta, callID); err != nil {
		return GroupCall{}, err
	}
	return scanGroupCall(tx.QueryRowContext(ctx, `SELECT `+groupCallColumns+` FROM group_calls WHERE call_id=?`, callID))
}

func (s *Store) CreateGroupCall(ctx context.Context, call GroupCall) (GroupCall, error) {
	if call.ID == 0 || call.ChatID == 0 || call.AccessHash == 0 {
		return GroupCall{}, ErrGroupCallInvalid
	}
	if call.Version <= 0 {
		call.Version = 1
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return GroupCall{}, err
	}
	defer tx.Rollback()
	var existing int64
	err = tx.QueryRowContext(ctx, `SELECT call_id FROM group_calls WHERE chat_id=? AND state='active' LIMIT 1 FOR UPDATE`, call.ChatID).Scan(&existing)
	if err == nil {
		return GroupCall{}, ErrGroupCallAlreadyStarted
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return GroupCall{}, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO group_calls (call_id, access_hash, chat_id, creator_user_id, state, title, join_muted, rtmp_stream, schedule_date, version, participants_count, created_at, kind)
		VALUES (?,?,?,?,'active',?,?,?,?,?,0,?,'group')`,
		call.ID, call.AccessHash, call.ChatID, call.CreatorUserID, call.Title, call.JoinMuted, call.RtmpStream, call.ScheduleDate, call.Version, call.CreatedAt); err != nil {
		return GroupCall{}, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE basic_groups SET active_call_id=?, active_call_access_hash=?, call_not_empty=0 WHERE id=?`, call.ID, call.AccessHash, call.ChatID); err != nil {
		return GroupCall{}, err
	}
	if err := tx.Commit(); err != nil {
		return GroupCall{}, err
	}
	call.State = GroupCallStateActive
	call.Kind = GroupCallKindGroup
	call.ParticipantsCount = 0
	call.MessagesEnabled = true
	return call, nil
}

func (s *Store) GetGroupCall(ctx context.Context, callID int64) (GroupCall, bool, error) {
	call, err := scanGroupCall(s.DB.QueryRowContext(ctx, `SELECT `+groupCallColumns+` FROM group_calls WHERE call_id=?`, callID))
	if errors.Is(err, sql.ErrNoRows) {
		return GroupCall{}, false, nil
	}
	if err != nil {
		return GroupCall{}, false, err
	}
	return call, true, nil
}

// CreateConferenceCall creates an ad-hoc conference call. RandomID (per
// creator) and InviteSlug make creation idempotent.
func (s *Store) CreateConferenceCall(ctx context.Context, call GroupCall) (GroupCall, error) {
	if call.ID == 0 || call.AccessHash == 0 || call.CreatorUserID == 0 || call.InviteSlug == "" || call.InviteLink == "" {
		return GroupCall{}, ErrGroupCallInvalid
	}
	if call.Version <= 0 {
		call.Version = 1
	}
	call.ChatID = 0
	call.Kind = GroupCallKindConference
	call.State = GroupCallStateActive
	call.ParticipantsCount = 0
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return GroupCall{}, err
	}
	defer tx.Rollback()
	if call.RandomID != 0 {
		existing, err := scanGroupCall(tx.QueryRowContext(ctx,
			`SELECT `+groupCallColumns+` FROM group_calls WHERE kind='conference' AND creator_user_id=? AND random_id=? LIMIT 1`,
			call.CreatorUserID, call.RandomID))
		if err == nil {
			if err := tx.Commit(); err != nil {
				return GroupCall{}, err
			}
			return existing, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return GroupCall{}, err
		}
	}
	existing, err := scanGroupCall(tx.QueryRowContext(ctx,
		`SELECT `+groupCallColumns+` FROM group_calls WHERE invite_slug=? LIMIT 1`, call.InviteSlug))
	if err == nil {
		if existing.CreatorUserID == call.CreatorUserID && existing.RandomID == call.RandomID {
			if err := tx.Commit(); err != nil {
				return GroupCall{}, err
			}
			return existing, nil
		}
		return GroupCall{}, ErrGroupCallInvalid
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return GroupCall{}, err
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO group_calls (call_id, access_hash, chat_id, creator_user_id, state, title, join_muted, rtmp_stream, schedule_date, version, participants_count, created_at, kind, invite_slug, invite_link, random_id, migrated_from_phone_call_id)
		 VALUES (?,?,0,?,'active',?,0,0,0,?,0,?,'conference',?,?,?,?)`,
		call.ID, call.AccessHash, call.CreatorUserID, call.Title, call.Version, call.CreatedAt,
		call.InviteSlug, call.InviteLink, call.RandomID, call.MigratedFromPhoneCallID); err != nil {
		return GroupCall{}, err
	}
	if err := tx.Commit(); err != nil {
		return GroupCall{}, err
	}
	call.MessagesEnabled = true
	return call, nil
}

// RotateConferenceInviteSlug replaces a conference call's invite slug and link,
// invalidating the previous invite link.
func (s *Store) RotateConferenceInviteSlug(ctx context.Context, callID int64, slug, link string) (GroupCall, error) {
	if callID == 0 || slug == "" || link == "" {
		return GroupCall{}, ErrGroupCallInvalid
	}
	result, err := s.DB.ExecContext(ctx,
		`UPDATE group_calls SET invite_slug=?, invite_link=? WHERE call_id=? AND kind='conference'`,
		slug, link, callID)
	if err != nil {
		return GroupCall{}, err
	}
	if n, err := result.RowsAffected(); err != nil {
		return GroupCall{}, err
	} else if n == 0 {
		return GroupCall{}, ErrGroupCallInvalid
	}
	call, found, err := s.GetGroupCall(ctx, callID)
	if err != nil {
		return GroupCall{}, err
	}
	if !found {
		return GroupCall{}, ErrGroupCallInvalid
	}
	return call, nil
}

func (s *Store) GetGroupCallBySlug(ctx context.Context, slug string) (GroupCall, bool, error) {
	if slug == "" {
		return GroupCall{}, false, nil
	}
	call, err := scanGroupCall(s.DB.QueryRowContext(ctx, `SELECT `+groupCallColumns+` FROM group_calls WHERE invite_slug=? LIMIT 1`, slug))
	if errors.Is(err, sql.ErrNoRows) {
		return GroupCall{}, false, nil
	}
	if err != nil {
		return GroupCall{}, false, err
	}
	return call, true, nil
}

func (s *Store) GetGroupCallByInviteMessage(ctx context.Context, inviteeUserID, msgID int64) (GroupCall, GroupCallInvite, bool, error) {
	var inv GroupCallInvite
	var video int
	err := s.DB.QueryRowContext(ctx,
		`SELECT call_id, inviter_user_id, invitee_user_id, message_id, status, video, created_at, updated_at
		 FROM group_call_invites WHERE invitee_user_id=? AND message_id=?`, inviteeUserID, msgID).Scan(
		&inv.CallID, &inv.InviterUserID, &inv.InviteeUserID, &inv.MessageID, &inv.Status, &video, &inv.CreatedAt, &inv.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return GroupCall{}, GroupCallInvite{}, false, nil
	}
	if err != nil {
		return GroupCall{}, GroupCallInvite{}, false, err
	}
	inv.Video = video != 0
	call, found, err := s.GetGroupCall(ctx, inv.CallID)
	if err != nil {
		return GroupCall{}, GroupCallInvite{}, false, err
	}
	if !found {
		return GroupCall{}, GroupCallInvite{}, false, nil
	}
	return call, inv, true, nil
}

func (s *Store) CreateConferenceInvite(ctx context.Context, invite GroupCallInvite) (GroupCallInvite, error) {
	if invite.CallID == 0 || invite.InviterUserID == 0 || invite.InviteeUserID == 0 || invite.MessageID == 0 {
		return GroupCallInvite{}, ErrGroupCallInvalid
	}
	if invite.Status == "" {
		invite.Status = GroupCallInvitePending
	}
	if _, err := s.DB.ExecContext(ctx,
		`INSERT INTO group_call_invites (call_id, inviter_user_id, invitee_user_id, message_id, status, video, created_at, updated_at)
		 VALUES (?,?,?,?,?,?,?,?)
		 ON DUPLICATE KEY UPDATE inviter_user_id=VALUES(inviter_user_id), video=VALUES(video)`,
		invite.CallID, invite.InviterUserID, invite.InviteeUserID, invite.MessageID, invite.Status, invite.Video, invite.CreatedAt, invite.UpdatedAt); err != nil {
		return GroupCallInvite{}, err
	}
	return invite, nil
}

func (s *Store) SetConferenceInviteStatus(ctx context.Context, callID, inviteeUserID, msgID int64, status string, now int) (GroupCallInvite, bool, error) {
	res, err := s.DB.ExecContext(ctx,
		`UPDATE group_call_invites SET status=?, updated_at=? WHERE call_id=? AND invitee_user_id=? AND message_id=?`,
		status, now, callID, inviteeUserID, msgID)
	if err != nil {
		return GroupCallInvite{}, false, err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return GroupCallInvite{}, false, nil
	}
	var inv GroupCallInvite
	var video int
	if err := s.DB.QueryRowContext(ctx,
		`SELECT call_id, inviter_user_id, invitee_user_id, message_id, status, video, created_at, updated_at
		 FROM group_call_invites WHERE call_id=? AND invitee_user_id=? AND message_id=?`,
		callID, inviteeUserID, msgID).Scan(
		&inv.CallID, &inv.InviterUserID, &inv.InviteeUserID, &inv.MessageID, &inv.Status, &video, &inv.CreatedAt, &inv.UpdatedAt); err != nil {
		return GroupCallInvite{}, false, err
	}
	inv.Video = video != 0
	return inv, true, nil
}

// ConferenceRecipients lists users that should receive conference updates.
// While active only active participants and pending/accepted invites are
// included; after discard all historical participants/invites remain reachable
// for cleanup RPCs.
func (s *Store) ConferenceRecipients(ctx context.Context, callID int64) ([]int64, error) {
	rows, err := s.DB.QueryContext(ctx, `
		SELECT creator_user_id AS uid FROM group_calls WHERE call_id=?
		UNION
		SELECT p.user_id FROM group_call_participants p JOIN group_calls c ON c.call_id=p.call_id
		 WHERE p.call_id=? AND (c.state<>'active' OR p.left_call=0)
		UNION
		SELECT i.inviter_user_id FROM group_call_invites i JOIN group_calls c ON c.call_id=i.call_id
		 WHERE i.call_id=? AND (c.state<>'active' OR i.status IN ('pending','accepted'))
		UNION
		SELECT i.invitee_user_id FROM group_call_invites i JOIN group_calls c ON c.call_id=i.call_id
		 WHERE i.call_id=? AND (c.state<>'active' OR i.status IN ('pending','accepted'))
		ORDER BY 1`, callID, callID, callID, callID)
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
		if id > 0 {
			out = append(out, id)
		}
	}
	return out, rows.Err()
}

func (s *Store) JoinGroupCall(ctx context.Context, req JoinGroupCallRequest) (GroupCallMutation, error) {
	if req.SSRC == 0 {
		return GroupCallMutation{}, ErrGroupCallInvalid
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return GroupCallMutation{}, err
	}
	defer tx.Rollback()
	call, err := lockGroupCallTx(ctx, tx, req.CallID)
	if err != nil {
		return GroupCallMutation{}, err
	}
	if !call.Active() {
		return GroupCallMutation{}, ErrGroupCallDiscarded
	}
	existing, err := scanGroupCallParticipant(tx.QueryRowContext(ctx, `SELECT `+groupCallParticipantColumns+` FROM group_call_participants WHERE call_id=? AND user_id=?`, req.CallID, req.UserID))
	wasActive := err == nil && !existing.Left
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return GroupCallMutation{}, err
	}
	var dupUser int64
	err = tx.QueryRowContext(ctx, `SELECT user_id FROM group_call_participants WHERE call_id=? AND ssrc=? AND left_call=0 AND user_id<>? LIMIT 1`, req.CallID, req.SSRC, req.UserID).Scan(&dupUser)
	if err == nil {
		return GroupCallMutation{}, ErrGroupCallSSRCDuplicate
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return GroupCallMutation{}, err
	}
	p := GroupCallParticipant{
		CallID:        req.CallID,
		UserID:        req.UserID,
		JoinAsChatID:  req.JoinAsChatID,
		SSRC:          req.SSRC,
		JoinDate:      req.Now,
		ActiveDate:    req.Now,
		LastCheckDate: req.Now,
		VideoJSON:     append([]byte(nil), req.VideoJSON...),
		PublicKey:     append([]byte(nil), req.PublicKey...),
		JoinBlock:     append([]byte(nil), req.JoinBlock...),
	}
	if wasActive {
		p.JoinDate = existing.JoinDate
	}
	if call.JoinMuted && !req.IsAdmin {
		p.Muted = true
		p.MutedByAdmin = true
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO group_call_participants (call_id, user_id, join_as_chat_id, ssrc, join_date, active_date, muted, muted_by_admin, volume_by_admin, raise_hand_rating, video_json, presentation_json, public_key, join_block, left_call, last_check_date)
		VALUES (?,?,?,?,?,?,?,?,0,0,?,NULL,?,?,0,?)
		ON DUPLICATE KEY UPDATE
			join_as_chat_id=VALUES(join_as_chat_id), ssrc=VALUES(ssrc), join_date=VALUES(join_date), active_date=VALUES(active_date),
			muted=VALUES(muted), muted_by_admin=VALUES(muted_by_admin), volume_by_admin=0, raise_hand_rating=0,
			video_json=VALUES(video_json), presentation_json=NULL, public_key=VALUES(public_key), join_block=VALUES(join_block),
			left_call=0, last_check_date=VALUES(last_check_date)`,
		req.CallID, req.UserID, req.JoinAsChatID, req.SSRC, p.JoinDate, p.ActiveDate, p.Muted, p.MutedByAdmin,
		groupCallNullableText(p.VideoJSON), groupCallNullableText(p.PublicKey), groupCallNullableText(p.JoinBlock), p.LastCheckDate); err != nil {
		return GroupCallMutation{}, err
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE group_call_invites SET status='accepted', updated_at=? WHERE call_id=? AND invitee_user_id=? AND status='pending'`,
		req.Now, req.CallID, req.UserID); err != nil {
		return GroupCallMutation{}, err
	}
	delta := 0
	if !wasActive {
		delta = 1
	}
	call, err = bumpGroupCallVersionTx(ctx, tx, req.CallID, delta)
	if err != nil {
		return GroupCallMutation{}, err
	}
	if err := tx.Commit(); err != nil {
		return GroupCallMutation{}, err
	}
	return GroupCallMutation{Call: call, Participant: p}, nil
}

func (s *Store) LeaveGroupCall(ctx context.Context, callID, userID int64, now int) (GroupCallMutation, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return GroupCallMutation{}, err
	}
	defer tx.Rollback()
	if _, err := lockGroupCallTx(ctx, tx, callID); err != nil {
		return GroupCallMutation{}, err
	}
	p, err := scanGroupCallParticipant(tx.QueryRowContext(ctx, `SELECT `+groupCallParticipantColumns+` FROM group_call_participants WHERE call_id=? AND user_id=? AND left_call=0 FOR UPDATE`, callID, userID))
	if errors.Is(err, sql.ErrNoRows) {
		return GroupCallMutation{}, ErrGroupCallNotJoined
	}
	if err != nil {
		return GroupCallMutation{}, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE group_call_participants SET left_call=1, active_date=? WHERE call_id=? AND user_id=?`, now, callID, userID); err != nil {
		return GroupCallMutation{}, err
	}
	p.Left = true
	p.ActiveDate = now
	call, err := bumpGroupCallParticipantsTx(ctx, tx, callID, -1, now)
	if err != nil {
		return GroupCallMutation{}, err
	}
	if err := tx.Commit(); err != nil {
		return GroupCallMutation{}, err
	}
	return GroupCallMutation{Call: call, Participant: p}, nil
}

func (s *Store) DiscardGroupCall(ctx context.Context, callID int64, now int) (GroupCall, []GroupCallParticipant, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return GroupCall{}, nil, err
	}
	defer tx.Rollback()
	call, err := lockGroupCallTx(ctx, tx, callID)
	if err != nil {
		return GroupCall{}, nil, err
	}
	if !call.Active() {
		return GroupCall{}, nil, ErrGroupCallDiscarded
	}
	rows, err := tx.QueryContext(ctx, `SELECT `+groupCallParticipantColumns+` FROM group_call_participants WHERE call_id=? AND left_call=0 FOR UPDATE`, callID)
	if err != nil {
		return GroupCall{}, nil, err
	}
	var active []GroupCallParticipant
	for rows.Next() {
		p, err := scanGroupCallParticipant(rows)
		if err != nil {
			rows.Close()
			return GroupCall{}, nil, err
		}
		active = append(active, p)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return GroupCall{}, nil, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE group_call_participants SET left_call=1, active_date=? WHERE call_id=? AND left_call=0`, now, callID); err != nil {
		return GroupCall{}, nil, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE group_calls SET state='discarded', discarded_at=?, duration=GREATEST(0, ?-created_at), participants_count=0, version=version+1 WHERE call_id=?`, now, now, callID); err != nil {
		return GroupCall{}, nil, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE basic_groups SET active_call_id=0, active_call_access_hash=0, call_not_empty=0 WHERE id=? AND active_call_id=?`, call.ChatID, callID); err != nil {
		return GroupCall{}, nil, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM group_call_messages WHERE call_id=?`, callID); err != nil {
		return GroupCall{}, nil, err
	}
	updated, err := scanGroupCall(tx.QueryRowContext(ctx, `SELECT `+groupCallColumns+` FROM group_calls WHERE call_id=?`, callID))
	if err != nil {
		return GroupCall{}, nil, err
	}
	if err := tx.Commit(); err != nil {
		return GroupCall{}, nil, err
	}
	for i := range active {
		active[i].Left = true
		active[i].ActiveDate = now
	}
	return updated, active, nil
}

func (s *Store) TouchParticipant(ctx context.Context, callID, userID int64, now int) ([]int64, bool, error) {
	call, found, err := s.GetGroupCall(ctx, callID)
	if err != nil {
		return nil, false, err
	}
	if !found {
		return nil, false, ErrGroupCallInvalid
	}
	if !call.Active() {
		return nil, false, nil
	}
	var ssrc int64
	err = s.DB.QueryRowContext(ctx, `SELECT ssrc FROM group_call_participants WHERE call_id=? AND user_id=? AND left_call=0`, callID, userID).Scan(&ssrc)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if _, err := s.DB.ExecContext(ctx, `UPDATE group_call_participants SET last_check_date=?, active_date=? WHERE call_id=? AND user_id=? AND left_call=0`, now, now, callID, userID); err != nil {
		return nil, false, err
	}
	return []int64{ssrc}, true, nil
}

func (s *Store) GetGroupCallParticipant(ctx context.Context, callID, userID int64) (GroupCallParticipant, bool, error) {
	p, err := scanGroupCallParticipant(s.DB.QueryRowContext(ctx, `SELECT `+groupCallParticipantColumns+` FROM group_call_participants WHERE call_id=? AND user_id=?`, callID, userID))
	if errors.Is(err, sql.ErrNoRows) {
		return GroupCallParticipant{}, false, nil
	}
	if err != nil {
		return GroupCallParticipant{}, false, err
	}
	return p, true, nil
}

func (s *Store) ListGroupCallParticipants(ctx context.Context, callID int64, offset string, limit int) (GroupCallParticipantPage, error) {
	if limit <= 0 || limit > 200 {
		limit = 200
	}
	call, found, err := s.GetGroupCall(ctx, callID)
	if err != nil {
		return GroupCallParticipantPage{}, err
	}
	if !found {
		return GroupCallParticipantPage{}, ErrGroupCallInvalid
	}
	page := GroupCallParticipantPage{Version: call.Version}
	if err := s.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM group_call_participants WHERE call_id=? AND left_call=0`, callID).Scan(&page.Count); err != nil {
		return GroupCallParticipantPage{}, err
	}
	offDate, offUser, hasOffset := parseGroupCallOffset(offset)
	query := `SELECT ` + groupCallParticipantColumns + ` FROM group_call_participants WHERE call_id=? AND left_call=0`
	args := []any{callID}
	if hasOffset {
		query += ` AND (join_date > ? OR (join_date = ? AND user_id > ?))`
		args = append(args, offDate, offDate, offUser)
	}
	query += fmt.Sprintf(` ORDER BY join_date ASC, user_id ASC LIMIT %d`, limit)
	rows, err := s.DB.QueryContext(ctx, query, args...)
	if err != nil {
		return GroupCallParticipantPage{}, err
	}
	defer rows.Close()
	for rows.Next() {
		p, err := scanGroupCallParticipant(rows)
		if err != nil {
			return GroupCallParticipantPage{}, err
		}
		page.Participants = append(page.Participants, p)
	}
	if err := rows.Err(); err != nil {
		return GroupCallParticipantPage{}, err
	}
	if n := len(page.Participants); n == limit && n < page.Count {
		last := page.Participants[n-1]
		page.NextOffset = fmt.Sprintf("j:%d:%d", last.JoinDate, last.UserID)
	}
	return page, nil
}

func parseGroupCallOffset(offset string) (int, int64, bool) {
	if offset == "" {
		return 0, 0, false
	}
	var d int
	var u int64
	if _, err := fmt.Sscanf(offset, "j:%d:%d", &d, &u); err != nil {
		return 0, 0, false
	}
	return d, u, true
}

func applyGroupCallParticipantUpdate(p *GroupCallParticipant, u GroupCallParticipantUpdate) bool {
	changed := false
	if u.Muted != nil && p.Muted != *u.Muted {
		p.Muted = *u.Muted
		changed = true
	}
	if u.MutedByAdmin != nil && p.MutedByAdmin != *u.MutedByAdmin {
		p.MutedByAdmin = *u.MutedByAdmin
		changed = true
	}
	if u.VolumeByAdmin != nil && p.VolumeByAdmin != *u.VolumeByAdmin {
		p.VolumeByAdmin = *u.VolumeByAdmin
		changed = true
	}
	if u.RaiseHandRating != nil && p.RaiseHandRating != *u.RaiseHandRating {
		p.RaiseHandRating = *u.RaiseHandRating
		changed = true
	}
	if u.VideoJSON != nil && string(p.VideoJSON) != string(*u.VideoJSON) {
		p.VideoJSON = append([]byte(nil), *u.VideoJSON...)
		changed = true
	}
	if u.PresentationJSON != nil && string(p.PresentationJSON) != string(*u.PresentationJSON) {
		p.PresentationJSON = append([]byte(nil), *u.PresentationJSON...)
		changed = true
	}
	return changed
}

func (s *Store) UpdateGroupCallParticipant(ctx context.Context, callID, userID int64, update GroupCallParticipantUpdate) (GroupCallMutation, bool, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return GroupCallMutation{}, false, err
	}
	defer tx.Rollback()
	call, err := lockGroupCallTx(ctx, tx, callID)
	if err != nil {
		return GroupCallMutation{}, false, err
	}
	if !call.Active() {
		return GroupCallMutation{}, false, ErrGroupCallDiscarded
	}
	p, err := scanGroupCallParticipant(tx.QueryRowContext(ctx, `SELECT `+groupCallParticipantColumns+` FROM group_call_participants WHERE call_id=? AND user_id=? FOR UPDATE`, callID, userID))
	if errors.Is(err, sql.ErrNoRows) {
		return GroupCallMutation{}, false, ErrGroupCallNotJoined
	}
	if err != nil {
		return GroupCallMutation{}, false, err
	}
	if p.Left {
		return GroupCallMutation{}, false, ErrGroupCallNotJoined
	}
	if !applyGroupCallParticipantUpdate(&p, update) {
		return GroupCallMutation{Call: call, Participant: p}, false, nil
	}
	if update.Now > 0 {
		p.ActiveDate = update.Now
	}
	if _, err := tx.ExecContext(ctx, `UPDATE group_call_participants SET muted=?, muted_by_admin=?, volume_by_admin=?, raise_hand_rating=?, video_json=?, presentation_json=?, active_date=? WHERE call_id=? AND user_id=?`,
		p.Muted, p.MutedByAdmin, p.VolumeByAdmin, p.RaiseHandRating, groupCallNullableText(p.VideoJSON), groupCallNullableText(p.PresentationJSON), p.ActiveDate, callID, userID); err != nil {
		return GroupCallMutation{}, false, err
	}
	call, err = bumpGroupCallVersionTx(ctx, tx, callID, 0)
	if err != nil {
		return GroupCallMutation{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return GroupCallMutation{}, false, err
	}
	return GroupCallMutation{Call: call, Participant: p}, true, nil
}

func (s *Store) SetGroupCallTitle(ctx context.Context, callID int64, title string) (GroupCall, bool, error) {
	call, found, err := s.GetGroupCall(ctx, callID)
	if err != nil {
		return GroupCall{}, false, err
	}
	if !found {
		return GroupCall{}, false, ErrGroupCallInvalid
	}
	if _, err := s.DB.ExecContext(ctx, `UPDATE group_calls SET title=? WHERE call_id=?`, title, callID); err != nil {
		return GroupCall{}, false, err
	}
	call.Title = title
	return call, true, nil
}

func (s *Store) SetGroupCallJoinMuted(ctx context.Context, callID int64, joinMuted bool) (GroupCall, bool, error) {
	call, found, err := s.GetGroupCall(ctx, callID)
	if err != nil {
		return GroupCall{}, false, err
	}
	if !found {
		return GroupCall{}, false, ErrGroupCallInvalid
	}
	if call.JoinMuted == joinMuted {
		return call, false, nil
	}
	if _, err := s.DB.ExecContext(ctx, `UPDATE group_calls SET join_muted=? WHERE call_id=?`, joinMuted, callID); err != nil {
		return GroupCall{}, false, err
	}
	call.JoinMuted = joinMuted
	return call, true, nil
}

func (s *Store) SetGroupCallMessagesEnabled(ctx context.Context, callID int64, enabled bool) (GroupCall, bool, error) {
	call, found, err := s.GetGroupCall(ctx, callID)
	if err != nil {
		return GroupCall{}, false, err
	}
	if !found {
		return GroupCall{}, false, ErrGroupCallInvalid
	}
	if call.MessagesEnabled == enabled {
		return call, false, nil
	}
	if _, err := s.DB.ExecContext(ctx, `UPDATE group_calls SET messages_enabled=? WHERE call_id=?`, enabled, callID); err != nil {
		return GroupCall{}, false, err
	}
	call.MessagesEnabled = enabled
	return call, true, nil
}

func (s *Store) SetGroupCallSendPaidMessagesStars(ctx context.Context, callID, stars int64) (GroupCall, bool, error) {
	call, found, err := s.GetGroupCall(ctx, callID)
	if err != nil {
		return GroupCall{}, false, err
	}
	if !found {
		return GroupCall{}, false, ErrGroupCallInvalid
	}
	if call.SendPaidMessagesStars == stars {
		return call, false, nil
	}
	if _, err := s.DB.ExecContext(ctx, `UPDATE group_calls SET send_paid_messages_stars=? WHERE call_id=?`, stars, callID); err != nil {
		return GroupCall{}, false, err
	}
	call.SendPaidMessagesStars = stars
	return call, true, nil
}

// GroupCallMessage is one transient in-call message shown in the group call
// message overlay.
type GroupCallMessage struct {
	ID           int64
	CallID       int64
	SenderUserID int64
	FromChatID   int64
	FromAdmin    bool
	Date         int
	Text         string
	Entities     []byte
	RandomID     int64
	PaidStars    int64
}

const groupCallMessageColumns = `id, call_id, sender_user_id, from_chat_id, from_admin, date, message_text, entities, random_id, paid_stars`

func scanGroupCallMessage(row rowScanner) (GroupCallMessage, error) {
	var m GroupCallMessage
	var entities []byte
	if err := row.Scan(&m.ID, &m.CallID, &m.SenderUserID, &m.FromChatID, &m.FromAdmin, &m.Date,
		&m.Text, &entities, &m.RandomID, &m.PaidStars); err != nil {
		return GroupCallMessage{}, err
	}
	if len(entities) > 0 {
		m.Entities = append([]byte(nil), entities...)
	}
	return m, nil
}

// CreateGroupCallMessage stores an in-call message. A repeated RandomID from
// the same sender in the same call returns the existing message with dup=true.
func (s *Store) CreateGroupCallMessage(ctx context.Context, msg GroupCallMessage) (GroupCallMessage, bool, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return GroupCallMessage{}, false, err
	}
	defer tx.Rollback()
	if msg.RandomID != 0 {
		existing, err := scanGroupCallMessage(tx.QueryRowContext(ctx,
			`SELECT `+groupCallMessageColumns+` FROM group_call_messages
			 WHERE call_id=? AND sender_user_id=? AND from_chat_id=? AND random_id=? AND deleted=0 LIMIT 1`,
			msg.CallID, msg.SenderUserID, msg.FromChatID, msg.RandomID))
		if err == nil {
			if err := tx.Commit(); err != nil {
				return GroupCallMessage{}, false, err
			}
			return existing, true, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return GroupCallMessage{}, false, err
		}
	}
	result, err := tx.ExecContext(ctx,
		`INSERT INTO group_call_messages (call_id, sender_user_id, from_chat_id, from_admin, date, message_text, entities, random_id, paid_stars)
		 VALUES (?,?,?,?,?,?,?,?,?)`,
		msg.CallID, msg.SenderUserID, msg.FromChatID, msg.FromAdmin, msg.Date, msg.Text, msg.Entities, msg.RandomID, msg.PaidStars)
	if err != nil {
		return GroupCallMessage{}, false, err
	}
	id, err := result.LastInsertId()
	if err != nil {
		return GroupCallMessage{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return GroupCallMessage{}, false, err
	}
	msg.ID = id
	return msg, false, nil
}

func (s *Store) GetGroupCallMessages(ctx context.Context, callID int64, ids []int64) ([]GroupCallMessage, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")
	args := make([]any, 0, len(ids)+1)
	args = append(args, callID)
	for _, id := range ids {
		args = append(args, id)
	}
	rows, err := s.DB.QueryContext(ctx,
		`SELECT `+groupCallMessageColumns+` FROM group_call_messages
		 WHERE call_id=? AND deleted=0 AND id IN (`+placeholders+`)`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]GroupCallMessage, 0, len(ids))
	for rows.Next() {
		msg, err := scanGroupCallMessage(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, msg)
	}
	return out, rows.Err()
}

// DeleteGroupCallMessages marks the given messages deleted and returns the IDs
// that were actually deleted.
func (s *Store) DeleteGroupCallMessages(ctx context.Context, callID int64, ids []int64) ([]int, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")
	args := make([]any, 0, len(ids)+1)
	args = append(args, callID)
	for _, id := range ids {
		args = append(args, id)
	}
	rows, err := tx.QueryContext(ctx,
		`SELECT id FROM group_call_messages WHERE call_id=? AND deleted=0 AND id IN (`+placeholders+`) FOR UPDATE`, args...)
	if err != nil {
		return nil, err
	}
	deleted := make([]int64, 0, len(ids))
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		deleted = append(deleted, id)
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(deleted) == 0 {
		return nil, tx.Commit()
	}
	updatePlaceholders := strings.TrimSuffix(strings.Repeat("?,", len(deleted)), ",")
	updateArgs := make([]any, 0, len(deleted)+1)
	updateArgs = append(updateArgs, callID)
	for _, id := range deleted {
		updateArgs = append(updateArgs, id)
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE group_call_messages SET deleted=1 WHERE call_id=? AND id IN (`+updatePlaceholders+`)`, updateArgs...); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	out := make([]int, 0, len(deleted))
	for _, id := range deleted {
		out = append(out, int(id))
	}
	return out, nil
}

// DeleteGroupCallParticipantMessages deletes all messages sent by a participant
// (a user, or a group when fromChatID is non-zero) in a call.
func (s *Store) DeleteGroupCallParticipantMessages(ctx context.Context, callID, senderUserID, fromChatID int64) ([]int, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	query := `SELECT id FROM group_call_messages WHERE call_id=? AND deleted=0 AND from_chat_id=0 AND sender_user_id=? FOR UPDATE`
	args := []any{callID, senderUserID}
	if fromChatID != 0 {
		query = `SELECT id FROM group_call_messages WHERE call_id=? AND deleted=0 AND from_chat_id=? FOR UPDATE`
		args = []any{callID, fromChatID}
	}
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	deleted := make([]int64, 0)
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		deleted = append(deleted, id)
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(deleted) == 0 {
		return nil, tx.Commit()
	}
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(deleted)), ",")
	updateArgs := make([]any, 0, len(deleted)+1)
	updateArgs = append(updateArgs, callID)
	for _, id := range deleted {
		updateArgs = append(updateArgs, id)
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE group_call_messages SET deleted=1 WHERE call_id=? AND id IN (`+placeholders+`)`, updateArgs...); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	out := make([]int, 0, len(deleted))
	for _, id := range deleted {
		out = append(out, int(id))
	}
	return out, nil
}

func (s *Store) SetGroupCallRecording(ctx context.Context, callID int64, recordStartDate int, videoActive bool) (GroupCall, bool, error) {
	call, found, err := s.GetGroupCall(ctx, callID)
	if err != nil {
		return GroupCall{}, false, err
	}
	if !found {
		return GroupCall{}, false, ErrGroupCallInvalid
	}
	if call.RecordStartDate == recordStartDate && call.RecordVideoActive == videoActive {
		return call, false, nil
	}
	if _, err := s.DB.ExecContext(ctx, `UPDATE group_calls SET record_start_date=?, record_video_active=? WHERE call_id=?`, recordStartDate, videoActive, callID); err != nil {
		return GroupCall{}, false, err
	}
	call.RecordStartDate = recordStartDate
	call.RecordVideoActive = videoActive
	return call, true, nil
}

func (s *Store) SetGroupCallStartedMessageID(ctx context.Context, callID, msgID int64) error {
	_, err := s.DB.ExecContext(ctx, `UPDATE group_calls SET started_msg_id=? WHERE call_id=?`, msgID, callID)
	return err
}

func (s *Store) NextGroupCallRaiseHandRating(ctx context.Context, callID int64) (int64, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	call, err := lockGroupCallTx(ctx, tx, callID)
	if err != nil {
		return 0, err
	}
	rating := int64(call.Version) + 1
	if _, err := tx.ExecContext(ctx, `UPDATE group_calls SET version=? WHERE call_id=?`, rating, callID); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return rating, nil
}

func (s *Store) SetGroupCallParticipantOverride(ctx context.Context, callID, setterID, targetID int64, ov GroupCallParticipantOverride, clear bool) error {
	if clear {
		_, err := s.DB.ExecContext(ctx, `DELETE FROM group_call_participant_overrides WHERE call_id=? AND setter_user_id=? AND target_user_id=?`, callID, setterID, targetID)
		return err
	}
	_, err := s.DB.ExecContext(ctx, `INSERT INTO group_call_participant_overrides (call_id, setter_user_id, target_user_id, muted_by_you, volume)
		VALUES (?,?,?,?,?) ON DUPLICATE KEY UPDATE muted_by_you=VALUES(muted_by_you), volume=VALUES(volume)`,
		callID, setterID, targetID, ov.MutedByYou, ov.Volume)
	return err
}

func (s *Store) GetGroupCallParticipantOverride(ctx context.Context, callID, setterID, targetID int64) (GroupCallParticipantOverride, bool, error) {
	var ov GroupCallParticipantOverride
	err := s.DB.QueryRowContext(ctx, `SELECT muted_by_you, volume FROM group_call_participant_overrides WHERE call_id=? AND setter_user_id=? AND target_user_id=?`, callID, setterID, targetID).Scan(&ov.MutedByYou, &ov.Volume)
	if errors.Is(err, sql.ErrNoRows) {
		return GroupCallParticipantOverride{}, false, nil
	}
	if err != nil {
		return GroupCallParticipantOverride{}, false, err
	}
	return ov, true, nil
}

func uniquePositiveIDs(ids []int64) []int64 {
	out := make([]int64, 0, len(ids))
	seen := make(map[int64]bool, len(ids))
	for _, id := range ids {
		if id <= 0 || seen[id] {
			continue
		}
		seen[id] = true
		out = append(out, id)
	}
	return out
}

func sqlPlaceholders(n int) string {
	if n <= 0 {
		return ""
	}
	return strings.TrimSuffix(strings.Repeat("?,", n), ",")
}

func int64Args(ids []int64) []any {
	out := make([]any, len(ids))
	for i, id := range ids {
		out[i] = id
	}
	return out
}

// RemoveConferenceCallParticipants accepts an E2E removal block (for
// participants that joined with a chain block) and/or kicks active
// participants out of the media room.
func (s *Store) RemoveConferenceCallParticipants(ctx context.Context, req RemoveConferenceCallParticipantsRequest) (RemoveConferenceCallParticipantsResult, error) {
	if req.CallID == 0 || len(req.TargetUserIDs) == 0 || req.OnlyLeft == req.Kick {
		return RemoveConferenceCallParticipantsResult{}, ErrGroupCallInvalid
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return RemoveConferenceCallParticipantsResult{}, err
	}
	defer tx.Rollback()
	call, err := lockGroupCallTx(ctx, tx, req.CallID)
	if err != nil {
		return RemoveConferenceCallParticipantsResult{}, err
	}
	if !call.Conference() {
		return RemoveConferenceCallParticipantsResult{}, ErrGroupCallInvalid
	}
	if !call.Active() {
		return RemoveConferenceCallParticipantsResult{}, ErrGroupCallDiscarded
	}
	targets := uniquePositiveIDs(req.TargetUserIDs)
	if len(targets) == 0 {
		if err := tx.Commit(); err != nil {
			return RemoveConferenceCallParticipantsResult{}, err
		}
		return RemoveConferenceCallParticipantsResult{Call: call}, nil
	}
	args := append([]any{req.CallID}, int64Args(targets)...)
	rows, err := tx.QueryContext(ctx,
		`SELECT `+groupCallParticipantColumns+` FROM group_call_participants WHERE call_id=? AND user_id IN (`+sqlPlaceholders(len(targets))+`) FOR UPDATE`, args...)
	if err != nil {
		return RemoveConferenceCallParticipantsResult{}, err
	}
	byID := make(map[int64]GroupCallParticipant, len(targets))
	for rows.Next() {
		p, err := scanGroupCallParticipant(rows)
		if err != nil {
			rows.Close()
			return RemoveConferenceCallParticipantsResult{}, err
		}
		byID[p.UserID] = p
	}
	if err := rows.Close(); err != nil {
		return RemoveConferenceCallParticipantsResult{}, err
	}
	if err := rows.Err(); err != nil {
		return RemoveConferenceCallParticipantsResult{}, err
	}
	var e2eTargets, mediaTargets []int64
	for _, targetID := range targets {
		p, ok := byID[targetID]
		if !ok {
			continue
		}
		hasE2EMarker := len(p.JoinBlock) > 0
		if req.OnlyLeft {
			if p.Left && hasE2EMarker {
				e2eTargets = append(e2eTargets, targetID)
			}
			continue
		}
		if req.Kick {
			if hasE2EMarker {
				e2eTargets = append(e2eTargets, targetID)
			}
			if !p.Left {
				mediaTargets = append(mediaTargets, targetID)
			}
		}
	}
	out := RemoveConferenceCallParticipantsResult{Call: call}
	if len(e2eTargets) > 0 {
		if len(req.Block) == 0 {
			return RemoveConferenceCallParticipantsResult{}, ErrConferenceChainInvalid
		}
		block, err := appendGroupCallChainBlockTx(ctx, tx, GroupCallChainBlock{
			CallID:       req.CallID,
			SubChainID:   0,
			Offset:       -1,
			AuthorUserID: req.AuthorUserID,
			Block:        req.Block,
			CreatedAt:    req.Now,
		})
		if err != nil {
			return RemoveConferenceCallParticipantsResult{}, err
		}
		out.ChainBlock = block
		out.ChainBlockAppended = true
		clearArgs := append([]any{req.CallID}, int64Args(e2eTargets)...)
		if _, err := tx.ExecContext(ctx,
			`UPDATE group_call_participants SET public_key=NULL, join_block=NULL WHERE call_id=? AND user_id IN (`+sqlPlaceholders(len(e2eTargets))+`)`, clearArgs...); err != nil {
			return RemoveConferenceCallParticipantsResult{}, err
		}
	}
	if len(mediaTargets) > 0 {
		var changed []GroupCallParticipant
		for _, id := range mediaTargets {
			p := byID[id]
			if p.Left {
				continue
			}
			p.Left = true
			p.ActiveDate = req.Now
			changed = append(changed, p)
		}
		if len(changed) > 0 {
			updArgs := append([]any{req.Now, req.CallID}, int64Args(mediaTargets)...)
			if _, err := tx.ExecContext(ctx,
				`UPDATE group_call_participants SET left_call=1, active_date=? WHERE call_id=? AND user_id IN (`+sqlPlaceholders(len(mediaTargets))+`) AND left_call=0`, updArgs...); err != nil {
				return RemoveConferenceCallParticipantsResult{}, err
			}
			out.ParticipantsChanged = changed
			call, err = bumpGroupCallParticipantsTx(ctx, tx, req.CallID, -len(changed), req.Now)
			if err != nil {
				return RemoveConferenceCallParticipantsResult{}, err
			}
			out.Call = call
		}
	}
	if err := tx.Commit(); err != nil {
		return RemoveConferenceCallParticipantsResult{}, err
	}
	return out, nil
}

func appendGroupCallChainBlockTx(ctx context.Context, tx *sql.Tx, block GroupCallChainBlock) (GroupCallChainBlock, error) {
	if block.CallID == 0 || len(block.Block) == 0 {
		return GroupCallChainBlock{}, ErrGroupCallInvalid
	}
	var one int
	err := tx.QueryRowContext(ctx,
		`SELECT 1 FROM group_call_chain_blocks WHERE call_id=? AND sub_chain_id=? AND block=? LIMIT 1`,
		block.CallID, block.SubChainID, block.Block).Scan(&one)
	if err == nil {
		return GroupCallChainBlock{}, ErrConferenceChainInvalid
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return GroupCallChainBlock{}, err
	}
	var nextOffset int
	if err := tx.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(block_offset)+1, 0) FROM group_call_chain_blocks WHERE call_id=? AND sub_chain_id=?`,
		block.CallID, block.SubChainID).Scan(&nextOffset); err != nil {
		return GroupCallChainBlock{}, err
	}
	if block.Offset < 0 {
		block.Offset = nextOffset
	}
	if block.Offset != nextOffset {
		return GroupCallChainBlock{}, ErrConferenceChainInvalid
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO group_call_chain_blocks (call_id, sub_chain_id, block_offset, author_user_id, block, created_at) VALUES (?,?,?,?,?,?)`,
		block.CallID, block.SubChainID, block.Offset, block.AuthorUserID, block.Block, block.CreatedAt); err != nil {
		var me *mysql.MySQLError
		if errors.As(err, &me) && me.Number == 1062 {
			return GroupCallChainBlock{}, ErrConferenceChainInvalid
		}
		return GroupCallChainBlock{}, err
	}
	return block, nil
}

func (s *Store) AppendGroupCallChainBlock(ctx context.Context, block GroupCallChainBlock) (GroupCallChainBlock, error) {
	if block.CallID == 0 || len(block.Block) == 0 {
		return GroupCallChainBlock{}, ErrGroupCallInvalid
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return GroupCallChainBlock{}, err
	}
	defer tx.Rollback()
	call, err := lockGroupCallTx(ctx, tx, block.CallID)
	if err != nil {
		return GroupCallChainBlock{}, err
	}
	if !call.Conference() {
		return GroupCallChainBlock{}, ErrGroupCallInvalid
	}
	block, err = appendGroupCallChainBlockTx(ctx, tx, block)
	if err != nil {
		return GroupCallChainBlock{}, err
	}
	if err := tx.Commit(); err != nil {
		return GroupCallChainBlock{}, err
	}
	return block, nil
}

func (s *Store) ListGroupCallChainBlocks(ctx context.Context, callID int64, subChainID, offset, limit int) (GroupCallChainBlockPage, error) {
	if limit <= 0 || limit > 100 {
		limit = 100
	}
	if offset == GroupCallChainBlockLatestOffset {
		var block GroupCallChainBlock
		err := s.DB.QueryRowContext(ctx,
			`SELECT call_id, sub_chain_id, block_offset, author_user_id, block, created_at
			 FROM group_call_chain_blocks WHERE call_id=? AND sub_chain_id=? ORDER BY block_offset DESC LIMIT 1`,
			callID, subChainID).Scan(&block.CallID, &block.SubChainID, &block.Offset, &block.AuthorUserID, &block.Block, &block.CreatedAt)
		if errors.Is(err, sql.ErrNoRows) {
			return GroupCallChainBlockPage{NextOffset: 0}, nil
		}
		if err != nil {
			return GroupCallChainBlockPage{}, err
		}
		return GroupCallChainBlockPage{Blocks: []GroupCallChainBlock{block}, NextOffset: block.Offset + 1}, nil
	}
	if offset < 0 {
		return GroupCallChainBlockPage{}, ErrGroupCallInvalid
	}
	rows, err := s.DB.QueryContext(ctx,
		`SELECT call_id, sub_chain_id, block_offset, author_user_id, block, created_at
		 FROM group_call_chain_blocks WHERE call_id=? AND sub_chain_id=? AND block_offset>=? ORDER BY block_offset ASC LIMIT ?`,
		callID, subChainID, offset, limit)
	if err != nil {
		return GroupCallChainBlockPage{}, err
	}
	defer rows.Close()
	page := GroupCallChainBlockPage{NextOffset: offset}
	for rows.Next() {
		var block GroupCallChainBlock
		if err := rows.Scan(&block.CallID, &block.SubChainID, &block.Offset, &block.AuthorUserID, &block.Block, &block.CreatedAt); err != nil {
			return GroupCallChainBlockPage{}, err
		}
		page.Blocks = append(page.Blocks, block)
		page.NextOffset = block.Offset + 1
	}
	return page, rows.Err()
}

func (s *Store) SweepStaleGroupCallParticipants(ctx context.Context, checkOlderThan, now, limit int) ([]GroupCallMutation, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.DB.QueryContext(ctx, `SELECT p.call_id, p.user_id FROM group_call_participants p JOIN group_calls c ON c.call_id=p.call_id AND c.state='active'
		WHERE p.left_call=0 AND p.last_check_date < ? ORDER BY p.call_id, p.user_id LIMIT ?`, checkOlderThan, limit)
	if err != nil {
		return nil, err
	}
	type key struct{ callID, userID int64 }
	var stale []key
	for rows.Next() {
		var k key
		if err := rows.Scan(&k.callID, &k.userID); err != nil {
			rows.Close()
			return nil, err
		}
		stale = append(stale, k)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	var out []GroupCallMutation
	for _, k := range stale {
		mut, err := s.LeaveGroupCall(ctx, k.callID, k.userID, now)
		if errors.Is(err, ErrGroupCallNotJoined) || errors.Is(err, ErrGroupCallInvalid) || errors.Is(err, ErrGroupCallDiscarded) {
			continue
		}
		if err != nil {
			return out, err
		}
		out = append(out, mut)
	}
	return out, nil
}

func (s *Store) GetGroupCallRtmpStreamKey(ctx context.Context, chatID int64) (string, bool, error) {
	var key string
	err := s.DB.QueryRowContext(ctx, `SELECT stream_key FROM group_call_rtmp_keys WHERE chat_id=?`, chatID).Scan(&key)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return key, true, nil
}

func (s *Store) SetGroupCallRtmpStreamKey(ctx context.Context, chatID int64, key string, now int) error {
	if chatID == 0 || key == "" {
		return ErrGroupCallInvalid
	}
	_, err := s.DB.ExecContext(ctx, `INSERT INTO group_call_rtmp_keys (chat_id, stream_key, updated_at) VALUES (?,?,?)
		ON DUPLICATE KEY UPDATE stream_key=VALUES(stream_key), updated_at=VALUES(updated_at)`, chatID, key, now)
	return err
}

func (s *Store) StartScheduledGroupCall(ctx context.Context, callID int64) (GroupCall, bool, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return GroupCall{}, false, err
	}
	defer tx.Rollback()
	call, err := lockGroupCallTx(ctx, tx, callID)
	if err != nil {
		return GroupCall{}, false, err
	}
	if !call.Active() {
		return GroupCall{}, false, ErrGroupCallDiscarded
	}
	if call.ScheduleDate == 0 {
		if err := tx.Commit(); err != nil {
			return GroupCall{}, false, err
		}
		return call, false, nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE group_calls SET schedule_date=0 WHERE call_id=?`, callID); err != nil {
		return GroupCall{}, false, err
	}
	call.ScheduleDate = 0
	if err := tx.Commit(); err != nil {
		return GroupCall{}, false, err
	}
	return call, true, nil
}

func (s *Store) SetGroupCallScheduleSubscription(ctx context.Context, callID, userID int64, subscribed bool) error {
	if callID == 0 || userID == 0 {
		return ErrGroupCallInvalid
	}
	if !subscribed {
		_, err := s.DB.ExecContext(ctx, `DELETE FROM group_call_schedule_subscribers WHERE call_id=? AND user_id=?`, callID, userID)
		return err
	}
	_, err := s.DB.ExecContext(ctx, `INSERT INTO group_call_schedule_subscribers (call_id, user_id) VALUES (?,?) ON DUPLICATE KEY UPDATE call_id=call_id`, callID, userID)
	return err
}

func (s *Store) ListGroupCallScheduleSubscribers(ctx context.Context, callID int64) ([]int64, error) {
	rows, err := s.DB.QueryContext(ctx, `SELECT user_id FROM group_call_schedule_subscribers WHERE call_id=? ORDER BY user_id`, callID)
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

func (s *Store) SaveGroupCallDefaultJoinAs(ctx context.Context, userID, chatID int64, peerType string, peerID int64) error {
	_, err := s.DB.ExecContext(ctx, `INSERT INTO group_call_default_join_as (user_id, chat_id, peer_type, peer_id) VALUES (?,?,?,?)
		ON DUPLICATE KEY UPDATE peer_type=VALUES(peer_type), peer_id=VALUES(peer_id)`, userID, chatID, peerType, peerID)
	return err
}

func (s *Store) GetGroupCallDefaultJoinAs(ctx context.Context, userID, chatID int64) (string, int64, bool, error) {
	var peerType string
	var peerID int64
	err := s.DB.QueryRowContext(ctx, `SELECT peer_type, peer_id FROM group_call_default_join_as WHERE user_id=? AND chat_id=?`, userID, chatID).Scan(&peerType, &peerID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", 0, false, nil
	}
	if err != nil {
		return "", 0, false, err
	}
	return peerType, peerID, true, nil
}

func (s *Store) SetBasicGroupActiveCall(ctx context.Context, chatID, callID, accessHash int64, notEmpty bool) error {
	if callID == 0 {
		accessHash = 0
		notEmpty = false
	}
	res, err := s.DB.ExecContext(ctx, `UPDATE basic_groups SET active_call_id=?, active_call_access_hash=?, call_not_empty=? WHERE id=?`, callID, accessHash, boolInt(notEmpty), chatID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		// MySQL reports 0 when the values are unchanged; check existence.
		var one int
		if err := s.DB.QueryRowContext(ctx, `SELECT 1 FROM basic_groups WHERE id=?`, chatID).Scan(&one); errors.Is(err, sql.ErrNoRows) {
			return ErrBasicGroupNotFound
		} else if err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) BasicGroupMemberIDs(ctx context.Context, chatID int64) ([]int64, error) {
	rows, err := s.DB.QueryContext(ctx, `SELECT user_id FROM basic_group_members WHERE chat_id=? ORDER BY joined_at,user_id`, chatID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// AddBasicGroupServiceMessagePayload inserts a service message carrying a JSON
// payload (used by group call started/ended/scheduled/invite actions).
func (s *Store) AddBasicGroupServiceMessagePayload(ctx context.Context, fromID, chatID int64, action int, payload string, date int) (*Message, map[int64]int, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback()
	msg, pts, err := addBasicGroupServiceMessageTx(ctx, tx, ServiceMessageRequest{FromID: fromID, ToID: chatID, Text: payload, Action: action, Date: date, NoTTL: true})
	if err != nil {
		return nil, nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, err
	}
	return msg, pts, nil
}
