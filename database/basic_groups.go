package database

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/gotd/td/layerx"
)

var (
	ErrBasicGroupNotModified             = errors.New("basic group unchanged")
	ErrBasicGroupNotFound                = errors.New("basic group not found")
	ErrBasicGroupNotMember               = errors.New("user is not a basic group member")
	ErrBasicGroupNotOwner                = errors.New("user is not the basic group owner")
	ErrBasicGroupMemberExists            = errors.New("user is already a basic group member")
	ErrBasicGroupInviteInvalid           = errors.New("basic group invite is invalid")
	ErrBasicGroupInviteExpired           = errors.New("basic group invite has expired")
	ErrBasicGroupInviteLimit             = errors.New("basic group invite usage limit reached")
	ErrBasicGroupInviteRequestSent       = errors.New("basic group join request already sent")
	ErrBasicGroupInvitePermanent         = errors.New("basic group permanent invite cannot become temporary")
	ErrBasicGroupInviteExpireInvalid     = errors.New("basic group invite expire date is invalid")
	ErrBasicGroupInviteUsageLimitInvalid = errors.New("basic group invite usage limit is invalid")
	ErrBasicGroupInviteTitleInvalid      = errors.New("basic group invite title is invalid")
	ErrBasicGroupJoinRequestMissing      = errors.New("basic group join request is missing")
	ErrBasicGroupPermission              = errors.New("basic group permission denied")
)

const BasicGroupIDStart int64 = -1000000000

// isBasicGroupPeerID reports whether a message peer id is a basic group chat id.
func isBasicGroupPeerID(id int64) bool {
	return id <= BasicGroupIDStart && id > -1000000000000
}

const (
	BasicGroupBanViewMessages uint64 = 1 << iota
	BasicGroupBanSendMessages
	BasicGroupBanSendMedia
	BasicGroupBanSendStickers
	BasicGroupBanSendGifs
	BasicGroupBanSendGames
	BasicGroupBanSendInline
	BasicGroupBanEmbedLinks
	BasicGroupBanSendPolls
	BasicGroupBanChangeInfo
	BasicGroupBanInviteUsers
	BasicGroupBanPinMessages
	BasicGroupBanManageTopics
	BasicGroupBanSendPhotos
	BasicGroupBanSendVideos
	BasicGroupBanSendRoundVideos
	BasicGroupBanSendAudios
	BasicGroupBanSendVoices
	BasicGroupBanSendDocs
	BasicGroupBanSendPlain
	BasicGroupBanEditRank
	BasicGroupBanSendReactions
	BasicGroupBanManageLinkedPeers
)

// 经典群 layerx tl
const (
	ServiceActionChatCreate          = int(layerx.SymMessageActionChatCreate)
	ServiceActionChatEditTitle       = int(layerx.SymMessageActionChatEditTitle)
	ServiceActionChatEditPhoto       = int(layerx.SymMessageActionChatEditPhoto)
	ServiceActionChatDeletePhoto     = int(layerx.SymMessageActionChatDeletePhoto)
	ServiceActionChatAddUser         = int(layerx.SymMessageActionChatAddUser)
	ServiceActionChatJoinedByLink    = int(layerx.SymMessageActionChatJoinedByLink)
	ServiceActionChatJoinedByRequest = int(layerx.SymMessageActionChatJoinedByRequest)
	ServiceActionChatDeleteUser      = int(layerx.SymMessageActionChatDeleteUser)
	ServiceActionGroupCall           = int(layerx.SymMessageActionGroupCall)
	ServiceActionGroupCallScheduled  = int(layerx.SymMessageActionGroupCallScheduled)
	ServiceActionInviteToGroupCall   = int(layerx.SymMessageActionInviteToGroupCall)
	ServiceActionConferenceCall      = int(layerx.SymMessageActionConferenceCall)
	// 电话rpc层存储的私密通话记录操作 action_int/action_long
	ServiceActionPhoneCall = 2
)

// 通过messages.addChatUser.fwd_limit与受邀用户共享的最近消息的最大数量
const maxBasicGroupSharedHistory = 100

// basic群id启始
const basicGroupIDFloor int64 = -1000000000000

// 将(from_id=? OR to_id=?) 这一谓词限定在私聊会话范围内
// 当查看者被移除或被禁止查看时，message就不会错误地归于发送者名下
const privateMessageBranch = `((m.from_id=? OR m.to_id=?) AND m.to_id>-1000000000)`

// 当bgm在bg中未被禁止查看时，basicGroupViewAllowed 为真
const basicGroupViewAllowed = `(bgm.role IN ('owner','admin') OR (bg.default_rights_until>0 AND bg.default_rights_until<=UNIX_TIMESTAMP()) OR (bg.default_banned_rights & 1)=0)`

// 返回一个sql谓词，用于筛选 viewerID可见的basic group中的消息
// 该谓词会强制执行每个成员各自的available_min_id，并遵循群组的view_messages ban
// 新成员的可见范围从其加入群组时的service message开始,pre_history_hidden始终处于启用状态
// basicGroupPeerCond matches messages whose to_id is a basic group chat id.
func basicGroupPeerCond(alias string) string {
	return alias + `.to_id<=` + strconv.FormatInt(BasicGroupIDStart, 10) + ` AND ` + alias + `.to_id>` + strconv.FormatInt(basicGroupIDFloor, 10)
}

func basicGroupVisibleFilter(alias string) string {
	return alias + `.to_id<=` + strconv.FormatInt(BasicGroupIDStart, 10) + ` AND ` + alias + `.to_id>` + strconv.FormatInt(basicGroupIDFloor, 10) + ` AND EXISTS (
		SELECT 1 FROM basic_group_members bgm JOIN basic_groups bg ON bg.id=bgm.chat_id
		WHERE bgm.chat_id=` + alias + `.to_id AND bgm.user_id=? AND ` + alias + `.id>=bgm.available_min_id AND ` + basicGroupViewAllowed + `)`
}

type basicGroupCreateAction struct {
	Title string  `json:"title"`
	Users []int64 `json:"users"`
}

type BasicGroup struct {
	ID                   int64
	Title                string
	About                string
	PhotoID              int64
	DefaultBannedRights  uint64
	DefaultRightsUntil   int
	NoForwards           bool
	ActiveCallID         int64
	ActiveCallAccessHash int64
	CallNotEmpty         bool
	CreatorID            int64
	ViewerRole           string
	ViewerAvailableMinID int64
	Version              int
	CreatedAt            int
	TTLPeriod            int
	MemberCount          int
	MemberPts            map[int64]int
}

type BasicGroupMember struct {
	UserID         int64
	InviterID      int64
	Role           string
	JoinedAt       int
	AvailableMinID int64
	InviteKey      string
	Rank           string
}

// 通过邀请链接加入的成员
type BasicGroupInviteImporter struct {
	UserID int64
	Date   int
}

// 一条在加入群组前与受邀成员共享的消息
// 其中还包含了该成员在相应 NewMessage更新中所对应的pts
type BasicGroupSharedUpdate struct {
	MessageID int64
	Pts       int
}

type BasicGroupInvite struct {
	Key           string
	ChatID        int64
	CreatorID     int64
	CreatedAt     int
	ExpireDate    int
	UsageLimit    int
	Usage         int
	Requested     int
	Title         string
	RequestNeeded bool
	Revoked       bool
}

// 通过邀请链接申请加入basic群组 需经管理员批准的待处理请求
type BasicGroupJoinRequest struct {
	ChatID    int64
	UserID    int64
	InviteKey string
	Date      int
	About     string
}

func (s *Store) CreateBasicGroup(ctx context.Context, creatorID int64, title string, memberIDs []int64) (*BasicGroup, error) {
	if creatorID <= 0 || len(title) == 0 || len(memberIDs) > 199 {
		return nil, fmt.Errorf("create basic group: invalid request")
	}
	now := int(time.Now().Unix())
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var id int64
	if err := tx.QueryRowContext(ctx, `SELECT next_id FROM basic_group_id_sequence WHERE id=1 FOR UPDATE`).Scan(&id); err != nil {
		return nil, err
	}
	if id > BasicGroupIDStart || id <= -1000000000000 {
		return nil, fmt.Errorf("create basic group: id range exhausted")
	}
	if _, err := tx.ExecContext(ctx, `UPDATE basic_group_id_sequence SET next_id=? WHERE id=1`, id-1); err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO basic_groups (id,title,creator_id,version,created_at) VALUES (?,?,?,1,?)`, id, title, creatorID, now); err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO basic_group_members (chat_id,user_id,inviter_id,role,joined_at) VALUES (?,?,?,'owner',?)`, id, creatorID, creatorID, now); err != nil {
		return nil, err
	}
	seen := map[int64]bool{creatorID: true}
	groupUserIDs := []int64{creatorID}
	for _, userID := range memberIDs {
		if userID <= 0 || seen[userID] {
			continue
		}
		seen[userID] = true
		groupUserIDs = append(groupUserIDs, userID)
		if _, err := tx.ExecContext(ctx, `INSERT INTO basic_group_members (chat_id,user_id,inviter_id,role,joined_at) VALUES (?,?,?,'member',?)`, id, userID, creatorID, now); err != nil {
			return nil, err
		}
	}
	defaultInvite, err := NewBasicGroupInviteKey()
	if err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO basic_group_invites (invite_key,chat_id,creator_id,created_at,expire_date,usage_limit,title) VALUES (?,?,?,?,0,0,'')`, defaultInvite, id, creatorID, now); err != nil {
		return nil, err
	}
	payload, err := json.Marshal(basicGroupCreateAction{Title: title, Users: groupUserIDs})
	if err != nil {
		return nil, err
	}
	service, _, _, err := addServiceMessageTx(ctx, tx, ServiceMessageRequest{
		FromID: creatorID, ToID: id, Text: string(payload), Action: ServiceActionChatCreate, Date: now, NoTTL: true,
	})
	if err != nil {
		return nil, err
	}
	memberPts := make(map[int64]int, len(groupUserIDs)-1)
	for _, userID := range groupUserIDs {
		if userID == creatorID {
			continue
		}
		pts, err := nextPtsTx(ctx, tx, userID, now)
		if err != nil {
			return nil, err
		}
		if err := appendUpdateTx(ctx, tx, userID, pts, now, UpdateKindNewMessage, service.ID, id); err != nil {
			return nil, err
		}
		memberPts[userID] = pts
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &BasicGroup{ID: id, Title: title, CreatorID: creatorID, Version: 1, CreatedAt: now, MemberPts: memberPts}, nil
}

// 让新创建的空群组对那些要求每个会话都必须包含一条置顶消息的客户端可见
func (s *Store) BackfillEmptyBasicGroupMessages(ctx context.Context) error {
	rows, err := s.DB.QueryContext(ctx, `SELECT g.id,g.title,g.creator_id,g.created_at FROM basic_groups g WHERE NOT EXISTS (SELECT 1 FROM messages m WHERE m.to_id=g.id) ORDER BY g.id`)
	if err != nil {
		return err
	}
	groups := make([]BasicGroup, 0)
	for rows.Next() {
		var group BasicGroup
		if err := rows.Scan(&group.ID, &group.Title, &group.CreatorID, &group.CreatedAt); err != nil {
			rows.Close()
			return err
		}
		groups = append(groups, group)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, group := range groups {
		_, members, err := s.GetBasicGroup(ctx, group.CreatorID, group.ID)
		if err != nil {
			return err
		}
		users := make([]int64, 0, len(members))
		for _, member := range members {
			users = append(users, member.UserID)
		}
		payload, err := json.Marshal(basicGroupCreateAction{Title: group.Title, Users: users})
		if err != nil {
			return err
		}
		msg, _, _, err := s.AddServiceMessageEx(ctx, ServiceMessageRequest{
			FromID: group.CreatorID, ToID: group.ID, Text: string(payload), Action: ServiceActionChatCreate,
			Date: group.CreatedAt, NoTTL: true,
		})
		if err != nil {
			return err
		}
		for _, member := range members {
			if member.UserID == group.CreatorID {
				continue
			}
			if _, err := s.RecordBasicGroupMessageForUser(ctx, member.UserID, msg.ID, group.ID, group.CreatedAt); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Store) GetBasicGroup(ctx context.Context, userID, chatID int64) (*BasicGroup, []BasicGroupMember, error) {
	var group BasicGroup
	err := s.DB.QueryRowContext(ctx, `SELECT g.id,g.title,g.about,g.photo_id,g.default_banned_rights,g.default_rights_until,g.no_forwards,g.creator_id,g.version,g.created_at,g.active_call_id,g.active_call_access_hash,g.call_not_empty,g.ttl_period,m.role,m.available_min_id FROM basic_groups g JOIN basic_group_members m ON m.chat_id=g.id WHERE g.id=? AND m.user_id=?`, chatID, userID).Scan(&group.ID, &group.Title, &group.About, &group.PhotoID, &group.DefaultBannedRights, &group.DefaultRightsUntil, &group.NoForwards, &group.CreatorID, &group.Version, &group.CreatedAt, &group.ActiveCallID, &group.ActiveCallAccessHash, &group.CallNotEmpty, &group.TTLPeriod, &group.ViewerRole, &group.ViewerAvailableMinID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, ErrBasicGroupNotFound
	}
	if err != nil {
		return nil, nil, err
	}
	rows, err := s.DB.QueryContext(ctx, `SELECT user_id,inviter_id,role,joined_at,available_min_id,invite_key,rank_title FROM basic_group_members WHERE chat_id=? ORDER BY joined_at,user_id`, chatID)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	members := make([]BasicGroupMember, 0)
	for rows.Next() {
		var member BasicGroupMember
		if err := rows.Scan(&member.UserID, &member.InviterID, &member.Role, &member.JoinedAt, &member.AvailableMinID, &member.InviteKey, &member.Rank); err != nil {
			return nil, nil, err
		}
		members = append(members, member)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return &group, members, nil
}

// 返回群组元数据，查看者的角色以及成员数量，且无需加载完整的成员列表。。。
func (s *Store) GetBasicGroupViewer(ctx context.Context, userID, chatID int64) (*BasicGroup, error) {
	var group BasicGroup
	err := s.DB.QueryRowContext(ctx, `SELECT g.id,g.title,g.about,g.photo_id,g.default_banned_rights,g.default_rights_until,g.no_forwards,g.creator_id,g.version,g.created_at,g.active_call_id,g.active_call_access_hash,g.call_not_empty,g.ttl_period,m.role,m.available_min_id,(SELECT COUNT(*) FROM basic_group_members gm WHERE gm.chat_id=g.id) FROM basic_groups g JOIN basic_group_members m ON m.chat_id=g.id WHERE g.id=? AND m.user_id=?`, chatID, userID).Scan(&group.ID, &group.Title, &group.About, &group.PhotoID, &group.DefaultBannedRights, &group.DefaultRightsUntil, &group.NoForwards, &group.CreatorID, &group.Version, &group.CreatedAt, &group.ActiveCallID, &group.ActiveCallAccessHash, &group.CallNotEmpty, &group.TTLPeriod, &group.ViewerRole, &group.ViewerAvailableMinID, &group.MemberCount)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrBasicGroupNotFound
	}
	if err != nil {
		return nil, err
	}
	return &group, nil
}

// 回成员的tag,若用户并非该群组成，则返回空字符串
func (s *Store) BasicGroupMemberRank(ctx context.Context, chatID, userID int64) (string, error) {
	var rank string
	err := s.DB.QueryRowContext(ctx, `SELECT rank_title FROM basic_group_members WHERE chat_id=? AND user_id=?`, chatID, userID).Scan(&rank)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return rank, err
}

func (s *Store) BasicGroupsForUser(ctx context.Context, userID int64, limit int) ([]BasicGroup, error) {
	if limit <= 0 {
		return []BasicGroup{}, nil
	}
	rows, err := s.DB.QueryContext(ctx, `SELECT g.id,g.title,g.about,g.photo_id,g.default_banned_rights,g.default_rights_until,g.no_forwards,g.creator_id,g.version,g.created_at,g.active_call_id,g.active_call_access_hash,g.call_not_empty,g.ttl_period,m.role,(SELECT COUNT(*) FROM basic_group_members gm WHERE gm.chat_id=g.id) FROM basic_groups g JOIN basic_group_members m ON m.chat_id=g.id WHERE m.user_id=? ORDER BY g.id ASC LIMIT ?`, userID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	groups := make([]BasicGroup, 0)
	for rows.Next() {
		var group BasicGroup
		if err := rows.Scan(&group.ID, &group.Title, &group.About, &group.PhotoID, &group.DefaultBannedRights, &group.DefaultRightsUntil, &group.NoForwards, &group.CreatorID, &group.Version, &group.CreatedAt, &group.ActiveCallID, &group.ActiveCallAccessHash, &group.CallNotEmpty, &group.TTLPeriod, &group.ViewerRole, &group.MemberCount); err != nil {
			return nil, err
		}
		groups = append(groups, group)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return groups, nil
}

func (s *Store) BasicGroupHistory(ctx context.Context, userID, chatID int64, offsetID, offsetDate, maxID, minID, limit int) ([]Message, int, error) {
	var one int
	var minIDBoundary int64
	err := s.DB.QueryRowContext(ctx,
		`SELECT 1,bgm.available_min_id FROM basic_group_members bgm JOIN basic_groups bg ON bg.id=bgm.chat_id
		 WHERE bgm.chat_id=? AND bgm.user_id=? AND `+basicGroupViewAllowed,
		chatID, userID).Scan(&one, &minIDBoundary)
	if errors.Is(err, sql.ErrNoRows) {
		var exists int
		if e := s.DB.QueryRowContext(ctx, `SELECT 1 FROM basic_group_members WHERE chat_id=? AND user_id=?`, chatID, userID).Scan(&exists); e == nil {
			return nil, 0, ErrBasicGroupPermission
		} else if !errors.Is(e, sql.ErrNoRows) {
			return nil, 0, e
		}
		return nil, 0, ErrBasicGroupNotMember
	}
	if err != nil {
		return nil, 0, err
	}
	af, afArgs := messageAuthKeyFilter(ctx, "m")
	countArgs := []any{chatID, minIDBoundary, userID}
	countArgs = append(countArgs, afArgs...)
	var count int
	if err := s.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM messages m WHERE m.to_id=? AND m.id>=?`+hiddenFilter+af,
		countArgs...).Scan(&count); err != nil {
		return nil, 0, err
	}
	q := `SELECT ` + messageCols + ` FROM messages m WHERE m.to_id=? AND m.id>=?` + hiddenFilter + af
	args := []any{chatID, minIDBoundary, userID}
	args = append(args, afArgs...)
	if minID > 0 {
		q += ` AND m.id>?`
		args = append(args, minID)
	}
	if offsetID > 0 {
		q += ` AND m.id<?`
		args = append(args, offsetID)
	}
	if maxID > 0 {
		q += ` AND m.id<=?`
		args = append(args, maxID)
	}
	if offsetDate > 0 {
		q += ` AND m.date<?`
		args = append(args, offsetDate)
	}
	if minID > 0 {
		q += ` ORDER BY m.id ASC LIMIT ?`
	} else {
		q += ` ORDER BY m.id DESC LIMIT ?`
	}
	args = append(args, limit)
	rows, err := s.DB.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	messages, err := scanMessages(rows)
	return messages, count, err
}

func (s *Store) LastBasicGroupMessage(ctx context.Context, chatID int64) (*Message, error) {
	row := s.DB.QueryRowContext(ctx, `SELECT `+messageCols+` FROM messages m WHERE m.to_id=? ORDER BY m.id DESC LIMIT 1`, chatID)
	msg, err := scanMessage(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return msg, err
}

// 返回基础群组中对viewerID见的最新消息，同时遵循该成员的历史记录可见边界
func (s *Store) LastVisibleBasicGroupMessage(ctx context.Context, viewerID, chatID int64) (*Message, error) {
	af, afArgs := messageAuthKeyFilter(ctx, "m")
	args := []any{chatID, viewerID, viewerID}
	args = append(args, afArgs...)
	row := s.DB.QueryRowContext(ctx,
		`SELECT `+messageCols+` FROM messages m
		 WHERE m.to_id=? AND `+basicGroupVisibleFilter("m")+hiddenFilter+af+`
		 ORDER BY m.id DESC LIMIT 1`, args...)
	msg, err := scanMessage(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return msg, err
}

func (s *Store) RecordBasicGroupMessageForUser(ctx context.Context, userID, messageID, chatID int64, date int) (int, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var one int
	if err := tx.QueryRowContext(ctx, `SELECT 1 FROM basic_group_members WHERE chat_id=? AND user_id=? FOR UPDATE`, chatID, userID).Scan(&one); errors.Is(err, sql.ErrNoRows) {
		return 0, ErrBasicGroupNotMember
	} else if err != nil {
		return 0, err
	}
	pts, err := nextPtsTx(ctx, tx, userID, date)
	if err != nil {
		return 0, err
	}
	if err := appendUpdateTx(ctx, tx, userID, pts, date, UpdateKindNewMessage, messageID, chatID); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return pts, nil
}

// 在单个事务中为列表中的每位成员记录一条新的群消息更新，并返回分配给每位用户的 pts 值。
// 系统会按照 user_id 升序对成员进行锁定，以避免在向同一群组并发发送消息时发生死锁
func (s *Store) RecordBasicGroupMessageForUsers(ctx context.Context, userIDs []int64, messageID, chatID int64, date int) (map[int64]int, error) {
	out := make(map[int64]int, len(userIDs))
	if len(userIDs) == 0 {
		return out, nil
	}
	ids := append([]int64(nil), userIDs...)
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	for _, uid := range ids {
		var one int
		if err := tx.QueryRowContext(ctx, `SELECT 1 FROM basic_group_members WHERE chat_id=? AND user_id=? FOR UPDATE`, chatID, uid).Scan(&one); errors.Is(err, sql.ErrNoRows) {
			return nil, ErrBasicGroupNotMember
		} else if err != nil {
			return nil, err
		}
	}
	for _, uid := range ids {
		pts, err := nextPtsTx(ctx, tx, uid, date)
		if err != nil {
			return nil, err
		}
		if err := appendUpdateTx(ctx, tx, uid, pts, date, UpdateKindNewMessage, messageID, chatID); err != nil {
			return nil, err
		}
		out[uid] = pts
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) CountBasicGroupsForUser(ctx context.Context, userID int64) (int, error) {
	var count int
	err := s.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM basic_group_members WHERE user_id=?`, userID).Scan(&count)
	return count, err
}

func (s *Store) CountVisibleBasicGroupsForUser(ctx context.Context, userID int64, bannedRight uint64) (int, error) {
	var count int
	now := int(time.Now().Unix())
	err := s.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM basic_groups g JOIN basic_group_members m ON m.chat_id=g.id WHERE m.user_id=? AND (m.role IN ('owner','admin') OR (g.default_rights_until>0 AND g.default_rights_until<=?) OR (g.default_banned_rights & ?)=0)`, userID, now, bannedRight).Scan(&count)
	return count, err
}

func (s *Store) AddBasicGroupMember(ctx context.Context, actorID, chatID, userID int64, fwdLimit int) (*Message, map[int64]int, []BasicGroupSharedUpdate, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, nil, err
	}
	defer tx.Rollback()
	var role string
	var actorMinID int64
	err = tx.QueryRowContext(ctx, `SELECT role,available_min_id FROM basic_group_members WHERE chat_id=? AND user_id=? FOR UPDATE`, chatID, actorID).Scan(&role, &actorMinID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, nil, ErrBasicGroupNotMember
	}
	if err != nil {
		return nil, nil, nil, err
	}
	// Lock the group row for every admission so the 200-member cap cannot be
	// exceeded by concurrent joins.
	var banned uint64
	var untilDate int
	if err := tx.QueryRowContext(ctx, `SELECT default_banned_rights,default_rights_until FROM basic_groups WHERE id=? FOR UPDATE`, chatID).Scan(&banned, &untilDate); err != nil {
		return nil, nil, nil, err
	}
	if role != "owner" && role != "admin" {
		// A view-banned member must not be able to invite users (especially
		// with fwd_limit, which shares message bodies with the newcomer).
		if (untilDate == 0 || untilDate > int(time.Now().Unix())) && banned&(BasicGroupBanInviteUsers|BasicGroupBanViewMessages) != 0 {
			return nil, nil, nil, ErrBasicGroupPermission
		}
	}
	var exists int
	err = tx.QueryRowContext(ctx, `SELECT 1 FROM basic_group_members WHERE chat_id=? AND user_id=?`, chatID, userID).Scan(&exists)
	if err == nil {
		return nil, nil, nil, ErrBasicGroupMemberExists
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, nil, nil, err
	}
	now := int(time.Now().Unix())
	var memberCount int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM basic_group_members WHERE chat_id=?`, chatID).Scan(&memberCount); err != nil {
		return nil, nil, nil, err
	}
	if memberCount >= 200 {
		return nil, nil, nil, ErrBasicGroupInviteLimit
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO basic_group_members (chat_id,user_id,inviter_id,role,joined_at) VALUES (?,?,?,'member',?)`, chatID, userID, actorID, now); err != nil {
		return nil, nil, nil, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE basic_groups SET version=version+1 WHERE id=?`, chatID); err != nil {
		return nil, nil, nil, err
	}
	payload, err := json.Marshal(struct {
		Users []int64 `json:"users"`
	}{Users: []int64{userID}})
	if err != nil {
		return nil, nil, nil, err
	}
	// New members cannot see history before their join service message unless
	// the inviter explicitly shared up to 100 recent messages (fwd_limit).
	// Emit the shared messages as NewMessage updates for the invited user so
	// clients populate their local history directly from the invite updates.
	minID := int64(0)
	shared := make([]BasicGroupSharedUpdate, 0)
	if fwdLimit > 0 {
		if fwdLimit > maxBasicGroupSharedHistory {
			fwdLimit = maxBasicGroupSharedHistory
		}
		af, afArgs := messageAuthKeyFilter(ctx, "m")
		sharedArgs := []any{chatID, actorMinID, chatID, actorID, userID}
		sharedArgs = append(sharedArgs, afArgs...)
		sharedArgs = append(sharedArgs, fwdLimit)
		rows, err := tx.QueryContext(ctx,
			`SELECT m.id FROM messages m WHERE m.to_id=? AND m.id>=? AND m.service_action=0
			   AND EXISTS (SELECT 1 FROM basic_group_members bgm JOIN basic_groups bg ON bg.id=bgm.chat_id
			     WHERE bgm.chat_id=? AND bgm.user_id=? AND m.id>=bgm.available_min_id AND `+basicGroupViewAllowed+`)`+hiddenFilter+af+` ORDER BY m.id DESC LIMIT ?`,
			sharedArgs...)
		if err != nil {
			return nil, nil, nil, err
		}
		desc := make([]int64, 0, fwdLimit)
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return nil, nil, nil, err
			}
			desc = append(desc, id)
		}
		if err := rows.Close(); err != nil {
			return nil, nil, nil, err
		}
		if err := rows.Err(); err != nil {
			return nil, nil, nil, err
		}
		for i := len(desc) - 1; i >= 0; i-- {
			id := desc[i]
			pts, err := nextPtsTx(ctx, tx, userID, now)
			if err != nil {
				return nil, nil, nil, err
			}
			if err := appendUpdateTx(ctx, tx, userID, pts, now, UpdateKindNewMessage, id, chatID); err != nil {
				return nil, nil, nil, err
			}
			shared = append(shared, BasicGroupSharedUpdate{MessageID: id, Pts: pts})
		}
		if len(shared) > 0 {
			minID = shared[0].MessageID
		}
	}
	service, pts, err := addBasicGroupServiceMessageTx(ctx, tx, ServiceMessageRequest{
		FromID: actorID, ToID: chatID, Text: string(payload), Action: ServiceActionChatAddUser, Date: now,
	})
	if err != nil {
		return nil, nil, nil, err
	}
	if minID == 0 || service.ID < minID {
		minID = service.ID
	}
	if _, err := tx.ExecContext(ctx, `UPDATE basic_group_members SET available_min_id=? WHERE chat_id=? AND user_id=?`, minID, chatID, userID); err != nil {
		return nil, nil, nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, nil, err
	}
	return service, pts, shared, nil
}

func (s *Store) EditBasicGroupTitle(ctx context.Context, actorID, chatID int64, title string) (*Message, map[int64]int, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback()
	var role string
	err = tx.QueryRowContext(ctx, `SELECT role FROM basic_group_members WHERE chat_id=? AND user_id=? FOR UPDATE`, chatID, actorID).Scan(&role)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, ErrBasicGroupNotMember
	}
	if err != nil {
		return nil, nil, err
	}
	if role != "owner" && role != "admin" {
		var banned uint64
		var untilDate int
		if err := tx.QueryRowContext(ctx, `SELECT default_banned_rights,default_rights_until FROM basic_groups WHERE id=? FOR UPDATE`, chatID).Scan(&banned, &untilDate); err != nil {
			return nil, nil, err
		}
		if (untilDate == 0 || untilDate > int(time.Now().Unix())) && banned&BasicGroupBanChangeInfo != 0 {
			return nil, nil, ErrBasicGroupPermission
		}
	}
	result, err := tx.ExecContext(ctx, `UPDATE basic_groups SET title=?,version=version+1 WHERE id=?`, title, chatID)
	if err != nil {
		return nil, nil, err
	}
	if n, err := result.RowsAffected(); err != nil {
		return nil, nil, err
	} else if n == 0 {
		return nil, nil, ErrBasicGroupNotFound
	}
	now := int(time.Now().Unix())
	message, actorPts, _, err := addServiceMessageTx(ctx, tx, ServiceMessageRequest{
		FromID: actorID, ToID: chatID, Text: title, Action: ServiceActionChatEditTitle, Date: now, NoTTL: true,
	})
	if err != nil {
		return nil, nil, err
	}
	pts := map[int64]int{actorID: actorPts}
	rows, err := tx.QueryContext(ctx, `SELECT user_id FROM basic_group_members WHERE chat_id=? AND user_id<>?`, chatID, actorID)
	if err != nil {
		return nil, nil, err
	}
	memberIDs := make([]int64, 0)
	for rows.Next() {
		var userID int64
		if err := rows.Scan(&userID); err != nil {
			rows.Close()
			return nil, nil, err
		}
		memberIDs = append(memberIDs, userID)
	}
	if err := rows.Close(); err != nil {
		return nil, nil, err
	}
	for _, userID := range memberIDs {
		memberPts, err := nextPtsTx(ctx, tx, userID, now)
		if err != nil {
			return nil, nil, err
		}
		if err := appendUpdateTx(ctx, tx, userID, memberPts, now, UpdateKindNewMessage, message.ID, chatID); err != nil {
			return nil, nil, err
		}
		pts[userID] = memberPts
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, err
	}
	return message, pts, nil
}

// EditBasicGroupAbout updates a basic group's description. It enforces
// membership and the ChangeInfo permission inside the transaction and reports
// ErrBasicGroupNotModified when the text already matches.
func (s *Store) EditBasicGroupAbout(ctx context.Context, actorID, chatID int64, about string) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var role string
	err = tx.QueryRowContext(ctx, `SELECT role FROM basic_group_members WHERE chat_id=? AND user_id=? FOR UPDATE`, chatID, actorID).Scan(&role)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrBasicGroupNotMember
	}
	if err != nil {
		return err
	}
	var current string
	var banned uint64
	var untilDate int
	err = tx.QueryRowContext(ctx, `SELECT about,default_banned_rights,default_rights_until FROM basic_groups WHERE id=? FOR UPDATE`, chatID).Scan(&current, &banned, &untilDate)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrBasicGroupNotFound
	}
	if err != nil {
		return err
	}
	if role != "owner" && role != "admin" {
		if (untilDate == 0 || untilDate > int(time.Now().Unix())) && banned&BasicGroupBanChangeInfo != 0 {
			return ErrBasicGroupPermission
		}
	}
	if current == about {
		return ErrBasicGroupNotModified
	}
	if _, err := tx.ExecContext(ctx, `UPDATE basic_groups SET about=?,version=version+1 WHERE id=?`, about, chatID); err != nil {
		return err
	}
	return tx.Commit()
}

// EditBasicGroupPhoto records the new avatar and its service message at the same pts.
func (s *Store) EditBasicGroupPhoto(ctx context.Context, actorID, chatID, photoID int64) (*Message, map[int64]int, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback()
	var role string
	var current int64
	var banned uint64
	var untilDate int
	err = tx.QueryRowContext(ctx, `SELECT m.role,g.photo_id,g.default_banned_rights,g.default_rights_until
		FROM basic_group_members m JOIN basic_groups g ON g.id=m.chat_id
		WHERE m.chat_id=? AND m.user_id=? FOR UPDATE`, chatID, actorID).Scan(&role, &current, &banned, &untilDate)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, ErrBasicGroupNotMember
	}
	if err != nil {
		return nil, nil, err
	}
	now := int(time.Now().Unix())
	if role != "owner" && role != "admin" && (untilDate == 0 || untilDate > now) && banned&BasicGroupBanChangeInfo != 0 {
		return nil, nil, ErrBasicGroupPermission
	}
	if current == photoID {
		return nil, nil, ErrBasicGroupNotModified
	}
	req := ServiceMessageRequest{FromID: actorID, ToID: chatID, Date: now, Action: ServiceActionChatDeletePhoto}
	if photoID != 0 {
		var id int64
		err := tx.QueryRowContext(ctx, `SELECT id FROM photos WHERE id=? AND owner_id=? AND deleted_at IS NULL FOR UPDATE`, photoID, chatID).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil, ErrPhotoNotFound
		}
		if err != nil {
			return nil, nil, err
		}
		req.Action, req.MediaKind, req.MediaID = ServiceActionChatEditPhoto, MediaKindPhoto, photoID
	}
	if _, err := tx.ExecContext(ctx, `UPDATE basic_groups SET photo_id=?,version=version+1 WHERE id=?`, photoID, chatID); err != nil {
		return nil, nil, err
	}
	msg, pts, err := addBasicGroupServiceMessageTx(ctx, tx, req)
	if err != nil {
		return nil, nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, err
	}
	return msg, pts, nil
}

// CurrentBasicGroupPhoto binds the requested photo, chat and current membership in one lookup.
func (s *Store) CurrentBasicGroupPhoto(ctx context.Context, viewerID, chatID, photoID int64) (*Photo, error) {
	var p Photo
	err := s.DB.QueryRowContext(ctx, `SELECT p.id,p.sizes,p.size,p.date FROM photos p
		JOIN basic_groups bg ON bg.photo_id=p.id JOIN basic_group_members bgm ON bgm.chat_id=bg.id
		WHERE bg.id=? AND bgm.user_id=? AND p.id=? AND p.deleted_at IS NULL AND `+basicGroupViewAllowed,
		chatID, viewerID, photoID).Scan(&p.ID, &p.Sizes, &p.Size, &p.Date)
	return &p, err
}

// CanViewBasicGroupPhoto includes older avatars while their service message is visible.
func (s *Store) CanViewBasicGroupPhoto(ctx context.Context, viewerID, photoID int64) (bool, error) {
	var visible bool
	af, afArgs := messageAuthKeyFilter(ctx, "m")
	args := []any{photoID, viewerID, photoID, ServiceActionChatEditPhoto, viewerID, viewerID}
	args = append(args, afArgs...)
	err := s.DB.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM basic_groups bg JOIN basic_group_members bgm ON bgm.chat_id=bg.id
		WHERE bg.photo_id=? AND bgm.user_id=? AND `+basicGroupViewAllowed+`
	) OR EXISTS (
		SELECT 1 FROM messages m JOIN basic_group_members bgm ON bgm.chat_id=m.to_id JOIN basic_groups bg ON bg.id=bgm.chat_id
		WHERE m.media_kind='photo' AND m.media_id=? AND m.service_action=? AND bgm.user_id=? AND m.id>=bgm.available_min_id AND `+basicGroupViewAllowed+hiddenFilter+af+`
	)`, args...).Scan(&visible)
	return visible, err
}

// GrantBasicGroupPhotoPreview records that userID resolved an invite link of
// chatID and saw its current avatar. Invite-based avatar downloads require
// this grant so removed or view-banned members cannot keep fetching the
// avatar with a stale photo reference.
func (s *Store) GrantBasicGroupPhotoPreview(ctx context.Context, userID, chatID, photoID int64) error {
	if userID <= 0 || chatID == 0 {
		return nil
	}
	_, err := s.DB.ExecContext(ctx,
		`INSERT INTO basic_group_photo_previews (user_id, chat_id, photo_id, granted_at) VALUES (?,?,?,?)
		 ON DUPLICATE KEY UPDATE photo_id=VALUES(photo_id), granted_at=VALUES(granted_at)`,
		userID, chatID, photoID, time.Now().Unix())
	return err
}

// CanViewBasicGroupInvitePhoto reports whether a group's current avatar is
// reachable by viewerID through an invite link they previewed. Only the
// current avatar of a group with a live invite and a matching preview grant
// is exposed; old avatars and message photos stay private.
func (s *Store) CanViewBasicGroupInvitePhoto(ctx context.Context, viewerID, photoID int64) (bool, error) {
	if viewerID <= 0 {
		return false, nil
	}
	var visible bool
	err := s.DB.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM basic_groups g
		JOIN basic_group_invites i ON i.chat_id=g.id AND i.revoked=0
		JOIN basic_group_photo_previews pv ON pv.chat_id=g.id AND pv.user_id=? AND pv.photo_id=g.photo_id
		WHERE g.photo_id=?
		  AND NOT EXISTS (SELECT 1 FROM basic_group_members bm WHERE bm.chat_id=g.id AND bm.user_id=?)
		  AND (i.expire_date=0 OR i.expire_date>UNIX_TIMESTAMP())
		  AND (i.usage_limit=0 OR i.usage_count<i.usage_limit)
	)`, viewerID, photoID, viewerID).Scan(&visible)
	return visible, err
}

// CurrentBasicGroupPhotoForInvite mirrors CurrentBasicGroupPhoto for callers
// previewing a group avatar through an active invite link instead of membership.
func (s *Store) CurrentBasicGroupPhotoForInvite(ctx context.Context, viewerID, chatID, photoID int64) (*Photo, error) {
	var p Photo
	err := s.DB.QueryRowContext(ctx, `SELECT p.id,p.sizes,p.size,p.date FROM photos p
		JOIN basic_groups g ON g.photo_id=p.id
		JOIN basic_group_invites i ON i.chat_id=g.id AND i.revoked=0
		JOIN basic_group_photo_previews pv ON pv.chat_id=g.id AND pv.user_id=? AND pv.photo_id=g.photo_id
		WHERE g.id=? AND p.id=? AND p.deleted_at IS NULL
		  AND NOT EXISTS (SELECT 1 FROM basic_group_members bm WHERE bm.chat_id=g.id AND bm.user_id=?)
		  AND (i.expire_date=0 OR i.expire_date>UNIX_TIMESTAMP())
		  AND (i.usage_limit=0 OR i.usage_count<i.usage_limit)
		LIMIT 1`, viewerID, chatID, photoID, viewerID).Scan(&p.ID, &p.Sizes, &p.Size, &p.Date)
	return &p, err
}

// BasicGroupInviteParticipants returns a few member IDs for an invite preview.
// Callers must first validate an active invite via GetBasicGroupInviteForPreview.
func (s *Store) BasicGroupInviteParticipants(ctx context.Context, chatID int64, limit int) ([]int64, error) {
	rows, err := s.DB.QueryContext(ctx,
		`SELECT user_id FROM basic_group_members WHERE chat_id=? ORDER BY joined_at,user_id LIMIT ?`, chatID, limit)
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

// deleteBasicGroupDataTx removes all rows owned by a deleted basic group,
// including message metadata, updates, dialog state and the group's avatar.
func deleteBasicGroupDataTx(ctx context.Context, tx *sql.Tx, chatID, photoID int64) error {
	stmts := []string{
		`DELETE FROM basic_group_join_requests WHERE chat_id=?`,
		`DELETE FROM message_hidden WHERE message_id IN (SELECT id FROM messages WHERE to_id=?)`,
		`DELETE FROM message_auth_key_visible WHERE message_id IN (SELECT id FROM messages WHERE to_id=?)`,
		`DELETE FROM message_auth_key_hidden WHERE message_id IN (SELECT id FROM messages WHERE to_id=?)`,
		`DELETE FROM message_pins WHERE msg_id IN (SELECT id FROM messages WHERE to_id=?)`,
		`DELETE FROM user_updates WHERE peer_id=?`,
		`DELETE FROM user_updates WHERE user_id=?`,
		`DELETE FROM user_state WHERE user_id=?`,
		`DELETE FROM dialog_read WHERE peer_id=?`,
		`DELETE FROM dialog_meta WHERE peer_id=?`,
		`DELETE FROM chat_themes WHERE peer_id=?`,
		`DELETE FROM chat_wallpapers WHERE peer_id=?`,
		`DELETE FROM peer_translations WHERE peer_id=?`,
		`DELETE FROM album_group_reservations WHERE peer_id=?`,
		`DELETE FROM scheduled_messages WHERE peer_id=?`,
		`DELETE FROM messages WHERE to_id=?`,
		`DELETE FROM basic_group_invites WHERE chat_id=?`,
		`DELETE FROM basic_group_photo_previews WHERE chat_id=?`,
		`DELETE FROM basic_group_read_events WHERE group_id=?`,
		`DELETE FROM basic_group_members WHERE chat_id=?`,
		`DELETE FROM basic_groups WHERE id=?`,
	}
	for _, q := range stmts {
		if _, err := tx.ExecContext(ctx, q, chatID); err != nil {
			return err
		}
	}
	if photoID != 0 {
		if _, err := tx.ExecContext(ctx, `UPDATE photos SET deleted_at=NOW() WHERE id=?`, photoID); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) DeleteBasicGroup(ctx context.Context, actorID, chatID int64) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var role string
	var photoID int64
	err = tx.QueryRowContext(ctx,
		`SELECT m.role,g.photo_id FROM basic_group_members m JOIN basic_groups g ON g.id=m.chat_id WHERE m.chat_id=? AND m.user_id=? FOR UPDATE`,
		chatID, actorID).Scan(&role, &photoID)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrBasicGroupNotMember
	}
	if err != nil {
		return err
	}
	if role != "owner" {
		return ErrBasicGroupNotOwner
	}
	if err := deleteBasicGroupDataTx(ctx, tx, chatID, photoID); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) RemoveBasicGroupMember(ctx context.Context, actorID, chatID, userID int64) (*Message, map[int64]int, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback()
	var role string
	err = tx.QueryRowContext(ctx, `SELECT role FROM basic_group_members WHERE chat_id=? AND user_id=? FOR UPDATE`, chatID, userID).Scan(&role)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, ErrBasicGroupNotMember
	}
	if err != nil {
		return nil, nil, err
	}
	if actorID != userID {
		var actorRole string
		err = tx.QueryRowContext(ctx, `SELECT role FROM basic_group_members WHERE chat_id=? AND user_id=? FOR UPDATE`, chatID, actorID).Scan(&actorRole)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil, ErrBasicGroupNotMember
		}
		if err != nil {
			return nil, nil, err
		}
		if actorRole != "owner" && actorRole != "admin" {
			return nil, nil, ErrBasicGroupNotOwner
		}
		if actorRole == "admin" && role != "member" {
			return nil, nil, ErrBasicGroupNotOwner
		}
	}
	now := int(time.Now().Unix())
	if _, err := tx.ExecContext(ctx, `DELETE FROM basic_group_members WHERE chat_id=? AND user_id=?`, chatID, userID); err != nil {
		return nil, nil, err
	}
	groupDeleted := false
	if role == "owner" {
		var successor int64
		err = tx.QueryRowContext(ctx, `SELECT user_id FROM basic_group_members WHERE chat_id=? ORDER BY joined_at,user_id LIMIT 1 FOR UPDATE`, chatID).Scan(&successor)
		if errors.Is(err, sql.ErrNoRows) {
			var photoID int64
			if err := tx.QueryRowContext(ctx, `SELECT photo_id FROM basic_groups WHERE id=?`, chatID).Scan(&photoID); err != nil {
				return nil, nil, err
			}
			if err := deleteBasicGroupDataTx(ctx, tx, chatID, photoID); err != nil {
				return nil, nil, err
			}
			groupDeleted = true
		} else if err != nil {
			return nil, nil, err
		} else {
			if _, err := tx.ExecContext(ctx, `UPDATE basic_group_members SET role='owner' WHERE chat_id=? AND user_id=?`, chatID, successor); err != nil {
				return nil, nil, err
			}
			if _, err := tx.ExecContext(ctx, `UPDATE basic_groups SET creator_id=? WHERE id=?`, successor, chatID); err != nil {
				return nil, nil, err
			}
		}
	}
	if groupDeleted {
		if err := tx.Commit(); err != nil {
			return nil, nil, err
		}
		return nil, nil, nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE basic_groups SET version=version+1 WHERE id=?`, chatID); err != nil {
		return nil, nil, err
	}
	service, pts, err := addBasicGroupServiceMessageTx(ctx, tx, ServiceMessageRequest{
		FromID: actorID, ToID: chatID, Action: ServiceActionChatDeleteUser, ActionLong: userID, Date: now,
	})
	if err != nil {
		return nil, nil, err
	}
	// Keep the removed member's pts monotonic so a pushed removal service
	// message is accepted; getDifference still hides group history from them.
	kickedPts, err := nextPtsTx(ctx, tx, userID, now)
	if err != nil {
		return nil, nil, err
	}
	if err := appendUpdateTx(ctx, tx, userID, kickedPts, now, UpdateKindNewMessage, service.ID, chatID); err != nil {
		return nil, nil, err
	}
	pts[userID] = kickedPts
	if err := tx.Commit(); err != nil {
		return nil, nil, err
	}
	return service, pts, nil
}

func basicGroupCanManage(role string) bool { return role == "owner" || role == "admin" }

func (s *Store) SetBasicGroupAdmin(ctx context.Context, actorID, chatID, userID int64, isAdmin bool) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var actorRole string
	err = tx.QueryRowContext(ctx, `SELECT role FROM basic_group_members WHERE chat_id=? AND user_id=? FOR UPDATE`, chatID, actorID).Scan(&actorRole)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrBasicGroupNotMember
	}
	if err != nil {
		return err
	}
	if actorRole != "owner" || userID == actorID {
		return ErrBasicGroupNotOwner
	}
	var targetRole string
	err = tx.QueryRowContext(ctx, `SELECT role FROM basic_group_members WHERE chat_id=? AND user_id=? FOR UPDATE`, chatID, userID).Scan(&targetRole)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrBasicGroupNotMember
	}
	if err != nil {
		return err
	}
	if targetRole == "owner" {
		return ErrBasicGroupNotOwner
	}
	newRole := "member"
	if isAdmin {
		newRole = "admin"
	}
	if _, err := tx.ExecContext(ctx, `UPDATE basic_group_members SET role=? WHERE chat_id=? AND user_id=?`, newRole, chatID, userID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE basic_groups SET version=version+1 WHERE id=?`, chatID); err != nil {
		return err
	}
	return tx.Commit()
}

// SetBasicGroupRank updates a participant's tag (rank) and returns the new
// group version. The owner may edit anyone's rank, admins may edit their own
// and regular members' ranks, and regular members may edit their own rank
// unless the group's default permissions forbid editing ranks.
func (s *Store) SetBasicGroupRank(ctx context.Context, actorID, chatID, userID int64, rank string) (int, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var actorRole string
	err = tx.QueryRowContext(ctx, `SELECT role FROM basic_group_members WHERE chat_id=? AND user_id=? FOR UPDATE`, chatID, actorID).Scan(&actorRole)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrBasicGroupNotMember
	}
	if err != nil {
		return 0, err
	}
	var targetRole string
	err = tx.QueryRowContext(ctx, `SELECT role FROM basic_group_members WHERE chat_id=? AND user_id=? FOR UPDATE`, chatID, userID).Scan(&targetRole)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrBasicGroupNotMember
	}
	if err != nil {
		return 0, err
	}
	if actorID != userID {
		switch actorRole {
		case "owner":
		case "admin":
			if targetRole != "member" {
				return 0, ErrBasicGroupNotOwner
			}
		default:
			return 0, ErrBasicGroupNotOwner
		}
	}
	var banned uint64
	var untilDate, version int
	if err := tx.QueryRowContext(ctx, `SELECT default_banned_rights,default_rights_until,version FROM basic_groups WHERE id=? FOR UPDATE`, chatID).Scan(&banned, &untilDate, &version); err != nil {
		return 0, err
	}
	if actorID == userID && actorRole != "owner" && actorRole != "admin" {
		if (untilDate == 0 || untilDate > int(time.Now().Unix())) && banned&BasicGroupBanEditRank != 0 {
			return 0, ErrBasicGroupPermission
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE basic_group_members SET rank_title=? WHERE chat_id=? AND user_id=?`, rank, chatID, userID); err != nil {
		return 0, err
	}
	version++
	if _, err := tx.ExecContext(ctx, `UPDATE basic_groups SET version=? WHERE id=?`, version, chatID); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return version, nil
}

func (s *Store) SetBasicGroupDefaultBannedRights(ctx context.Context, actorID, chatID int64, rights uint64, untilDate int) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var role string
	err = tx.QueryRowContext(ctx, `SELECT role FROM basic_group_members WHERE chat_id=? AND user_id=? FOR UPDATE`, chatID, actorID).Scan(&role)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrBasicGroupNotMember
	}
	if err != nil {
		return err
	}
	if !basicGroupCanManage(role) {
		return ErrBasicGroupNotOwner
	}
	now := int(time.Now().Unix())
	if rights == 0 || (untilDate != 0 && untilDate <= now) {
		// An empty rights set or an expired until_date clears all restrictions.
		// until_date=0 with non-empty rights remains a permanent ban.
		rights, untilDate = 0, 0
	}
	result, err := tx.ExecContext(ctx, `UPDATE basic_groups SET default_banned_rights=?,default_rights_until=?,version=version+1 WHERE id=?`, rights, untilDate, chatID)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil {
		return err
	} else if n == 0 {
		return ErrBasicGroupNotFound
	}
	return tx.Commit()
}

func (s *Store) SetBasicGroupNoForwards(ctx context.Context, actorID, chatID int64, enabled bool) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var role string
	err = tx.QueryRowContext(ctx, `SELECT role FROM basic_group_members WHERE chat_id=? AND user_id=? FOR UPDATE`, chatID, actorID).Scan(&role)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrBasicGroupNotMember
	}
	if err != nil {
		return err
	}
	if !basicGroupCanManage(role) {
		return ErrBasicGroupNotOwner
	}
	result, err := tx.ExecContext(ctx, `UPDATE basic_groups SET no_forwards=?,version=version+1 WHERE id=?`, boolInt(enabled), chatID)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil {
		return err
	} else if n == 0 {
		return ErrBasicGroupNotFound
	}
	if enabled {
		if _, err := tx.ExecContext(ctx, `UPDATE messages SET media_flags=media_flags|? WHERE to_id=?`, MediaFlagNoForwards, chatID); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// IsBasicGroupNoForwards reports whether content protection is enabled for a basic group.
func (s *Store) IsBasicGroupNoForwards(ctx context.Context, chatID int64) (bool, error) {
	var enabled bool
	err := s.DB.QueryRowContext(ctx, `SELECT no_forwards FROM basic_groups WHERE id=?`, chatID).Scan(&enabled)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return enabled, err
}

func NewBasicGroupInviteKey() (string, error) {
	raw := make([]byte, 12)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(raw), nil
}

// GetBasicGroupDefaultInvite returns the active permanent private invite link of
// a basic group, used to populate chatFull.exported_invite.
func (s *Store) GetBasicGroupDefaultInvite(ctx context.Context, chatID int64) (*BasicGroupInvite, error) {
	var invite BasicGroupInvite
	var revoked, needed bool
	err := s.DB.QueryRowContext(ctx,
		`SELECT invite_key,chat_id,creator_id,created_at,expire_date,usage_limit,usage_count,title,request_needed,revoked
		 FROM basic_group_invites WHERE chat_id=? AND revoked=0 AND expire_date=0 AND usage_limit=0
		 ORDER BY created_at ASC,invite_key ASC LIMIT 1`, chatID,
	).Scan(&invite.Key, &invite.ChatID, &invite.CreatorID, &invite.CreatedAt,
		&invite.ExpireDate, &invite.UsageLimit, &invite.Usage, &invite.Title, &needed, &revoked)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	invite.RequestNeeded = needed
	invite.Revoked = revoked
	return &invite, nil
}

// BackfillBasicGroupInvites gives groups created before default invite links
// existed their permanent private link, without reviving intentionally revoked links.
func (s *Store) BackfillBasicGroupInvites(ctx context.Context) error {
	rows, err := s.DB.QueryContext(ctx,
		`SELECT g.id,g.creator_id,g.created_at FROM basic_groups g
		 WHERE NOT EXISTS (SELECT 1 FROM basic_group_invites i WHERE i.chat_id=g.id) ORDER BY g.id`)
	if err != nil {
		return err
	}
	type groupInvite struct {
		id        int64
		creatorID int64
		createdAt int
	}
	groups := make([]groupInvite, 0)
	for rows.Next() {
		var g groupInvite
		if err := rows.Scan(&g.id, &g.creatorID, &g.createdAt); err != nil {
			rows.Close()
			return err
		}
		groups = append(groups, g)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, g := range groups {
		key, err := NewBasicGroupInviteKey()
		if err != nil {
			return err
		}
		if _, err := s.DB.ExecContext(ctx,
			`INSERT IGNORE INTO basic_group_invites (invite_key,chat_id,creator_id,created_at,expire_date,usage_limit,title) VALUES (?,?,?,?,0,0,'')`,
			key, g.id, g.creatorID, g.createdAt); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) CreateBasicGroupInvite(ctx context.Context, actorID, chatID int64, invite BasicGroupInvite) error {
	if invite.Key == "" || len(invite.Key) > 96 || invite.UsageLimit < 0 || invite.ExpireDate < 0 {
		return ErrBasicGroupInviteInvalid
	}
	var role string
	err := s.DB.QueryRowContext(ctx, `SELECT role FROM basic_group_members WHERE chat_id=? AND user_id=?`, chatID, actorID).Scan(&role)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrBasicGroupNotMember
	}
	if err != nil {
		return err
	}
	if !basicGroupCanManage(role) {
		var banned uint64
		var untilDate int
		if err := s.DB.QueryRowContext(ctx, `SELECT default_banned_rights,default_rights_until FROM basic_groups WHERE id=?`, chatID).Scan(&banned, &untilDate); err != nil {
			return err
		}
		if (untilDate == 0 || untilDate > int(time.Now().Unix())) && banned&BasicGroupBanInviteUsers != 0 {
			return ErrBasicGroupPermission
		}
	}
	_, err = s.DB.ExecContext(ctx, `INSERT INTO basic_group_invites (invite_key,chat_id,creator_id,created_at,expire_date,usage_limit,title,request_needed) VALUES (?,?,?,?,?,?,?,?)`, invite.Key, chatID, actorID, invite.CreatedAt, invite.ExpireDate, invite.UsageLimit, invite.Title, invite.RequestNeeded)
	return err
}

func (s *Store) ListBasicGroupInvites(ctx context.Context, viewerID, chatID, creatorID int64, revoked bool, offsetDate int, offsetKey string, limit int) ([]BasicGroupInvite, error) {
	var role string
	err := s.DB.QueryRowContext(ctx, `SELECT role FROM basic_group_members WHERE chat_id=? AND user_id=?`, chatID, viewerID).Scan(&role)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrBasicGroupNotMember
	}
	if err != nil {
		return nil, err
	}
	if !basicGroupCanManage(role) {
		var banned uint64
		var untilDate int
		if err := s.DB.QueryRowContext(ctx, `SELECT default_banned_rights,default_rights_until FROM basic_groups WHERE id=?`, chatID).Scan(&banned, &untilDate); err != nil {
			return nil, err
		}
		if (untilDate == 0 || untilDate > int(time.Now().Unix())) && banned&BasicGroupBanInviteUsers != 0 {
			return nil, ErrBasicGroupPermission
		}
		if creatorID != 0 && creatorID != viewerID {
			return nil, ErrBasicGroupNotOwner
		}
		creatorID = viewerID
	}
	if limit <= 0 || limit > 100 {
		limit = 100
	}
	query := `SELECT i.invite_key,i.chat_id,i.creator_id,i.created_at,i.expire_date,i.usage_limit,i.usage_count,i.title,i.request_needed,i.revoked,
		(SELECT COUNT(*) FROM basic_group_join_requests r WHERE r.chat_id=i.chat_id AND r.invite_key=i.invite_key)
		FROM basic_group_invites i WHERE i.chat_id=? AND i.revoked=?`
	args := []any{chatID, revoked}
	if creatorID > 0 {
		query += ` AND i.creator_id=?`
		args = append(args, creatorID)
	}
	if offsetDate > 0 && offsetKey != "" {
		query += ` AND (i.created_at<? OR (i.created_at=? AND i.invite_key<?))`
		args = append(args, offsetDate, offsetDate, offsetKey)
	}
	query += ` ORDER BY i.created_at DESC,i.invite_key DESC LIMIT ?`
	args = append(args, limit)
	rows, err := s.DB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	invites := make([]BasicGroupInvite, 0)
	for rows.Next() {
		var invite BasicGroupInvite
		var revokedFlag, needed bool
		if err := rows.Scan(&invite.Key, &invite.ChatID, &invite.CreatorID, &invite.CreatedAt, &invite.ExpireDate, &invite.UsageLimit, &invite.Usage, &invite.Title, &needed, &revokedFlag, &invite.Requested); err != nil {
			return nil, err
		}
		invite.RequestNeeded = needed
		invite.Revoked = revokedFlag
		invites = append(invites, invite)
	}
	return invites, rows.Err()
}

// BasicGroupInviteImporters lists members who joined a basic group through an
// invite link. Callers must be group members with invite-management rights (or
// the creator of the requested link).
func (s *Store) BasicGroupInviteImporters(ctx context.Context, viewerID, chatID int64, link string, offsetDate int, offsetUserID int64, q string, limit int) ([]BasicGroupInviteImporter, int, error) {
	var role string
	err := s.DB.QueryRowContext(ctx, `SELECT role FROM basic_group_members WHERE chat_id=? AND user_id=?`, chatID, viewerID).Scan(&role)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, 0, ErrBasicGroupNotMember
	}
	if err != nil {
		return nil, 0, err
	}
	manage := basicGroupCanManage(role)
	if !manage {
		var banned uint64
		var untilDate int
		if err := s.DB.QueryRowContext(ctx, `SELECT default_banned_rights,default_rights_until FROM basic_groups WHERE id=?`, chatID).Scan(&banned, &untilDate); err != nil {
			return nil, 0, err
		}
		if (untilDate == 0 || untilDate > int(time.Now().Unix())) && banned&BasicGroupBanInviteUsers != 0 {
			return nil, 0, ErrBasicGroupPermission
		}
	}
	if link != "" {
		var creatorID int64
		err := s.DB.QueryRowContext(ctx, `SELECT creator_id FROM basic_group_invites WHERE invite_key=? AND chat_id=?`, link, chatID).Scan(&creatorID)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, 0, ErrBasicGroupInviteInvalid
		}
		if err != nil {
			return nil, 0, err
		}
		if !manage && creatorID != viewerID {
			return nil, 0, ErrBasicGroupNotOwner
		}
	}
	if limit <= 0 || limit > 100 {
		limit = 100
	}
	base := ` FROM basic_group_members m
		JOIN basic_group_invites i ON i.invite_key=m.invite_key AND i.chat_id=m.chat_id
		JOIN users u ON u.id=m.user_id
		WHERE m.chat_id=? AND m.invite_key<>''`
	args := []any{chatID}
	if link != "" {
		base += ` AND m.invite_key=?`
		args = append(args, link)
	} else if !manage {
		base += ` AND i.creator_id=?`
		args = append(args, viewerID)
	}
	if q != "" {
		like := "%" + escapeLike(q) + "%"
		base += ` AND (u.first_name LIKE ? OR u.last_name LIKE ? OR u.username LIKE ?)`
		args = append(args, like, like, like)
	}
	var count int
	if err := s.DB.QueryRowContext(ctx, `SELECT COUNT(*)`+base, args...).Scan(&count); err != nil {
		return nil, 0, err
	}
	pageArgs := append([]any{}, args...)
	page := base
	if offsetDate > 0 && offsetUserID > 0 {
		page += ` AND (m.joined_at<? OR (m.joined_at=? AND m.user_id<?))`
		pageArgs = append(pageArgs, offsetDate, offsetDate, offsetUserID)
	}
	page += ` ORDER BY m.joined_at DESC,m.user_id DESC LIMIT ?`
	pageArgs = append(pageArgs, limit)
	rows, err := s.DB.QueryContext(ctx, `SELECT m.user_id,m.joined_at`+page, pageArgs...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	out := make([]BasicGroupInviteImporter, 0)
	for rows.Next() {
		var item BasicGroupInviteImporter
		if err := rows.Scan(&item.UserID, &item.Date); err != nil {
			return nil, 0, err
		}
		out = append(out, item)
	}
	return out, count, rows.Err()
}

func (s *Store) RevokeBasicGroupInvite(ctx context.Context, actorID, chatID int64, key string) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var role string
	err = tx.QueryRowContext(ctx, `SELECT role FROM basic_group_members WHERE chat_id=? AND user_id=?`, chatID, actorID).Scan(&role)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrBasicGroupNotMember
	}
	if err != nil {
		return err
	}
	if !basicGroupCanManage(role) {
		var banned uint64
		var untilDate int
		if err := tx.QueryRowContext(ctx, `SELECT default_banned_rights,default_rights_until FROM basic_groups WHERE id=?`, chatID).Scan(&banned, &untilDate); err != nil {
			return err
		}
		if (untilDate == 0 || untilDate > int(time.Now().Unix())) && banned&BasicGroupBanInviteUsers != 0 {
			return ErrBasicGroupPermission
		}
		var creatorID int64
		if err := tx.QueryRowContext(ctx, `SELECT creator_id FROM basic_group_invites WHERE invite_key=? AND chat_id=?`, key, chatID).Scan(&creatorID); errors.Is(err, sql.ErrNoRows) {
			return ErrBasicGroupInviteInvalid
		} else if err != nil {
			return err
		} else if creatorID != actorID {
			return ErrBasicGroupNotOwner
		}
	}
	result, err := tx.ExecContext(ctx, `UPDATE basic_group_invites SET revoked=1 WHERE invite_key=? AND chat_id=?`, key, chatID)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil {
		return err
	} else if n == 0 {
		return ErrBasicGroupInviteInvalid
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM basic_group_join_requests WHERE chat_id=? AND invite_key=?`, chatID, key); err != nil {
		return err
	}
	return tx.Commit()
}

// BasicGroupInviteEdit carries the optional fields of
// messages.editExportedChatInvite. A nil field keeps the stored value.
type BasicGroupInviteEdit struct {
	ExpireDate    *int
	UsageLimit    *int
	Title         *string
	RequestNeeded *bool
}

// basicGroupInviteActorRoleTx resolves the actor's role in the group and
// rejects actors who are not allowed to manage invites at all.
func basicGroupInviteActorRoleTx(ctx context.Context, tx *sql.Tx, actorID, chatID int64, now int) (string, error) {
	var role string
	err := tx.QueryRowContext(ctx, `SELECT role FROM basic_group_members WHERE chat_id=? AND user_id=?`, chatID, actorID).Scan(&role)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrBasicGroupNotMember
	}
	if err != nil {
		return "", err
	}
	if basicGroupCanManage(role) {
		return role, nil
	}
	var banned uint64
	var untilDate int
	if err := tx.QueryRowContext(ctx, `SELECT default_banned_rights,default_rights_until FROM basic_groups WHERE id=?`, chatID).Scan(&banned, &untilDate); err != nil {
		return "", err
	}
	if (untilDate == 0 || untilDate > now) && banned&BasicGroupBanInviteUsers != 0 {
		return "", ErrBasicGroupPermission
	}
	return role, nil
}

func loadBasicGroupInviteTx(ctx context.Context, tx *sql.Tx, chatID int64, key string) (BasicGroupInvite, error) {
	var invite BasicGroupInvite
	var needed, revoked bool
	err := tx.QueryRowContext(ctx,
		`SELECT invite_key,chat_id,creator_id,created_at,expire_date,usage_limit,usage_count,title,request_needed,revoked
		 FROM basic_group_invites WHERE invite_key=? AND chat_id=? FOR UPDATE`, key, chatID,
	).Scan(&invite.Key, &invite.ChatID, &invite.CreatorID, &invite.CreatedAt, &invite.ExpireDate,
		&invite.UsageLimit, &invite.Usage, &invite.Title, &needed, &revoked)
	if errors.Is(err, sql.ErrNoRows) {
		return BasicGroupInvite{}, ErrBasicGroupInviteInvalid
	}
	if err != nil {
		return BasicGroupInvite{}, err
	}
	invite.RequestNeeded = needed
	invite.Revoked = revoked
	return invite, nil
}

// EditBasicGroupInvite updates an exported invite link. Admins may edit any
// link, regular members only links they created themselves.
func (s *Store) EditBasicGroupInvite(ctx context.Context, actorID, chatID int64, key string, edit BasicGroupInviteEdit, now int) (BasicGroupInvite, error) {
	if key == "" {
		return BasicGroupInvite{}, ErrBasicGroupInviteInvalid
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return BasicGroupInvite{}, err
	}
	defer tx.Rollback()
	role, err := basicGroupInviteActorRoleTx(ctx, tx, actorID, chatID, now)
	if err != nil {
		return BasicGroupInvite{}, err
	}
	invite, err := loadBasicGroupInviteTx(ctx, tx, chatID, key)
	if err != nil {
		return BasicGroupInvite{}, err
	}
	if invite.Revoked {
		return BasicGroupInvite{}, ErrBasicGroupInviteInvalid
	}
	if !basicGroupCanManage(role) && invite.CreatorID != actorID {
		return BasicGroupInvite{}, ErrBasicGroupNotOwner
	}
	if invite.ExpireDate != 0 && invite.ExpireDate <= now {
		return BasicGroupInvite{}, ErrBasicGroupInviteExpired
	}
	expireDate := invite.ExpireDate
	if edit.ExpireDate != nil {
		expireDate = *edit.ExpireDate
	}
	usageLimit := invite.UsageLimit
	if edit.UsageLimit != nil {
		usageLimit = *edit.UsageLimit
	}
	title := invite.Title
	if edit.Title != nil {
		title = *edit.Title
	}
	requestNeeded := invite.RequestNeeded
	if edit.RequestNeeded != nil {
		requestNeeded = *edit.RequestNeeded
	}
	if expireDate < 0 || (expireDate != 0 && expireDate <= now) {
		return BasicGroupInvite{}, ErrBasicGroupInviteExpireInvalid
	}
	if usageLimit < 0 || usageLimit > 99999 || (usageLimit > 0 && usageLimit < invite.Usage) {
		return BasicGroupInvite{}, ErrBasicGroupInviteUsageLimitInvalid
	}
	if utf8.RuneCountInString(title) > 128 {
		return BasicGroupInvite{}, ErrBasicGroupInviteTitleInvalid
	}
	if invite.ExpireDate == 0 && invite.UsageLimit == 0 && (expireDate != 0 || usageLimit != 0) {
		return BasicGroupInvite{}, ErrBasicGroupInvitePermanent
	}
	if expireDate == invite.ExpireDate && usageLimit == invite.UsageLimit && title == invite.Title && requestNeeded == invite.RequestNeeded {
		return BasicGroupInvite{}, ErrBasicGroupNotModified
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE basic_group_invites SET expire_date=?,usage_limit=?,title=?,request_needed=? WHERE invite_key=? AND chat_id=? AND revoked=0`,
		expireDate, usageLimit, title, requestNeeded, key, chatID); err != nil {
		return BasicGroupInvite{}, err
	}
	if err := tx.Commit(); err != nil {
		return BasicGroupInvite{}, err
	}
	invite.ExpireDate = expireDate
	invite.UsageLimit = usageLimit
	invite.Title = title
	invite.RequestNeeded = requestNeeded
	return invite, nil
}

// RevokeBasicGroupInviteWithReplacement revokes the invite identified by key.
// When the revoked invite is the group's default permanent invite, a new
// permanent invite (newKey) takes its place so the group always keeps an
// exported invite link, mirroring Telegram's primary link rotation.
func (s *Store) RevokeBasicGroupInviteWithReplacement(ctx context.Context, actorID, chatID int64, key, newKey string, now int) (BasicGroupInvite, *BasicGroupInvite, error) {
	if key == "" {
		return BasicGroupInvite{}, nil, ErrBasicGroupInviteInvalid
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return BasicGroupInvite{}, nil, err
	}
	defer tx.Rollback()
	role, err := basicGroupInviteActorRoleTx(ctx, tx, actorID, chatID, now)
	if err != nil {
		return BasicGroupInvite{}, nil, err
	}
	invite, err := loadBasicGroupInviteTx(ctx, tx, chatID, key)
	if err != nil {
		return BasicGroupInvite{}, nil, err
	}
	if invite.Revoked {
		return BasicGroupInvite{}, nil, ErrBasicGroupInviteInvalid
	}
	if !basicGroupCanManage(role) && invite.CreatorID != actorID {
		return BasicGroupInvite{}, nil, ErrBasicGroupNotOwner
	}
	var defaultKey string
	err = tx.QueryRowContext(ctx,
		`SELECT invite_key FROM basic_group_invites
		 WHERE chat_id=? AND revoked=0 AND expire_date=0 AND usage_limit=0
		 ORDER BY created_at ASC,invite_key ASC LIMIT 1`, chatID).Scan(&defaultKey)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return BasicGroupInvite{}, nil, err
	}
	isDefault := defaultKey == key
	if isDefault && newKey == "" {
		return BasicGroupInvite{}, nil, ErrBasicGroupInviteInvalid
	}
	result, err := tx.ExecContext(ctx, `UPDATE basic_group_invites SET revoked=1 WHERE invite_key=? AND chat_id=? AND revoked=0`, key, chatID)
	if err != nil {
		return BasicGroupInvite{}, nil, err
	}
	if n, err := result.RowsAffected(); err != nil {
		return BasicGroupInvite{}, nil, err
	} else if n == 0 {
		return BasicGroupInvite{}, nil, ErrBasicGroupInviteInvalid
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM basic_group_join_requests WHERE chat_id=? AND invite_key=?`, chatID, key); err != nil {
		return BasicGroupInvite{}, nil, err
	}
	invite.Revoked = true
	var replacement *BasicGroupInvite
	if isDefault {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO basic_group_invites (invite_key,chat_id,creator_id,created_at,expire_date,usage_limit,title) VALUES (?,?,?,?,0,0,'')`,
			newKey, chatID, actorID, now); err != nil {
			return BasicGroupInvite{}, nil, err
		}
		replacement = &BasicGroupInvite{Key: newKey, ChatID: chatID, CreatorID: actorID, CreatedAt: now}
	}
	if err := tx.Commit(); err != nil {
		return BasicGroupInvite{}, nil, err
	}
	return invite, replacement, nil
}

func (s *Store) RevokeBasicGroupInvitesCreatedBy(ctx context.Context, actorID, chatID int64) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var role string
	err = tx.QueryRowContext(ctx, `SELECT role FROM basic_group_members WHERE chat_id=? AND user_id=?`, chatID, actorID).Scan(&role)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrBasicGroupNotMember
	}
	if err != nil {
		return err
	}
	if !basicGroupCanManage(role) {
		var banned uint64
		var untilDate int
		if err := tx.QueryRowContext(ctx, `SELECT default_banned_rights,default_rights_until FROM basic_groups WHERE id=?`, chatID).Scan(&banned, &untilDate); err != nil {
			return err
		}
		if (untilDate == 0 || untilDate > int(time.Now().Unix())) && banned&BasicGroupBanInviteUsers != 0 {
			return ErrBasicGroupPermission
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE basic_group_invites SET revoked=1 WHERE chat_id=? AND creator_id=? AND revoked=0`, chatID, actorID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM basic_group_join_requests WHERE chat_id=? AND invite_key IN (SELECT invite_key FROM basic_group_invites WHERE chat_id=? AND creator_id=? AND revoked=1)`, chatID, chatID, actorID); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) JoinBasicGroupByInvite(ctx context.Context, userID int64, key string) (int64, *Message, map[int64]int, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, nil, nil, err
	}
	defer tx.Rollback()
	var invite BasicGroupInvite
	var revoked, needed bool
	err = tx.QueryRowContext(ctx, `SELECT chat_id,creator_id,created_at,expire_date,usage_limit,usage_count,request_needed,revoked FROM basic_group_invites WHERE invite_key=? FOR UPDATE`, key).Scan(&invite.ChatID, &invite.CreatorID, &invite.CreatedAt, &invite.ExpireDate, &invite.UsageLimit, &invite.Usage, &needed, &revoked)
	if errors.Is(err, sql.ErrNoRows) || revoked {
		return 0, nil, nil, ErrBasicGroupInviteInvalid
	}
	if err != nil {
		return 0, nil, nil, err
	}
	invite.RequestNeeded = needed
	now := int(time.Now().Unix())
	if invite.ExpireDate > 0 && invite.ExpireDate <= now {
		return 0, nil, nil, ErrBasicGroupInviteExpired
	}
	if invite.UsageLimit > 0 && invite.Usage >= invite.UsageLimit {
		return 0, nil, nil, ErrBasicGroupInviteLimit
	}
	if invite.RequestNeeded {
		return 0, nil, nil, ErrBasicGroupInviteRequestSent
	}
	var groupExists int
	err = tx.QueryRowContext(ctx, `SELECT 1 FROM basic_groups WHERE id=? FOR UPDATE`, invite.ChatID).Scan(&groupExists)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil, nil, ErrBasicGroupInviteInvalid
	}
	if err != nil {
		return 0, nil, nil, err
	}
	var existing int
	err = tx.QueryRowContext(ctx, `SELECT 1 FROM basic_group_members WHERE chat_id=? AND user_id=?`, invite.ChatID, userID).Scan(&existing)
	if err == nil {
		return 0, nil, nil, ErrBasicGroupMemberExists
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return 0, nil, nil, err
	}
	var count int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM basic_group_members WHERE chat_id=?`, invite.ChatID).Scan(&count); err != nil {
		return 0, nil, nil, err
	}
	if count >= 200 {
		return 0, nil, nil, ErrBasicGroupInviteLimit
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO basic_group_members (chat_id,user_id,inviter_id,role,joined_at,invite_key) VALUES (?,?,?,'member',?,?)`, invite.ChatID, userID, invite.CreatorID, now, key); err != nil {
		return 0, nil, nil, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE basic_groups SET version=version+1 WHERE id=?`, invite.ChatID); err != nil {
		return 0, nil, nil, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE basic_group_invites SET usage_count=usage_count+1 WHERE invite_key=?`, key); err != nil {
		return 0, nil, nil, err
	}
	service, pts, err := addBasicGroupServiceMessageTx(ctx, tx, ServiceMessageRequest{
		FromID: userID, ToID: invite.ChatID, Action: ServiceActionChatJoinedByLink, ActionLong: invite.CreatorID, Date: now,
	})
	if err != nil {
		return 0, nil, nil, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE basic_group_members SET available_min_id=? WHERE chat_id=? AND user_id=?`, service.ID, invite.ChatID, userID); err != nil {
		return 0, nil, nil, err
	}
	if err := tx.Commit(); err != nil {
		return 0, nil, nil, err
	}
	return invite.ChatID, service, pts, nil
}

func (s *Store) GetBasicGroupInviteForPreview(ctx context.Context, key string) (*BasicGroupInvite, *BasicGroup, int, error) {
	var invite BasicGroupInvite
	var group BasicGroup
	var revoked, needed bool
	var memberCount int
	err := s.DB.QueryRowContext(ctx, `SELECT i.invite_key,i.chat_id,i.creator_id,i.created_at,i.expire_date,i.usage_limit,i.usage_count,i.title,i.request_needed,i.revoked,g.title,g.about,g.photo_id,g.default_banned_rights,g.default_rights_until,g.no_forwards,g.creator_id,g.version,g.created_at,(SELECT COUNT(*) FROM basic_group_members m WHERE m.chat_id=g.id) FROM basic_group_invites i JOIN basic_groups g ON g.id=i.chat_id WHERE i.invite_key=?`, key).Scan(&invite.Key, &invite.ChatID, &invite.CreatorID, &invite.CreatedAt, &invite.ExpireDate, &invite.UsageLimit, &invite.Usage, &invite.Title, &needed, &revoked, &group.Title, &group.About, &group.PhotoID, &group.DefaultBannedRights, &group.DefaultRightsUntil, &group.NoForwards, &group.CreatorID, &group.Version, &group.CreatedAt, &memberCount)
	if errors.Is(err, sql.ErrNoRows) || revoked {
		return nil, nil, 0, ErrBasicGroupInviteInvalid
	}
	if err != nil {
		return nil, nil, 0, err
	}
	invite.RequestNeeded = needed
	now := int(time.Now().Unix())
	if invite.ExpireDate > 0 && invite.ExpireDate <= now {
		return nil, nil, 0, ErrBasicGroupInviteExpired
	}
	if invite.UsageLimit > 0 && invite.Usage >= invite.UsageLimit {
		return nil, nil, 0, ErrBasicGroupInviteLimit
	}
	group.ID = invite.ChatID
	group.MemberCount = memberCount
	return &invite, &group, memberCount, nil
}

// CreateBasicGroupJoinRequest records a pending join request for an invite link
// that requires administrator approval and returns the group's ID.
func (s *Store) CreateBasicGroupJoinRequest(ctx context.Context, userID int64, key string) (int64, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var invite BasicGroupInvite
	var revoked, needed bool
	err = tx.QueryRowContext(ctx, `SELECT chat_id,expire_date,usage_limit,usage_count,request_needed,revoked FROM basic_group_invites WHERE invite_key=? FOR UPDATE`, key).Scan(&invite.ChatID, &invite.ExpireDate, &invite.UsageLimit, &invite.Usage, &needed, &revoked)
	if errors.Is(err, sql.ErrNoRows) || revoked || !needed {
		return 0, ErrBasicGroupInviteInvalid
	}
	if err != nil {
		return 0, err
	}
	now := int(time.Now().Unix())
	if invite.ExpireDate > 0 && invite.ExpireDate <= now {
		return 0, ErrBasicGroupInviteExpired
	}
	if invite.UsageLimit > 0 && invite.Usage >= invite.UsageLimit {
		return 0, ErrBasicGroupInviteLimit
	}
	var groupExists int
	if err := tx.QueryRowContext(ctx, `SELECT 1 FROM basic_groups WHERE id=? FOR UPDATE`, invite.ChatID).Scan(&groupExists); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, ErrBasicGroupInviteInvalid
		}
		return 0, err
	}
	var existing int
	if err := tx.QueryRowContext(ctx, `SELECT 1 FROM basic_group_members WHERE chat_id=? AND user_id=?`, invite.ChatID, userID).Scan(&existing); err == nil {
		return 0, ErrBasicGroupMemberExists
	} else if !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}
	about := ""
	_ = tx.QueryRowContext(ctx, `SELECT bio FROM users WHERE id=?`, userID).Scan(&about)
	res, err := tx.ExecContext(ctx, `INSERT IGNORE INTO basic_group_join_requests (chat_id,user_id,invite_key,date,about) VALUES (?,?,?,?,?)`, invite.ChatID, userID, key, now, about)
	if err != nil {
		return 0, err
	}
	inserted, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	if inserted == 0 {
		return 0, ErrBasicGroupInviteRequestSent
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return invite.ChatID, nil
}

// basicGroupInviteManager checks whether viewerID can manage invite links and
// join requests in chatID, optionally scoped to a specific link.
func (s *Store) basicGroupInviteManager(ctx context.Context, viewerID, chatID int64, link string) (bool, error) {
	var role string
	err := s.DB.QueryRowContext(ctx, `SELECT role FROM basic_group_members WHERE chat_id=? AND user_id=?`, chatID, viewerID).Scan(&role)
	if errors.Is(err, sql.ErrNoRows) {
		return false, ErrBasicGroupNotMember
	}
	if err != nil {
		return false, err
	}
	if basicGroupCanManage(role) {
		return true, nil
	}
	var banned uint64
	var untilDate int
	if err := s.DB.QueryRowContext(ctx, `SELECT default_banned_rights,default_rights_until FROM basic_groups WHERE id=?`, chatID).Scan(&banned, &untilDate); err != nil {
		return false, err
	}
	if (untilDate == 0 || untilDate > int(time.Now().Unix())) && banned&BasicGroupBanInviteUsers != 0 {
		return false, ErrBasicGroupPermission
	}
	if link != "" {
		var creatorID int64
		err := s.DB.QueryRowContext(ctx, `SELECT creator_id FROM basic_group_invites WHERE invite_key=? AND chat_id=?`, link, chatID).Scan(&creatorID)
		if errors.Is(err, sql.ErrNoRows) {
			return false, ErrBasicGroupInviteInvalid
		}
		if err != nil {
			return false, err
		}
		if creatorID != viewerID {
			return false, ErrBasicGroupNotOwner
		}
	}
	return false, nil
}

// BasicGroupJoinRequests lists pending join requests for a basic group.
func (s *Store) BasicGroupJoinRequests(ctx context.Context, viewerID, chatID int64, link, q string, offsetDate int, offsetUserID int64, limit int) ([]BasicGroupJoinRequest, int, error) {
	manage, err := s.basicGroupInviteManager(ctx, viewerID, chatID, link)
	if err != nil {
		return nil, 0, err
	}
	if limit <= 0 || limit > 100 {
		limit = 100
	}
	base := ` FROM basic_group_join_requests r
		JOIN users u ON u.id=r.user_id
		LEFT JOIN basic_group_invites i ON i.invite_key=r.invite_key AND i.chat_id=r.chat_id
		WHERE r.chat_id=?`
	args := []any{chatID}
	if link != "" {
		base += ` AND r.invite_key=?`
		args = append(args, link)
	} else if !manage {
		base += ` AND i.creator_id=?`
		args = append(args, viewerID)
	}
	if q != "" {
		like := "%" + escapeLike(q) + "%"
		base += ` AND (u.first_name LIKE ? OR u.last_name LIKE ? OR u.username LIKE ?)`
		args = append(args, like, like, like)
	}
	var count int
	if err := s.DB.QueryRowContext(ctx, `SELECT COUNT(*)`+base, args...).Scan(&count); err != nil {
		return nil, 0, err
	}
	pageArgs := append([]any{}, args...)
	page := base
	if offsetDate > 0 && offsetUserID > 0 {
		page += ` AND (r.date<? OR (r.date=? AND r.user_id<?))`
		pageArgs = append(pageArgs, offsetDate, offsetDate, offsetUserID)
	}
	page += ` ORDER BY r.date DESC,r.user_id DESC LIMIT ?`
	pageArgs = append(pageArgs, limit)
	rows, err := s.DB.QueryContext(ctx, `SELECT r.user_id,r.date,r.about,r.invite_key`+page, pageArgs...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	out := make([]BasicGroupJoinRequest, 0)
	for rows.Next() {
		var item BasicGroupJoinRequest
		item.ChatID = chatID
		if err := rows.Scan(&item.UserID, &item.Date, &item.About, &item.InviteKey); err != nil {
			return nil, 0, err
		}
		out = append(out, item)
	}
	return out, count, rows.Err()
}

func (s *Store) BasicGroupAdminIDs(ctx context.Context, chatID int64) ([]int64, error) {
	rows, err := s.DB.QueryContext(ctx, `SELECT user_id FROM basic_group_members WHERE chat_id=? AND role IN ('owner','admin')`, chatID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := make([]int64, 0)
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func (s *Store) BasicGroupsWithPendingJoinRequests(ctx context.Context, viewerID int64) ([]int64, error) {
	rows, err := s.DB.QueryContext(ctx,
		`SELECT r.chat_id FROM basic_group_join_requests r
		 JOIN basic_group_members m ON m.chat_id=r.chat_id AND m.user_id=? AND m.role IN ('owner','admin')
		 GROUP BY r.chat_id`, viewerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := make([]int64, 0)
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func (s *Store) PendingBasicGroupJoinRequests(ctx context.Context, chatID int64) (int, []int64, error) {
	var count int
	if err := s.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM basic_group_join_requests WHERE chat_id=?`, chatID).Scan(&count); err != nil {
		return 0, nil, err
	}
	rows, err := s.DB.QueryContext(ctx, `SELECT user_id FROM basic_group_join_requests WHERE chat_id=? ORDER BY date DESC LIMIT 5`, chatID)
	if err != nil {
		return 0, nil, err
	}
	defer rows.Close()
	recent := make([]int64, 0)
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return 0, nil, err
		}
		recent = append(recent, id)
	}
	return count, recent, rows.Err()
}

// DecideBasicGroupJoinRequest approves or rejects a pending join request.
// Approved joins are admitted using the same path as direct invite imports.
func (s *Store) DecideBasicGroupJoinRequest(ctx context.Context, actorID, chatID, userID int64, approved bool) (*Message, map[int64]int, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback()
	service, pts, err := decideBasicGroupJoinRequestTx(ctx, tx, actorID, chatID, userID, approved)
	if err != nil {
		return nil, nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, err
	}
	return service, pts, nil
}

func decideBasicGroupJoinRequestTx(ctx context.Context, tx *sql.Tx, actorID, chatID, userID int64, approved bool) (*Message, map[int64]int, error) {
	var err error
	// Check the actor's rights before touching the target's pending request so
	// non-members cannot enumerate join requests via error differences.
	var role string
	err = tx.QueryRowContext(ctx, `SELECT role FROM basic_group_members WHERE chat_id=? AND user_id=?`, chatID, actorID).Scan(&role)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, ErrBasicGroupNotMember
	}
	if err != nil {
		return nil, nil, err
	}
	if !basicGroupCanManage(role) {
		var banned uint64
		var untilDate int
		if err := tx.QueryRowContext(ctx, `SELECT default_banned_rights,default_rights_until FROM basic_groups WHERE id=?`, chatID).Scan(&banned, &untilDate); err != nil {
			return nil, nil, err
		}
		if (untilDate == 0 || untilDate > int(time.Now().Unix())) && banned&BasicGroupBanInviteUsers != 0 {
			return nil, nil, ErrBasicGroupPermission
		}
		// Verify the actor can manage at least one active request-needed invite
		// before looking up any target's pending request, avoiding an enumeration oracle.
		var ownInvite int
		if err := tx.QueryRowContext(ctx,
			`SELECT 1 FROM basic_group_invites WHERE chat_id=? AND creator_id=? AND request_needed=1 AND revoked=0
			 AND (expire_date=0 OR expire_date>UNIX_TIMESTAMP()) AND (usage_limit=0 OR usage_count<usage_limit) LIMIT 1`,
			chatID, actorID).Scan(&ownInvite); errors.Is(err, sql.ErrNoRows) {
			return nil, nil, ErrBasicGroupNotOwner
		} else if err != nil {
			return nil, nil, err
		}
	}
	requestQuery := `SELECT invite_key FROM basic_group_join_requests WHERE chat_id=? AND user_id=?`
	requestArgs := []any{chatID, userID}
	if !basicGroupCanManage(role) {
		// Non-admins may only see requests filed through their own active invites.
		requestQuery += ` AND invite_key IN (SELECT invite_key FROM basic_group_invites
			WHERE chat_id=? AND creator_id=? AND request_needed=1 AND revoked=0
			  AND (expire_date=0 OR expire_date>UNIX_TIMESTAMP())
			  AND (usage_limit=0 OR usage_count<usage_limit))`
		requestArgs = append(requestArgs, chatID, actorID)
	}
	var inviteKey string
	err = tx.QueryRowContext(ctx, requestQuery+` FOR UPDATE`, requestArgs...).Scan(&inviteKey)
	if errors.Is(err, sql.ErrNoRows) {
		if !basicGroupCanManage(role) {
			return nil, nil, ErrBasicGroupNotOwner
		}
		return nil, nil, ErrBasicGroupJoinRequestMissing
	}
	if err != nil {
		return nil, nil, err
	}
	var creatorID int64
	var expireDate, usageLimit, usage int
	var revoked, needed bool
	err = tx.QueryRowContext(ctx,
		`SELECT creator_id,expire_date,usage_limit,usage_count,request_needed,revoked FROM basic_group_invites WHERE invite_key=? AND chat_id=? FOR UPDATE`,
		inviteKey, chatID).Scan(&creatorID, &expireDate, &usageLimit, &usage, &needed, &revoked)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, ErrBasicGroupInviteInvalid
	}
	if err != nil {
		return nil, nil, err
	}
	if !basicGroupCanManage(role) && creatorID != actorID {
		return nil, nil, ErrBasicGroupNotOwner
	}
	var service *Message
	var pts map[int64]int
	if approved {
		if revoked || !needed {
			return nil, nil, ErrBasicGroupInviteInvalid
		}
		now := int(time.Now().Unix())
		if expireDate > 0 && expireDate <= now {
			return nil, nil, ErrBasicGroupInviteExpired
		}
		if usageLimit > 0 && usage >= usageLimit {
			return nil, nil, ErrBasicGroupInviteLimit
		}
		var groupExists int
		if err := tx.QueryRowContext(ctx, `SELECT 1 FROM basic_groups WHERE id=? FOR UPDATE`, chatID).Scan(&groupExists); err != nil {
			return nil, nil, err
		}
		var existing int
		if err := tx.QueryRowContext(ctx, `SELECT 1 FROM basic_group_members WHERE chat_id=? AND user_id=?`, chatID, userID).Scan(&existing); err == nil {
			return nil, nil, ErrBasicGroupMemberExists
		} else if !errors.Is(err, sql.ErrNoRows) {
			return nil, nil, err
		}
		var count int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM basic_group_members WHERE chat_id=?`, chatID).Scan(&count); err != nil {
			return nil, nil, err
		}
		if count >= 200 {
			return nil, nil, ErrBasicGroupInviteLimit
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO basic_group_members (chat_id,user_id,inviter_id,role,joined_at,invite_key) VALUES (?,?,?,'member',?,?)`, chatID, userID, creatorID, now, inviteKey); err != nil {
			return nil, nil, err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE basic_groups SET version=version+1 WHERE id=?`, chatID); err != nil {
			return nil, nil, err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE basic_group_invites SET usage_count=usage_count+1 WHERE invite_key=? AND chat_id=?`, inviteKey, chatID); err != nil {
			return nil, nil, err
		}
		service, pts, err = addBasicGroupServiceMessageTx(ctx, tx, ServiceMessageRequest{
			FromID: userID, ToID: chatID, Action: ServiceActionChatJoinedByRequest, Date: now,
		})
		if err != nil {
			return nil, nil, err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE basic_group_members SET available_min_id=? WHERE chat_id=? AND user_id=?`, service.ID, chatID, userID); err != nil {
			return nil, nil, err
		}
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM basic_group_join_requests WHERE chat_id=? AND user_id=?`, chatID, userID); err != nil {
		return nil, nil, err
	}
	return service, pts, nil
}

func (s *Store) DecideAllBasicGroupJoinRequests(ctx context.Context, actorID, chatID int64, link string, approved bool) ([]*Message, []map[int64]int, error) {
	manage, err := s.basicGroupInviteManager(ctx, actorID, chatID, link)
	if err != nil {
		return nil, nil, err
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback()
	query := `SELECT r.user_id FROM basic_group_join_requests r WHERE r.chat_id=?`
	args := []any{chatID}
	if link != "" {
		query += ` AND r.invite_key=?`
		args = append(args, link)
	} else if !manage {
		query += ` AND EXISTS (SELECT 1 FROM basic_group_invites i WHERE i.invite_key=r.invite_key AND i.chat_id=r.chat_id AND i.creator_id=?)`
		args = append(args, actorID)
	}
	query += ` ORDER BY r.date,r.user_id`
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, nil, err
	}
	ids := make([]int64, 0)
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, nil, err
		}
		ids = append(ids, id)
	}
	if err := rows.Close(); err != nil {
		return nil, nil, err
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	services := make([]*Message, 0, len(ids))
	ptsList := make([]map[int64]int, 0, len(ids))
	for _, id := range ids {
		service, pts, err := decideBasicGroupJoinRequestTx(ctx, tx, actorID, chatID, id, approved)
		if err != nil {
			return nil, nil, err
		}
		if service != nil {
			services = append(services, service)
			ptsList = append(ptsList, pts)
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, err
	}
	return services, ptsList, nil
}

// EditBasicGroupMessage edits a message sent by editorID to a basic group and
// appends an edit update to every member's pts log.
func (s *Store) EditBasicGroupMessage(ctx context.Context, messageID, editorID, groupID int64, text string, setText bool, entities []byte, date int, flags MessageEditFlags) (*Message, map[int64]int, error) {
	var msg *Message
	ptsByUser := make(map[int64]int)
	err := retryOnLockConflict(ctx, 3, func() error {
		tx, err := s.DB.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		var fromID, toID int64
		var serviceAction int
		err = tx.QueryRowContext(ctx, `SELECT from_id,to_id,service_action FROM messages WHERE id=? FOR UPDATE`, messageID).Scan(&fromID, &toID, &serviceAction)
		if errors.Is(err, sql.ErrNoRows) {
			return sql.ErrNoRows
		}
		if err != nil {
			return err
		}
		if serviceAction != 0 || toID != groupID {
			return sql.ErrNoRows
		}
		var editorMinID int64
		err = tx.QueryRowContext(ctx,
			`SELECT bgm.available_min_id FROM basic_group_members bgm JOIN basic_groups bg ON bg.id=bgm.chat_id
			 WHERE bgm.chat_id=? AND bgm.user_id=? AND `+basicGroupViewAllowed,
			groupID, editorID).Scan(&editorMinID)
		if errors.Is(err, sql.ErrNoRows) {
			var exists int
			if e := tx.QueryRowContext(ctx, `SELECT 1 FROM basic_group_members WHERE chat_id=? AND user_id=?`, groupID, editorID).Scan(&exists); e == nil {
				return ErrBasicGroupPermission
			} else if !errors.Is(e, sql.ErrNoRows) {
				return e
			}
			return ErrBasicGroupNotMember
		}
		if err != nil {
			return err
		}
		if messageID < editorMinID {
			return sql.ErrNoRows
		}
		if fromID != editorID {
			return ErrMessageNotOwned
		}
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
		if err != nil {
			return err
		}
		msg, err = scanMessage(tx.QueryRowContext(ctx, `SELECT `+messageCols+` FROM messages WHERE id=?`, messageID))
		if err != nil {
			return err
		}
		rows, err := tx.QueryContext(ctx,
			`SELECT bgm.user_id FROM basic_group_members bgm JOIN basic_groups bg ON bg.id=bgm.chat_id
			 WHERE bgm.chat_id=? AND (bgm.user_id=? OR (`+basicGroupViewAllowed+` AND ?>=bgm.available_min_id))
			 ORDER BY bgm.user_id`, groupID, editorID, messageID)
		if err != nil {
			return err
		}
		members := make([]int64, 0)
		for rows.Next() {
			var uid int64
			if err := rows.Scan(&uid); err != nil {
				rows.Close()
				return err
			}
			members = append(members, uid)
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if err := rows.Err(); err != nil {
			return err
		}
		ptsByUser = make(map[int64]int, len(members))
		for _, uid := range members {
			pts, err := nextPtsTx(ctx, tx, uid, date)
			if err != nil {
				return err
			}
			if err := appendUpdateTx(ctx, tx, uid, pts, date, UpdateKindEdit, messageID, groupID); err != nil {
				return err
			}
			ptsByUser[uid] = pts
		}
		return tx.Commit()
	})
	if err != nil {
		return nil, nil, err
	}
	return msg, ptsByUser, nil
}

// RecordBasicGroupPinnedUpdates advances every group member's pts once per
// message id and appends a PinnedMessages update row per id, so online pushes
// and getDifference replay agree on pts. It returns the last pts per member.
func (s *Store) RecordBasicGroupPinnedUpdates(ctx context.Context, chatID int64, msgIDs []int64, pinned bool, date int) (map[int64]int, error) {
	ptsByUser := make(map[int64]int)
	if len(msgIDs) == 0 {
		return ptsByUser, nil
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT user_id FROM basic_group_members WHERE chat_id=? ORDER BY user_id`, chatID)
	if err != nil {
		return nil, err
	}
	members := make([]int64, 0)
	for rows.Next() {
		var uid int64
		if err := rows.Scan(&uid); err != nil {
			rows.Close()
			return nil, err
		}
		members = append(members, uid)
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	payload := []byte{0}
	if pinned {
		payload = []byte{1}
	}
	for _, uid := range members {
		for _, msgID := range msgIDs {
			pts, err := nextPtsTx(ctx, tx, uid, date)
			if err != nil {
				return nil, err
			}
			if err := appendUpdateTxPayload(ctx, tx, uid, pts, date, UpdateKindPinnedMessages, msgID, chatID, payload); err != nil {
				return nil, err
			}
			ptsByUser[uid] = pts
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return ptsByUser, nil
}

// BasicGroupReadMarkExpireSeconds matches chat_read_mark_expire_period in the
// client configuration: read receipts are kept for 7 days after a message is
// sent.
const BasicGroupReadMarkExpireSeconds = 7 * 24 * 60 * 60

// MarkBasicGroupRead updates the reader's inbox boundary, records a read mark
// event for getMessageReadParticipants, and advances every other member's
// group outbox boundary to the minimum read position of the remaining members.
// The outbox map contains only members whose boundary advanced.
func (s *Store) MarkBasicGroupRead(ctx context.Context, viewerID, groupID, maxID int64, date int) (int, map[int64]int, map[int64]int64, error) {
	ptsByUser := make(map[int64]int)
	outboxByUser := make(map[int64]int64)
	err := retryOnLockConflict(ctx, 3, func() error {
		tx, err := s.DB.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		var one int
		err = tx.QueryRowContext(ctx,
			`SELECT 1 FROM basic_group_members bgm JOIN basic_groups bg ON bg.id=bgm.chat_id
			 WHERE bgm.chat_id=? AND bgm.user_id=? AND `+basicGroupViewAllowed,
			groupID, viewerID).Scan(&one)
		if errors.Is(err, sql.ErrNoRows) {
			var exists int
			if e := tx.QueryRowContext(ctx, `SELECT 1 FROM basic_group_members WHERE chat_id=? AND user_id=?`, groupID, viewerID).Scan(&exists); e == nil {
				return ErrBasicGroupPermission
			} else if !errors.Is(e, sql.ErrNoRows) {
				return e
			}
			return ErrBasicGroupNotMember
		}
		if err != nil {
			return err
		}
		var prevInbox int64
		err = tx.QueryRowContext(ctx,
			`SELECT read_inbox_max_id FROM dialog_read WHERE owner_id=? AND peer_id=? FOR UPDATE`,
			viewerID, groupID).Scan(&prevInbox)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO dialog_read (owner_id, peer_id, read_inbox_max_id, read_outbox_max_id)
			 VALUES (?,?,GREATEST(0,?),0)
			 ON DUPLICATE KEY UPDATE read_inbox_max_id=GREATEST(read_inbox_max_id,VALUES(read_inbox_max_id))`,
			viewerID, groupID, maxID); err != nil {
			return err
		}
		if maxID > prevInbox {
			if _, err := tx.ExecContext(ctx,
				`INSERT INTO basic_group_read_events (group_id, user_id, max_id, read_at)
				 VALUES (?,?,?,?)
				 ON DUPLICATE KEY UPDATE read_at=LEAST(read_at,VALUES(read_at))`,
				groupID, viewerID, maxID, date); err != nil {
				return err
			}
		}
		ownerPts, err := nextPtsTx(ctx, tx, viewerID, date)
		if err != nil {
			return err
		}
		if err := appendUpdateTx(ctx, tx, viewerID, ownerPts, date, UpdateKindReadInbox, maxID, groupID); err != nil {
			return err
		}
		rows, err := tx.QueryContext(ctx,
			`SELECT bgm.user_id, COALESCE(dr.read_inbox_max_id,0), COALESCE(dr.read_outbox_max_id,0), bgm.available_min_id
			 FROM basic_group_members bgm
			 LEFT JOIN dialog_read dr ON dr.owner_id=bgm.user_id AND dr.peer_id=bgm.chat_id
			 WHERE bgm.chat_id=? ORDER BY bgm.user_id`, groupID)
		if err != nil {
			return err
		}
		type memberRead struct {
			userID int64
			inbox  int64
			outbox int64
		}
		members := make([]memberRead, 0)
		for rows.Next() {
			var m memberRead
			var availableMinID int64
			if err := rows.Scan(&m.userID, &m.inbox, &m.outbox, &availableMinID); err != nil {
				rows.Close()
				return err
			}
			// Messages before a member's available_min_id are invisible to
			// them, so they cannot block read receipts for those messages.
			if availableMinID > 0 && availableMinID-1 > m.inbox {
				m.inbox = availableMinID - 1
			}
			members = append(members, m)
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if err := rows.Err(); err != nil {
			return err
		}
		ptsByUser = make(map[int64]int, len(members))
		outboxByUser = make(map[int64]int64, len(members))
		for _, target := range members {
			if target.userID == viewerID {
				continue
			}
			minOther := int64(-1)
			for _, other := range members {
				if other.userID == target.userID {
					continue
				}
				if minOther < 0 || other.inbox < minOther {
					minOther = other.inbox
				}
			}
			if minOther <= 0 || minOther <= target.outbox {
				continue
			}
			if _, err := tx.ExecContext(ctx,
				`INSERT INTO dialog_read (owner_id, peer_id, read_inbox_max_id, read_outbox_max_id)
				 VALUES (?,?,0,?)
				 ON DUPLICATE KEY UPDATE read_outbox_max_id=GREATEST(read_outbox_max_id,VALUES(read_outbox_max_id))`,
				target.userID, groupID, minOther); err != nil {
				return err
			}
			pts, err := nextPtsTx(ctx, tx, target.userID, date)
			if err != nil {
				return err
			}
			if err := appendUpdateTx(ctx, tx, target.userID, pts, date, UpdateKindReadOutbox, minOther, groupID); err != nil {
				return err
			}
			ptsByUser[target.userID] = pts
			outboxByUser[target.userID] = minOther
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		ptsByUser[viewerID] = ownerPts
		return nil
	})
	if err != nil {
		return 0, nil, nil, err
	}
	return ptsByUser[viewerID], ptsByUser, outboxByUser, nil
}

type BasicGroupDeleteResult struct {
	Deleted []int64
	// Pts holds the last pts for each affected user.
	Pts map[int64]int
	// Groups lists the group chats that had messages deleted.
	Groups map[int64]bool
	// DeletedByGroup maps each group chat id to the ids deleted in it.
	DeletedByGroup map[int64][]int64
	// GroupMessageIDs lists every requested id that is a basic group message,
	// including ones the actor was not allowed to delete.
	GroupMessageIDs []int64
}

// DeleteBasicGroupMessages deletes messages belonging to basic groups that the
// actor can delete (own messages, or any message if owner/admin), and appends
// delete updates for every group member.
func (s *Store) DeleteBasicGroupMessages(ctx context.Context, actorID int64, ids []int64, date int) (*BasicGroupDeleteResult, error) {
	res := &BasicGroupDeleteResult{Pts: map[int64]int{}, Groups: map[int64]bool{}, DeletedByGroup: map[int64][]int64{}}
	err := retryOnLockConflict(ctx, 3, func() error {
		tx, err := s.DB.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		res = &BasicGroupDeleteResult{Pts: map[int64]int{}, Groups: map[int64]bool{}, DeletedByGroup: map[int64][]int64{}}
		roles := map[int64]string{}
		minIDs := map[int64]int64{}
		membersByGroup := map[int64][]int64{}
		memberMinIDs := map[int64]map[int64]int64{}
		for _, id := range ids {
			var fromID, toID int64
			err := tx.QueryRowContext(ctx, `SELECT from_id,to_id FROM messages WHERE id=? FOR UPDATE`, id).Scan(&fromID, &toID)
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			if err != nil {
				return err
			}
			if !(toID <= BasicGroupIDStart && toID > -1000000000000) {
				continue
			}
			res.GroupMessageIDs = append(res.GroupMessageIDs, id)
			var role string
			var actorMinID int64
			if cached, ok := roles[toID]; ok {
				role = cached
				actorMinID = minIDs[toID]
			} else {
				err = tx.QueryRowContext(ctx,
					`SELECT bgm.role,bgm.available_min_id FROM basic_group_members bgm JOIN basic_groups bg ON bg.id=bgm.chat_id
					 WHERE bgm.chat_id=? AND bgm.user_id=? AND `+basicGroupViewAllowed,
					toID, actorID).Scan(&role, &actorMinID)
				if errors.Is(err, sql.ErrNoRows) {
					role = ""
				} else if err != nil {
					return err
				}
				roles[toID] = role
				minIDs[toID] = actorMinID
			}
			if role == "" || id < actorMinID {
				continue
			}
			if fromID != actorID && role != "owner" && role != "admin" {
				continue
			}
			members, ok := membersByGroup[toID]
			if !ok {
				rows, err := tx.QueryContext(ctx, `SELECT user_id,available_min_id FROM basic_group_members WHERE chat_id=? ORDER BY user_id`, toID)
				if err != nil {
					return err
				}
				members = make([]int64, 0)
				minByUser := make(map[int64]int64)
				for rows.Next() {
					var uid, minID int64
					if err := rows.Scan(&uid, &minID); err != nil {
						rows.Close()
						return err
					}
					members = append(members, uid)
					minByUser[uid] = minID
				}
				if err := rows.Close(); err != nil {
					return err
				}
				if err := rows.Err(); err != nil {
					return err
				}
				membersByGroup[toID] = members
				memberMinIDs[toID] = minByUser
			}
			if _, err := tx.ExecContext(ctx, `DELETE FROM messages WHERE id=?`, id); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `DELETE FROM message_pins WHERE msg_id=?`, id); err != nil {
				return err
			}
			for _, uid := range members {
				if id < memberMinIDs[toID][uid] {
					continue
				}
				pts, err := nextPtsTx(ctx, tx, uid, date)
				if err != nil {
					return err
				}
				if err := appendUpdateTx(ctx, tx, uid, pts, date, UpdateKindDelete, id, toID); err != nil {
					return err
				}
				res.Pts[uid] = pts
			}
			res.Deleted = append(res.Deleted, id)
			res.Groups[toID] = true
			res.DeletedByGroup[toID] = append(res.DeletedByGroup[toID], id)
		}
		return tx.Commit()
	})
	if err != nil {
		return nil, err
	}
	return res, nil
}

// SearchBasicGroupMessages searches messages in a basic group the viewer belongs to.
func (s *Store) SearchBasicGroupMessages(ctx context.Context, viewerID, groupID int64, query string, pinnedOnly, chatPhotos bool, offsetID, maxID, minID int64, addOffset, limit int) (int, []Message, error) {
	base := ` FROM messages m`
	args := make([]any, 0, 10)
	if pinnedOnly {
		base += ` JOIN message_pins p ON p.msg_id=m.id AND p.owner_id=? AND p.peer_id=?`
		args = append(args, groupID, groupID)
	}
	af, afArgs := messageAuthKeyFilter(ctx, "m")
	base += ` WHERE m.to_id=? AND EXISTS (
		SELECT 1 FROM basic_group_members bgm JOIN basic_groups bg ON bg.id=bgm.chat_id
		WHERE bgm.chat_id=m.to_id AND bgm.user_id=? AND m.id>=bgm.available_min_id AND ` + basicGroupViewAllowed + `)` + hiddenFilter + af
	args = append(args, groupID, viewerID, viewerID)
	args = append(args, afArgs...)
	if chatPhotos {
		base += ` AND m.service_action=?`
		args = append(args, ServiceActionChatEditPhoto)
	} else {
		base += ` AND m.service_action=0`
	}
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

// GetVisibleMessages looks up message IDs visible to viewerID, including
// messages in basic groups the viewer is a member of.
func (s *Store) GetVisibleMessages(ctx context.Context, viewerID int64, ids []int64) ([]Message, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	ph := make([]string, len(ids))
	args := make([]any, 0, len(ids)+4)
	for i, id := range ids {
		ph[i] = "?"
		args = append(args, id)
	}
	args = append(args, viewerID, viewerID, viewerID, viewerID)
	af, afArgs := messageAuthKeyFilter(ctx, "m")
	args = append(args, afArgs...)
	q := `SELECT ` + messageCols + ` FROM messages m
		WHERE m.id IN (` + strings.Join(ph, ",") + `)
		  AND (` + privateMessageBranch + ` OR (` + basicGroupVisibleFilter("m") + `))` + hiddenFilter + af + ` ORDER BY m.id`
	rows, err := s.DB.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMessages(rows)
}

// SetBasicGroupHistoryTTLWithService changes a basic group's shared auto-delete
// period and appends the messageActionSetMessagesTTL service message for every
// member. changed is false when the period already matches the stored value.
func (s *Store) SetBasicGroupHistoryTTLWithService(ctx context.Context, actorID, chatID int64, period, action, date int) (bool, *Message, map[int64]int, error) {
	var changed bool
	var svc *Message
	var pts map[int64]int
	err := retryOnLockConflict(ctx, 3, func() error {
		var e error
		changed, svc, pts, e = s.setBasicGroupHistoryTTLWithServiceOnce(ctx, actorID, chatID, period, action, date)
		return e
	})
	if err != nil {
		return false, nil, nil, err
	}
	return changed, svc, pts, nil
}

func (s *Store) setBasicGroupHistoryTTLWithServiceOnce(ctx context.Context, actorID, chatID int64, period, action, date int) (bool, *Message, map[int64]int, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, nil, nil, err
	}
	defer tx.Rollback()

	var cur int
	err = tx.QueryRowContext(ctx,
		`SELECT g.ttl_period FROM basic_groups g JOIN basic_group_members m ON m.chat_id=g.id WHERE g.id=? AND m.user_id=? FOR UPDATE`,
		chatID, actorID).Scan(&cur)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil, nil, ErrBasicGroupNotFound
	}
	if err != nil {
		return false, nil, nil, err
	}
	if cur == period {
		if err := tx.Commit(); err != nil {
			return false, nil, nil, err
		}
		return false, nil, nil, nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE basic_groups SET ttl_period=?, version=version+1 WHERE id=?`, period, chatID); err != nil {
		return false, nil, nil, err
	}
	msg, pts, err := addBasicGroupServiceMessageTx(ctx, tx, ServiceMessageRequest{
		FromID: actorID, ToID: chatID, Action: action, ActionInt: int32(period), Date: date, NoTTL: true,
	})
	if err != nil {
		return false, nil, nil, err
	}
	if err := tx.Commit(); err != nil {
		return false, nil, nil, err
	}
	return true, msg, pts, nil
}

// AddBasicGroupServiceMessage inserts a service message into a basic group and
// records a NewMessage update at every member's pts.
func (s *Store) AddBasicGroupServiceMessage(ctx context.Context, fromID, chatID int64, action int, replyTo, date int) (*Message, map[int64]int, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback()
	msg, pts, err := addBasicGroupServiceMessageTx(ctx, tx, ServiceMessageRequest{FromID: fromID, ToID: chatID, Action: action, ReplyTo: int64(replyTo), Date: date})
	if err != nil {
		return nil, nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, err
	}
	return msg, pts, nil
}

func addBasicGroupServiceMessageTx(ctx context.Context, tx *sql.Tx, req ServiceMessageRequest) (*Message, map[int64]int, error) {
	res, err := tx.ExecContext(ctx,
		`INSERT INTO messages (from_id,to_id,text,date,service_action,action_int,action_long,media_kind,media_id,reply_to_id,ttl_period,expires_at)
		 VALUES (?,?,?,?,?,?,?,?,?,?,0,0)`,
		req.FromID, req.ToID, req.Text, req.Date, req.Action, req.ActionInt, req.ActionLong,
		req.MediaKind, req.MediaID, req.ReplyTo)
	if err != nil {
		return nil, nil, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return nil, nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT user_id FROM basic_group_members WHERE chat_id=? ORDER BY user_id`, req.ToID)
	if err != nil {
		return nil, nil, err
	}
	members := make([]int64, 0)
	for rows.Next() {
		var uid int64
		if err := rows.Scan(&uid); err != nil {
			rows.Close()
			return nil, nil, err
		}
		members = append(members, uid)
	}
	if err := rows.Close(); err != nil {
		return nil, nil, err
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	ptsByUser := make(map[int64]int, len(members))
	for _, uid := range members {
		pts, err := nextPtsTx(ctx, tx, uid, req.Date)
		if err != nil {
			return nil, nil, err
		}
		if err := appendUpdateTx(ctx, tx, uid, pts, req.Date, UpdateKindNewMessage, id, req.ToID); err != nil {
			return nil, nil, err
		}
		ptsByUser[uid] = pts
	}
	return &Message{
		ID: id, FromID: req.FromID, ToID: req.ToID, Text: req.Text, Date: req.Date, ServiceAction: req.Action,
		ActionInt: req.ActionInt, ActionLong: req.ActionLong,
		MediaKind: req.MediaKind, MediaID: req.MediaID,
		Reply: ReplyInfo{MsgID: req.ReplyTo},
	}, ptsByUser, nil
}
