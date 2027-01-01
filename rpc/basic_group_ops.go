package rpc

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

// resolveBasicGroup returns nil when peer is not an InputPeerChat. For a chat
// peer it enforces that the viewer is a member of that basic group.
func resolveBasicGroup(ctx context.Context, st *database.Store, viewerID int64, peer tg.InputPeerClass) (*database.BasicGroup, []database.BasicGroupMember, error) {
	chatID, ok := basicGroupPeerID(peer)
	if !ok {
		return nil, nil, nil
	}
	group, members, err := st.GetBasicGroup(ctx, viewerID, chatID)
	if err != nil {
		return nil, nil, basicGroupError(err)
	}
	return group, members, nil
}

// resolveBasicGroupViewer returns nil when peer is not an InputPeerChat. For a
// chat peer it authorizes the viewer without loading the full member list.
func resolveBasicGroupViewer(ctx context.Context, st *database.Store, viewerID int64, peer tg.InputPeerClass) (*database.BasicGroup, error) {
	chatID, ok := basicGroupPeerID(peer)
	if !ok {
		return nil, nil
	}
	group, err := st.GetBasicGroupViewer(ctx, viewerID, chatID)
	if err != nil {
		return nil, basicGroupError(err)
	}
	return group, nil
}

type sendTarget struct {
	user    *database.User
	group   *database.BasicGroup
	members []database.BasicGroupMember
}

func (t *sendTarget) id() int64 {
	if t.group != nil {
		return t.group.ID
	}
	if t.user != nil {
		return t.user.ID
	}
	return 0
}

// resolveSendTarget accepts both private users and basic groups, enforcing
// the appropriate per-peer send permission.
func (d *Dispatcher) resolveSendTarget(ctx context.Context, st *database.Store, viewerID int64, peer tg.InputPeerClass, banned uint64) (*sendTarget, error) {
	group, members, err := resolveBasicGroup(ctx, st, viewerID, peer)
	if err != nil {
		return nil, err
	}
	if group != nil {
		if !basicGroupMemberCan(group, members, viewerID, database.BasicGroupBanViewMessages) {
			return nil, authErr(400, "CHAT_RESTRICTED")
		}
		if !basicGroupMemberCan(group, members, viewerID, database.BasicGroupBanSendMessages|banned) {
			return nil, authErr(403, "CHAT_WRITE_FORBIDDEN")
		}
		return &sendTarget{group: group, members: members}, nil
	}
	user, err := resolvePeerUser(ctx, st, peer, viewerID)
	if err != nil {
		return nil, err
	}
	return &sendTarget{user: user}, nil
}

func (d *Dispatcher) sendToTarget(ctx context.Context, st *database.Store, viewerID int64, target *sendTarget, p privateSend) (*tg.Updates, error) {
	if target.group != nil {
		return d.sendBasicGroupMessage(ctx, st, viewerID, target.group, target.members, p)
	}
	_, _, upd, err := d.sendPrivateMessage(ctx, st, viewerID, target.user, p)
	return upd, err
}

func basicGroupMemberIDs(members []database.BasicGroupMember) []int64 {
	ids := make([]int64, len(members))
	for i, member := range members {
		ids[i] = member.UserID
	}
	return ids
}

// userRowsByIDs loads user rows in a single batched query. The returned map
// lets fanout loops build per-viewer TL users without re-querying the database
// for every recipient.
func (d *Dispatcher) userRowsByIDs(ctx context.Context, st *database.Store, ids []int64) map[int64]*database.User {
	seen := make(map[int64]bool, len(ids))
	uniq := make([]int64, 0, len(ids))
	for _, id := range ids {
		if id <= 0 || seen[id] {
			continue
		}
		seen[id] = true
		uniq = append(uniq, id)
	}
	out := make(map[int64]*database.User, len(uniq))
	if len(uniq) == 0 {
		return out
	}
	rows, err := st.GetUsersByIDs(ctx, uniq)
	if err != nil {
		return out
	}
	for i := range rows {
		out[rows[i].ID] = &rows[i]
	}
	return out
}

func (d *Dispatcher) usersTLForRows(ctx context.Context, st *database.Store, viewerID int64, rows map[int64]*database.User, ids []int64) []tg.UserClass {
	seen := make(map[int64]bool, len(ids))
	users := make([]tg.UserClass, 0, len(ids))
	for _, id := range ids {
		if id <= 0 || seen[id] {
			continue
		}
		seen[id] = true
		if user := rows[id]; user != nil {
			users = append(users, d.userTLFor(ctx, st, user, viewerID))
		}
	}
	return users
}

// usersTLByIDs hydrates TL users for the given IDs with one batched query,
// preserving the first-seen order and dropping duplicates.
func (d *Dispatcher) usersTLByIDs(ctx context.Context, st *database.Store, viewerID int64, ids []int64) []tg.UserClass {
	rows := d.userRowsByIDs(ctx, st, ids)
	return d.usersTLForRows(ctx, st, viewerID, rows, ids)
}

func (d *Dispatcher) basicGroupUsersTL(ctx context.Context, st *database.Store, viewerID int64, members []database.BasicGroupMember) []tg.UserClass {
	return d.usersTLByIDs(ctx, st, viewerID, basicGroupMemberIDs(members))
}

// basicGroupMessageUserIDs collects the users referenced by a message update
// (sender, reply/forward authors and contact cards) instead of every group
// member, so updates stay bounded no matter how large the group is.
func (d *Dispatcher) basicGroupMessageUserIDs(ctx context.Context, st *database.Store, viewerID int64, msgs ...*database.Message) []int64 {
	ids := make([]int64, 0, len(msgs)*4)
	for _, msg := range msgs {
		if msg == nil {
			continue
		}
		if msg.FromID > 0 {
			ids = append(ids, msg.FromID)
		}
		if msg.ToID > 0 {
			ids = append(ids, msg.ToID)
		}
		ids = append(ids, replyUserIDs(msg.Reply)...)
		ids = append(ids, forwardUserIDs(*msg, viewerID)...)
		if id := d.contactCardUserID(ctx, st, msg.MediaKind, msg.MediaID); id != 0 {
			ids = append(ids, id)
		}
	}
	return ids
}

func (d *Dispatcher) basicGroupUpdatesFor(ctx context.Context, st *database.Store, viewerID int64, group *database.BasicGroup, members []database.BasicGroupMember, pts int, userIDs []int64, upds ...tg.UpdateClass) *tg.Updates {
	ids := make([]int64, 0, len(userIDs)+1)
	ids = append(ids, viewerID)
	ids = append(ids, userIDs...)
	return &tg.Updates{
		Updates: upds,
		Users:   d.usersTLByIDs(ctx, st, viewerID, ids),
		Chats:   []tg.ChatClass{basicGroupChatTL(group, viewerID, len(members), basicGroupMemberRole(members, viewerID))},
		Date:    int(time.Now().Unix()),
		Seq:     0,
	}
}

func (d *Dispatcher) pushBasicGroupUpdates(ctx context.Context, st *database.Store, group *database.BasicGroup, members []database.BasicGroupMember, ptsByUser map[int64]int, build func(viewerID int64, pts int) *tg.Updates) {
	for _, member := range members {
		pts, ok := ptsByUser[member.UserID]
		if !ok {
			continue
		}
		d.history.invalidate(member.UserID, group.ID)
		d.dialogs.invalidate(member.UserID)
		if !basicGroupMemberCan(group, members, member.UserID, database.BasicGroupBanViewMessages) {
			continue
		}
		d.pushToUserAsync(member.UserID, build(member.UserID, pts))
	}
}

func (d *Dispatcher) editBasicGroupMessage(ctx context.Context, st *database.Store, viewerID int64, group *database.BasicGroup, members []database.BasicGroupMember, req *tg.MessagesEditMessageRequest, text string, setText bool, now int) (layerx.Out, error) {
	required := database.BasicGroupBanViewMessages | database.BasicGroupBanSendMessages
	if req.Media != nil {
		required |= database.BasicGroupBanSendMedia
	}
	if !basicGroupMemberCan(group, members, viewerID, required) {
		return nil, authErr(403, "CHAT_WRITE_FORBIDDEN")
	}
	existing, err := st.GetVisibleMessage(ctx, viewerID, int64(req.ID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, authErr(400, "MESSAGE_ID_INVALID")
	}
	if err != nil {
		return nil, err
	}
	if existing.ToID != group.ID || existing.ServiceAction != 0 {
		return nil, authErr(400, "MESSAGE_ID_INVALID")
	}
	if existing.FromID != viewerID {
		return nil, authErr(403, "MESSAGE_AUTHOR_REQUIRED")
	}
	entities, err := encodeMessageEntities(req.Entities)
	if err != nil {
		return nil, authErr(400, "BAD_REQUEST")
	}
	flags, err := d.editMediaFlags(ctx, st, viewerID, req, setText, group.NoForwards, existing.MediaFlags)
	if err != nil {
		return nil, err
	}
	msg, ptsByUser, err := st.EditBasicGroupMessage(ctx, int64(req.ID), viewerID, group.ID, text, setText, entities, now, flags)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, authErr(400, "MESSAGE_ID_INVALID")
	}
	if errors.Is(err, database.ErrMessageNotOwned) {
		return nil, authErr(403, "MESSAGE_AUTHOR_REQUIRED")
	}
	if err != nil {
		return nil, err
	}
	result := d.basicGroupUpdatesFor(ctx, st, viewerID, group, members, ptsByUser[viewerID],
		d.basicGroupMessageUserIDs(ctx, st, viewerID, msg),
		&tg.UpdateEditMessage{Message: d.messageTL(ctx, st, msg, viewerID), Pts: ptsByUser[viewerID], PtsCount: 0})
	for _, member := range members {
		pts, ok := ptsByUser[member.UserID]
		if !ok {
			continue
		}
		if !basicGroupMemberCan(group, members, member.UserID, database.BasicGroupBanViewMessages) || msg.ID < member.AvailableMinID {
			continue
		}
		d.history.invalidate(member.UserID, group.ID)
		d.dialogs.invalidate(member.UserID)
		d.pushToUserAsync(member.UserID, d.basicGroupUpdatesFor(ctx, st, member.UserID, group, members, pts,
			d.basicGroupMessageUserIDs(ctx, st, member.UserID, msg),
			&tg.UpdateEditMessage{Message: d.messageTL(ctx, st, msg, member.UserID), Pts: pts, PtsCount: 0}))
	}
	return result, nil
}

func (d *Dispatcher) pinBasicGroupMessage(ctx context.Context, st *database.Store, viewerID int64, group *database.BasicGroup, members []database.BasicGroupMember, req *tg.MessagesUpdatePinnedMessageRequest) (layerx.Out, error) {
	if !basicGroupMemberCan(group, members, viewerID, database.BasicGroupBanPinMessages) {
		return nil, authErr(403, "CHAT_ADMIN_REQUIRED")
	}
	msgID := int64(req.ID)
	if msgID <= 0 {
		return nil, authErr(400, "MESSAGE_ID_INVALID")
	}
	msg, err := st.GetVisibleMessage(ctx, viewerID, msgID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, authErr(400, "MESSAGE_ID_INVALID")
	}
	if err != nil {
		return nil, err
	}
	if msg.ToID != group.ID || msg.ServiceAction != 0 {
		return nil, authErr(400, "MESSAGE_ID_INVALID")
	}
	ownerPinned := d.isPinned(ctx, st, group.ID, group.ID, msgID)
	if req.Unpin {
		if !ownerPinned {
			return d.emptyBasicGroupPinUpdates(ctx, st, viewerID, group, members), nil
		}
		if _, err := st.UnpinMessage(ctx, group.ID, group.ID, msgID); err != nil {
			return nil, err
		}
		d.pins.invalidate(group.ID, group.ID)
		now := int(time.Now().Unix())
		ptsByUser, err := st.RecordBasicGroupPinnedUpdates(ctx, group.ID, []int64{msgID}, false, now)
		if err != nil {
			return nil, err
		}
		pinUpd := func(pts int) tg.UpdateClass {
			u := &tg.UpdatePinnedMessages{
				Peer:     &tg.PeerChat{ChatID: -group.ID},
				Messages: []int{int(msgID)},
				Pts:      pts,
				PtsCount: 1,
			}
			u.SetPinned(false)
			return u
		}
		ownerPts := ptsByUser[viewerID]
		result := d.basicGroupUpdatesFor(ctx, st, viewerID, group, members, ownerPts, nil, pinUpd(ownerPts))
		d.pushBasicGroupUpdates(ctx, st, group, members, ptsByUser, func(uid int64, pts int) *tg.Updates {
			return d.basicGroupUpdatesFor(ctx, st, uid, group, members, pts, nil, pinUpd(pts))
		})
		return result, nil
	}
	if ownerPinned {
		return d.emptyBasicGroupPinUpdates(ctx, st, viewerID, group, members), nil
	}
	if err := st.PinMessage(ctx, group.ID, group.ID, msgID); err != nil {
		return nil, err
	}
	d.pins.invalidate(group.ID, group.ID)
	svc, ptsByUser, err := st.AddBasicGroupServiceMessage(ctx, viewerID, group.ID, pinActionPinMsg, int(msgID), int(time.Now().Unix()))
	if err != nil {
		return nil, err
	}
	pinUpd := func(pinned bool) tg.UpdateClass {
		u := &tg.UpdatePinnedMessages{Peer: &tg.PeerChat{ChatID: -group.ID}, Messages: []int{int(msgID)}}
		u.SetPinned(pinned)
		return u
	}
	result := d.basicGroupUpdatesFor(ctx, st, viewerID, group, members, ptsByUser[viewerID],
		d.basicGroupMessageUserIDs(ctx, st, viewerID, svc),
		&tg.UpdateNewMessage{Message: d.messageTL(ctx, st, svc, viewerID), Pts: ptsByUser[viewerID], PtsCount: 1},
		pinUpd(true))
	d.pushBasicGroupUpdates(ctx, st, group, members, ptsByUser, func(uid int64, pts int) *tg.Updates {
		return d.basicGroupUpdatesFor(ctx, st, uid, group, members, pts,
			d.basicGroupMessageUserIDs(ctx, st, uid, svc),
			&tg.UpdateNewMessage{Message: d.messageTL(ctx, st, svc, uid), Pts: pts, PtsCount: 1},
			pinUpd(true))
	})
	return result, nil
}

func (d *Dispatcher) emptyBasicGroupPinUpdates(ctx context.Context, st *database.Store, viewerID int64, group *database.BasicGroup, members []database.BasicGroupMember) *tg.Updates {
	pts, _, _, _ := st.GetUserState(ctx, viewerID)
	return d.basicGroupUpdatesFor(ctx, st, viewerID, group, members, pts, nil,
		&tg.UpdatePinnedMessages{Peer: &tg.PeerChat{ChatID: -group.ID}, Messages: []int{}})
}

func (d *Dispatcher) readBasicGroupHistory(ctx context.Context, st *database.Store, viewerID int64, group *database.BasicGroup, members []database.BasicGroupMember, req *tg.MessagesReadHistoryRequest) (layerx.Out, error) {
	topID, err := st.MaxVisibleMessageID(ctx, viewerID, group.ID)
	if err != nil {
		return nil, err
	}
	maxID := int64(req.MaxID)
	if maxID == 0 || maxID > topID {
		maxID = topID
	}
	if maxID <= 0 {
		pts, _, _, _ := st.GetUserState(ctx, viewerID)
		return &tg.MessagesAffectedMessages{Pts: pts, PtsCount: 0}, nil
	}
	now := int(time.Now().Unix())
	ownerPts, ptsByUser, outboxByUser, err := st.MarkBasicGroupRead(ctx, viewerID, group.ID, maxID, now)
	if err != nil {
		return nil, err
	}
	inbox := func(uid int64, pts int) *tg.Updates {
		return d.basicGroupUpdatesFor(ctx, st, uid, group, members, pts, nil,
			&tg.UpdateReadHistoryInbox{Peer: &tg.PeerChat{ChatID: -group.ID}, MaxID: int(maxID), Pts: pts, PtsCount: 1})
	}
	d.pushToUserAsync(viewerID, inbox(viewerID, ownerPts))
	for _, member := range members {
		if member.UserID == viewerID {
			continue
		}
		pts, ok := ptsByUser[member.UserID]
		if !ok {
			continue
		}
		readMax, ok := outboxByUser[member.UserID]
		if !ok || readMax <= 0 {
			continue
		}
		d.history.invalidate(member.UserID, group.ID)
		d.dialogs.invalidate(member.UserID)
		d.pushToUserAsync(member.UserID, d.basicGroupUpdatesFor(ctx, st, member.UserID, group, members, pts, nil,
			&tg.UpdateReadHistoryOutbox{Peer: &tg.PeerChat{ChatID: -group.ID}, MaxID: int(readMax), Pts: pts, PtsCount: 1}))
	}
	d.history.invalidate(viewerID, group.ID)
	d.dialogs.invalidate(viewerID)
	return &tg.MessagesAffectedMessages{Pts: ownerPts, PtsCount: 1}, nil
}

// deleteBasicGroupMessages deletes basic-group messages in ids. It returns the
// affected result, the deleted ids and every requested id that belongs to a
// basic group message (deleted or rejected), so callers never route group
// messages through the private delete path.
func (d *Dispatcher) deleteBasicGroupMessages(ctx context.Context, st *database.Store, viewerID int64, ids []int64, now int) (*tg.MessagesAffectedMessages, []int64, []int64, error) {
	res, err := st.DeleteBasicGroupMessages(ctx, viewerID, ids, now)
	if err != nil {
		return nil, nil, nil, err
	}
	if len(res.Deleted) == 0 {
		pts, _, _, _ := st.GetUserState(ctx, viewerID)
		return &tg.MessagesAffectedMessages{Pts: pts, PtsCount: 0}, nil, res.GroupMessageIDs, nil
	}
	// Deletions may span several groups. Each member receives one update that
	// carries only the ids from the groups they belong to and that the store
	// counted in their pts, so pts and PtsCount stay consistent.
	type userDelete struct {
		ids    []int
		chats  map[int64]tg.ChatClass
		groups map[int64]bool
	}
	pushes := make(map[int64]*userDelete)
	for groupID, groupDeleted := range res.DeletedByGroup {
		group, members, err := st.GetBasicGroup(ctx, viewerID, groupID)
		if err != nil {
			continue
		}
		for _, member := range members {
			if _, ok := res.Pts[member.UserID]; !ok {
				continue
			}
			var p *userDelete
			added := false
			for _, id := range groupDeleted {
				if id < member.AvailableMinID {
					continue
				}
				if p == nil {
					p = pushes[member.UserID]
					if p == nil {
						p = &userDelete{chats: map[int64]tg.ChatClass{}, groups: map[int64]bool{}}
						pushes[member.UserID] = p
					}
				}
				p.ids = append(p.ids, int(id))
				p.groups[groupID] = true
				added = true
			}
			if added {
				if _, ok := p.chats[groupID]; !ok {
					p.chats[groupID] = basicGroupChatTL(group, member.UserID, len(members), member.Role)
				}
			}
		}
	}
	for uid, p := range pushes {
		if len(p.ids) == 0 {
			continue
		}
		pts, ok := res.Pts[uid]
		if !ok {
			continue
		}
		chats := make([]tg.ChatClass, 0, len(p.chats))
		for _, chat := range p.chats {
			chats = append(chats, chat)
		}
		d.dialogs.invalidate(uid)
		for groupID := range p.groups {
			d.history.invalidate(uid, groupID)
		}
		d.pushToUserAsync(uid, &tg.Updates{
			Updates: []tg.UpdateClass{
				&tg.UpdateDeleteMessages{Messages: p.ids, Pts: pts, PtsCount: len(p.ids)},
			},
			Users: []tg.UserClass{},
			Chats: chats,
			Date:  now,
			Seq:   0,
		})
	}
	deletedIDs := make([]int, 0, len(res.Deleted))
	for _, id := range res.Deleted {
		deletedIDs = append(deletedIDs, int(id))
	}
	pts := res.Pts[viewerID]
	return &tg.MessagesAffectedMessages{Pts: pts, PtsCount: len(deletedIDs)}, res.Deleted, res.GroupMessageIDs, nil
}

func (d *Dispatcher) searchBasicGroupMessages(ctx context.Context, st *database.Store, viewerID int64, group *database.BasicGroup, req *tg.MessagesSearchRequest, pinnedOnly, chatPhotos bool) (layerx.Out, error) {
	limit := int(req.Limit)
	if limit <= 0 || limit > maxPageSize {
		limit = defaultPageSize
	}
	addOffset := int(req.AddOffset)
	if addOffset < 0 {
		addOffset = 0
	}
	total, msgs, err := st.SearchBasicGroupMessages(ctx, viewerID, group.ID, req.Q, pinnedOnly, chatPhotos,
		int64(req.OffsetID), int64(req.MaxID), int64(req.MinID), addOffset, limit)
	if err != nil {
		return nil, err
	}
	messages := make([]tg.MessageClass, 0, len(msgs))
	for i := range msgs {
		messages = append(messages, d.messageTL(ctx, st, &msgs[i], viewerID))
	}
	msgPtrs := make([]*database.Message, len(msgs))
	for i := range msgs {
		msgPtrs[i] = &msgs[i]
	}
	ids := append([]int64{viewerID}, d.basicGroupMessageUserIDs(ctx, st, viewerID, msgPtrs...)...)
	users := d.usersTLByIDs(ctx, st, viewerID, ids)
	users = d.appendReplyUsers(ctx, st, users, viewerID, collectReplyInfos(msgs)...)
	users = d.appendForwardUsers(ctx, st, users, viewerID, msgs...)
	users = d.appendContactUsers(ctx, st, users, viewerID, msgs...)
	chats := []tg.ChatClass{basicGroupChatTL(group, viewerID, group.MemberCount, group.ViewerRole)}
	if len(messages) < total {
		return &tg.MessagesMessagesSlice{Count: total, Messages: messages, Chats: chats, Users: users}, nil
	}
	return &tg.MessagesMessages{Messages: messages, Chats: chats, Users: users}, nil
}

func (d *Dispatcher) setBasicGroupTyping(ctx context.Context, st *database.Store, viewerID int64, group *database.BasicGroup, members []database.BasicGroupMember, action tg.SendMessageActionClass) {
	if !basicGroupMemberCan(group, members, viewerID, database.BasicGroupBanViewMessages|database.BasicGroupBanSendMessages) {
		return
	}
	if action == nil {
		action = &tg.SendMessageTypingAction{}
	}
	for _, member := range members {
		if member.UserID == viewerID {
			continue
		}
		d.pushToUserAsync(member.UserID, d.basicGroupUpdatesFor(ctx, st, member.UserID, group, members, 0, []int64{viewerID},
			&tg.UpdateChatUserTyping{ChatID: -group.ID, FromID: &tg.PeerUser{UserID: viewerID}, Action: action}))
	}
}
