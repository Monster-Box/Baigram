package rpc

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

const (
	maxBasicGroupMembers    = 200
	maxBasicGroupTitleUTF16 = 128
	maxBasicGroupAboutRunes = 255
)

func registerBasicGroupHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymMessagesCreateChat, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesCreateChatRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		actorID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		title := strings.TrimSpace(req.Title)
		if title == "" {
			return nil, authErr(400, "CHAT_TITLE_EMPTY")
		}
		if len(utf16.Encode([]rune(title))) > maxBasicGroupTitleUTF16 {
			return nil, authErr(400, "TITLE_INVALID")
		}
		if len(req.Users) >= maxBasicGroupMembers {
			return nil, authErr(400, "USERS_TOO_MUCH")
		}
		userIDs := make([]int64, 0, len(req.Users))
		for _, input := range req.Users {
			u, err := resolveUserRef(ctx, st, input, actorID)
			if err != nil {
				return nil, err
			}
			userIDs = append(userIDs, u.ID)
		}
		group, err := st.CreateBasicGroup(ctx, actorID, title, userIDs)
		if err != nil {
			return nil, err
		}
		_, members, err := st.GetBasicGroup(ctx, actorID, group.ID)
		if err != nil {
			return nil, err
		}
		chat, participants, users, err := d.basicGroupEntities(ctx, st, actorID, group, members)
		if err != nil {
			return nil, err
		}
		last, err := st.LastVisibleBasicGroupMessage(ctx, actorID, group.ID)
		if err != nil {
			return nil, err
		}
		pts, _, _, err := st.GetUserState(ctx, actorID)
		if err != nil {
			return nil, err
		}
		updates := &tg.Updates{Updates: []tg.UpdateClass{
			&tg.UpdateNewMessage{Message: d.messageTL(ctx, st, last, actorID), Pts: pts, PtsCount: 1},
			&tg.UpdateChatParticipants{Participants: participants},
		}, Users: users, Chats: []tg.ChatClass{chat}, Date: int(time.Now().Unix()), Seq: 0}
		// The RPC result may not refresh every desktop list immediately. Mirror it
		// to all creator sessions, then deliver the create service message and
		// participant snapshot to every invited member with that member's exact pts.
		d.dialogs.invalidate(actorID)
		d.pushToUserAsync(actorID, updates)
		memberIDs := basicGroupMemberIDs(members)
		memberRows := d.userRowsByIDs(ctx, st, memberIDs)
		for _, member := range members {
			if member.UserID == actorID {
				continue
			}
			memberUsers := d.usersTLForRows(ctx, st, member.UserID, memberRows, memberIDs)
			memberPts, ok := group.MemberPts[member.UserID]
			if !ok {
				continue
			}
			memberUpdates := &tg.Updates{
				Updates: []tg.UpdateClass{
					&tg.UpdateNewMessage{Message: d.messageTL(ctx, st, last, member.UserID), Pts: memberPts, PtsCount: 1},
					&tg.UpdateChatParticipants{Participants: participants},
				},
				Users: memberUsers, Chats: []tg.ChatClass{basicGroupChatTL(group, member.UserID, len(members))},
				Date: last.Date, Seq: 0,
			}
			d.dialogs.invalidate(member.UserID)
			d.pushToUserAsync(member.UserID, memberUpdates)
		}
		return &tg.MessagesInvitedUsers{Updates: updates, MissingInvitees: []tg.MissingInvitee{}}, nil
	}); err != nil {
		d.log.Warn("rpc: register createChat", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesAddChatUser, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesAddChatUserRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		actorID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		target, err := resolveUserRef(ctx, st, req.UserID, actorID)
		if err != nil {
			return nil, err
		}
		chatID, ok := basicGroupLocalID(req.ChatID)
		if !ok {
			return nil, authErr(400, "CHAT_ID_INVALID")
		}
		service, ptsByUser, shared, err := st.AddBasicGroupMember(ctx, actorID, chatID, target.ID, req.FwdLimit)
		if err != nil {
			return nil, basicGroupError(err)
		}
		group, members, err := st.GetBasicGroup(ctx, actorID, chatID)
		if err != nil {
			return nil, basicGroupError(err)
		}
		participants := basicGroupParticipants(group, members)
		actorUserIDs := append([]int64{target.ID}, d.basicGroupMessageUserIDs(ctx, st, actorID, service)...)
		updates, err := d.basicGroupRefreshUpdates(ctx, st, actorID, group, members, actorUserIDs,
			&tg.UpdateNewMessage{Message: d.messageTL(ctx, st, service, actorID), Pts: ptsByUser[actorID], PtsCount: 1},
			&tg.UpdateChatParticipants{Participants: participants})
		if err != nil {
			return nil, err
		}
		d.history.invalidate(actorID, chatID)
		d.dialogs.invalidate(actorID)
		for _, member := range members {
			if member.UserID == actorID {
				continue
			}
			pts, ok := ptsByUser[member.UserID]
			if !ok {
				continue
			}
			updatesList := []tg.UpdateClass{
				&tg.UpdateNewMessage{Message: d.messageTL(ctx, st, service, member.UserID), Pts: pts, PtsCount: 1},
				&tg.UpdateChatParticipants{Participants: participants},
			}
			var sharedUsers []tg.UserClass
			if member.UserID == target.ID && len(shared) > 0 {
				sharedUpdates, users, serr := d.basicGroupSharedUpdates(ctx, st, member.UserID, shared)
				if serr != nil {
					continue
				}
				updatesList = append(sharedUpdates, updatesList...)
				sharedUsers = users
			}
			memberUserIDs := append([]int64{target.ID}, d.basicGroupMessageUserIDs(ctx, st, member.UserID, service)...)
			if member.UserID == target.ID {
				memberUserIDs = basicGroupMemberIDs(members)
			}
			memberUpdates, err := d.basicGroupRefreshUpdates(ctx, st, member.UserID, group, members, memberUserIDs, updatesList...)
			if err != nil {
				continue
			}
			if len(sharedUsers) > 0 {
				memberUpdates.Users = dedupeUsers(append(sharedUsers, memberUpdates.Users...))
			}
			d.history.invalidate(member.UserID, chatID)
			d.dialogs.invalidate(member.UserID)
			d.pushToUserAsync(member.UserID, memberUpdates)
		}
		return &tg.MessagesInvitedUsers{Updates: updates, MissingInvitees: []tg.MissingInvitee{}}, nil
	}); err != nil {
		d.log.Warn("rpc: register addChatUser", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesEditChatTitle, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesEditChatTitleRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		actorID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		chatID, ok := basicGroupLocalID(req.ChatID)
		if !ok {
			return nil, authErr(400, "CHAT_ID_INVALID")
		}
		title := strings.TrimSpace(req.Title)
		if title == "" {
			return nil, authErr(400, "CHAT_TITLE_EMPTY")
		}
		if len(utf16.Encode([]rune(title))) > maxBasicGroupTitleUTF16 {
			return nil, authErr(400, "TITLE_INVALID")
		}
		service, memberPts, err := st.EditBasicGroupTitle(ctx, actorID, chatID, title)
		if err != nil {
			return nil, basicGroupError(err)
		}
		group, members, err := st.GetBasicGroup(ctx, actorID, chatID)
		if err != nil {
			return nil, basicGroupError(err)
		}
		memberIDs := basicGroupMemberIDs(members)
		memberRows := d.userRowsByIDs(ctx, st, memberIDs)
		chat := basicGroupChatTL(group, actorID, len(members), basicGroupMemberRole(members, actorID))
		users := d.usersTLForRows(ctx, st, actorID, memberRows, memberIDs)
		updates := &tg.Updates{Updates: []tg.UpdateClass{
			&tg.UpdateNewMessage{Message: d.messageTL(ctx, st, service, actorID), Pts: memberPts[actorID], PtsCount: 1},
			&tg.UpdateChat{ChatID: chat.ID},
		}, Users: users, Chats: []tg.ChatClass{chat}, Date: service.Date, Seq: 0}
		for _, member := range members {
			// Members who joined after the title edit committed have no pts
			// row for this service message; skip instead of pushing pts=0.
			pts, ok := memberPts[member.UserID]
			if !ok {
				continue
			}
			memberChat := basicGroupChatTL(group, member.UserID, len(members), basicGroupMemberRole(members, member.UserID))
			memberUsers := d.usersTLForRows(ctx, st, member.UserID, memberRows, memberIDs)
			memberUpdates := &tg.Updates{Updates: []tg.UpdateClass{
				&tg.UpdateNewMessage{Message: d.messageTL(ctx, st, service, member.UserID), Pts: pts, PtsCount: 1},
				&tg.UpdateChat{ChatID: memberChat.ID},
			}, Users: memberUsers, Chats: []tg.ChatClass{memberChat}, Date: service.Date, Seq: 0}
			d.history.invalidate(member.UserID, chatID)
			d.dialogs.invalidate(member.UserID)
			d.pushToUserAsync(member.UserID, memberUpdates)
		}
		return updates, nil
	}); err != nil {
		d.log.Warn("rpc: register editChatTitle", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesEditChatAbout, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesEditChatAboutRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		actorID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		if utf8.RuneCountInString(req.About) > maxBasicGroupAboutRunes {
			return nil, authErr(400, tg.ErrChatAboutTooLong)
		}
		group, members, err := resolveBasicGroup(ctx, st, actorID, req.Peer)
		if err != nil {
			return nil, err
		}
		if group == nil {
			return nil, authErr(400, tg.ErrPeerIDInvalid)
		}
		if err := st.EditBasicGroupAbout(ctx, actorID, group.ID, req.About); err != nil {
			if errors.Is(err, database.ErrBasicGroupNotModified) {
				return nil, authErr(400, tg.ErrChatAboutNotModified)
			}
			return nil, basicGroupError(err)
		}
		updated, err := st.GetBasicGroupViewer(ctx, actorID, group.ID)
		if err != nil {
			return nil, basicGroupError(err)
		}
		chatID := -updated.ID
		for _, member := range members {
			upd := d.basicGroupUpdatesFor(ctx, st, member.UserID, updated, members, 0, nil, &tg.UpdateChat{ChatID: chatID})
			d.history.invalidate(member.UserID, updated.ID)
			d.dialogs.invalidate(member.UserID)
			d.pushToUserAsync(member.UserID, upd)
		}
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register editChatAbout", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesEditChatPhoto, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesEditChatPhotoRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		actorID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		chatID, ok := basicGroupLocalID(req.ChatID)
		if !ok {
			return nil, authErr(400, "CHAT_ID_INVALID")
		}
		group, members, err := st.GetBasicGroup(ctx, actorID, chatID)
		if err != nil {
			return nil, basicGroupError(err)
		}
		if !basicGroupMemberCan(group, members, actorID, database.BasicGroupBanChangeInfo) {
			return nil, authErr(403, "CHAT_WRITE_FORBIDDEN")
		}
		photoID, err := d.basicGroupPhotoID(ctx, st, actorID, group, req.Photo)
		if err != nil {
			return nil, err
		}
		service, pts, err := st.EditBasicGroupPhoto(ctx, actorID, chatID, photoID)
		if err != nil {
			return nil, basicGroupError(err)
		}
		group, members, err = st.GetBasicGroup(ctx, actorID, chatID)
		if err != nil {
			return nil, basicGroupError(err)
		}
		build := func(uid int64, memberPts int) *tg.Updates {
			return d.basicGroupUpdatesFor(ctx, st, uid, group, members, memberPts,
				d.basicGroupMessageUserIDs(ctx, st, uid, service),
				&tg.UpdateNewMessage{Message: d.messageTL(ctx, st, service, uid), Pts: memberPts, PtsCount: 1},
				&tg.UpdateChat{ChatID: -chatID})
		}
		d.pushBasicGroupUpdates(ctx, st, group, members, pts, build)
		return build(actorID, pts[actorID]), nil
	}); err != nil {
		d.log.Warn("rpc: register editChatPhoto", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesDeleteChat, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesDeleteChatRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		actorID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		chatID, ok := basicGroupLocalID(req.ChatID)
		if !ok {
			return nil, authErr(400, "CHAT_ID_INVALID")
		}
		_, members, err := st.GetBasicGroup(ctx, actorID, chatID)
		if err != nil {
			return nil, basicGroupError(err)
		}
		if err := st.DeleteBasicGroup(ctx, actorID, chatID); err != nil {
			return nil, basicGroupError(err)
		}
		d.pins.invalidate(chatID, chatID)
		for _, member := range members {
			d.history.invalidate(member.UserID, chatID)
			d.dialogs.invalidate(member.UserID)
		}
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register deleteChat", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesDeleteChatUser, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesDeleteChatUserRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		actorID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		target, err := resolveUserRef(ctx, st, req.UserID, actorID)
		if err != nil {
			return nil, err
		}
		chatID, ok := basicGroupLocalID(req.ChatID)
		if !ok {
			return nil, authErr(400, "CHAT_ID_INVALID")
		}
		_, members, err := st.GetBasicGroup(ctx, actorID, chatID)
		if err != nil {
			return nil, basicGroupError(err)
		}
		service, ptsByUser, err := st.RemoveBasicGroupMember(ctx, actorID, chatID, target.ID)
		if err != nil {
			return nil, basicGroupError(err)
		}
		if service == nil {
			// The owner left as the last member: the group and its history were
			// deleted, so drop every former member's cached state.
			d.pins.invalidate(chatID, chatID)
			for _, member := range members {
				d.history.invalidate(member.UserID, chatID)
				d.dialogs.invalidate(member.UserID)
			}
		}
		now := int(time.Now().Unix())
		updates := []tg.UpdateClass{&tg.UpdateChatParticipantDelete{ChatID: -chatID, UserID: target.ID}}
		if service != nil {
			if pts, ok := ptsByUser[actorID]; ok {
				updates = append(updates, &tg.UpdateNewMessage{Message: d.messageTL(ctx, st, service, actorID), Pts: pts, PtsCount: 1})
			}
			var group *database.BasicGroup
			var members []database.BasicGroupMember
			for uid := range ptsByUser {
				if uid == target.ID {
					continue
				}
				group, members, err = st.GetBasicGroup(ctx, uid, chatID)
				if err == nil {
					break
				}
			}
			if err == nil {
				if kickedPts, ok := ptsByUser[target.ID]; ok {
					kickedUsers := d.basicGroupUsersTL(ctx, st, target.ID, members)
					hasActor := false
					for _, u := range kickedUsers {
						if user, ok := u.(*tg.User); ok && user.ID == actorID {
							hasActor = true
							break
						}
					}
					if !hasActor {
						if from, uerr := st.GetUserByID(ctx, actorID); uerr == nil {
							kickedUsers = append(kickedUsers, d.userTLFor(ctx, st, from, target.ID))
						}
					}
					kickedChat := basicGroupChatTL(group, target.ID, len(members)+1, "")
					kickedChat.SetLeft(true)
					kickedUpdates := &tg.Updates{
						Updates: []tg.UpdateClass{
							&tg.UpdateNewMessage{Message: d.messageTL(ctx, st, service, target.ID), Pts: kickedPts, PtsCount: 1},
							&tg.UpdateChatParticipantDelete{ChatID: -chatID, UserID: target.ID},
							&tg.UpdateChat{ChatID: -chatID},
						},
						Users: kickedUsers,
						Chats: []tg.ChatClass{kickedChat},
						Date:  service.Date, Seq: 0,
					}
					d.history.invalidate(target.ID, chatID)
					d.dialogs.invalidate(target.ID)
					d.pushToUserAsync(target.ID, kickedUpdates)
				}
				for uid, pts := range ptsByUser {
					if uid == actorID || uid == target.ID {
						continue
					}
					memberUserIDs := append([]int64{target.ID}, d.basicGroupMessageUserIDs(ctx, st, uid, service)...)
					memberUpdates, err := d.basicGroupRefreshUpdates(ctx, st, uid, group, members, memberUserIDs,
						&tg.UpdateNewMessage{Message: d.messageTL(ctx, st, service, uid), Pts: pts, PtsCount: 1},
						&tg.UpdateChatParticipantDelete{ChatID: -chatID, UserID: target.ID})
					if err != nil {
						continue
					}
					d.history.invalidate(uid, chatID)
					d.dialogs.invalidate(uid)
					d.pushToUserAsync(uid, memberUpdates)
				}
			}
		}
		d.history.invalidate(actorID, chatID)
		d.dialogs.invalidate(actorID)
		return &tg.Updates{Updates: updates, Users: []tg.UserClass{}, Chats: []tg.ChatClass{}, Date: now, Seq: 0}, nil
	}); err != nil {
		d.log.Warn("rpc: register deleteChatUser", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesGetFullChat, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesGetFullChatRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		actorID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		chatID, ok := basicGroupLocalID(req.ChatID)
		if !ok {
			return nil, authErr(400, "CHAT_ID_INVALID")
		}
		group, members, err := st.GetBasicGroup(ctx, actorID, chatID)
		if err != nil {
			return nil, basicGroupError(err)
		}
		if !basicGroupMemberCan(group, members, actorID, database.BasicGroupBanViewMessages) {
			return nil, authErr(400, "PEER_ID_INVALID")
		}
		chat, participants, users, err := d.basicGroupEntities(ctx, st, actorID, group, members)
		if err != nil {
			return nil, err
		}
		full := &tg.ChatFull{ID: -group.ID, About: group.About, Participants: participants, NotifySettings: tg.PeerNotifySettings{}}
		if group.TTLPeriod > 0 {
			full.SetTTLPeriod(group.TTLPeriod)
		}
		if group.ActiveCallID != 0 {
			full.SetCall(&tg.InputGroupCall{ID: group.ActiveCallID, AccessHash: group.ActiveCallAccessHash})
		}
		if group.PhotoID != 0 {
			p, err := d.photos.get(ctx, st, group.PhotoID)
			if err == nil {
				full.SetChatPhoto(photoTL(p))
			} else if !errors.Is(err, sql.ErrNoRows) {
				return nil, err
			}
		}
		if basicGroupMemberCan(group, members, actorID, database.BasicGroupBanInviteUsers) {
			invite, err := st.GetBasicGroupDefaultInvite(ctx, chatID)
			if err != nil {
				return nil, err
			}
			if invite != nil {
				full.SetExportedInvite(inviteTL(*invite))
			}
		}
		if group.ViewerRole == "owner" || group.ViewerRole == "admin" {
			count, recent, err := st.PendingBasicGroupJoinRequests(ctx, chatID)
			if err != nil {
				return nil, err
			}
			if count > 0 {
				full.SetRequestsPending(count)
				full.SetRecentRequesters(recent)
				users = d.appendUserIDs(ctx, st, users, actorID, recent)
			}
		}
		return &tg.MessagesChatFull{FullChat: full, Chats: []tg.ChatClass{chat}, Users: users}, nil
	}); err != nil {
		d.log.Warn("rpc: register getFullChat", "err", err)
	}

	registerBasicGroupAccessHandlers(d)
}

func (d *Dispatcher) basicGroupPhotoID(ctx context.Context, st *database.Store, actorID int64, group *database.BasicGroup, in tg.InputChatPhotoClass) (int64, error) {
	var p *database.Photo
	switch photo := in.(type) {
	case *tg.InputChatPhotoEmpty:
		return 0, nil
	case *tg.InputChatUploadedPhoto:
		file, ok := photo.GetFile()
		if !ok || file == nil {
			return 0, authErr(400, "PHOTO_INVALID")
		}
		fileID, parts, err := inputFileRef(file)
		if err != nil {
			return 0, err
		}
		p, err = d.createAvatarPhotoFromUpload(ctx, st, actorID, group.ID, fileID, parts, groupPhotoKind)
		if err != nil {
			return 0, err
		}
	case *tg.InputChatPhoto:
		source, err := lookupPhotoReference(ctx, st, photo.ID)
		if err != nil {
			return 0, err
		}
		if source.OwnerID == group.ID || source.ID == group.PhotoID {
			return source.ID, nil
		}
		allowed, err := d.canReusePhoto(ctx, st, actorID, source)
		if err != nil {
			return 0, err
		}
		if !allowed {
			return 0, authErr(400, "PHOTO_INVALID")
		}
		// Give the group its own copy so deleting a personal photo leaves the group avatar intact.
		ms, err := d.mediaStore()
		if err != nil {
			return 0, err
		}
		size := groupAvatarSize(source, true)
		if size.Size <= 0 || size.Size > maxPhotoBytes {
			return 0, authErr(400, "PHOTO_INVALID")
		}
		data, ok := ms.ReadPhoto(source.ID, size.Type, 0, size.Size)
		if !ok || len(data) != size.Size {
			return 0, authErr(400, "PHOTO_INVALID")
		}
		p, err = d.storeAvatarPhoto(ctx, st, ms, group.ID, data)
		if err != nil {
			return 0, err
		}
	default:
		return 0, authErr(400, "PHOTO_INVALID")
	}
	return p.ID, nil
}

// Existing groups may reference a message photo (m/x) instead of avatar renditions (a/c).
func groupAvatarSize(p *database.Photo, big bool) *tg.PhotoSize {
	preferred := "a"
	fallback := "m"
	if big {
		preferred, fallback = "c", "x"
	}
	result := &tg.PhotoSize{Type: preferred, Size: int(p.Size)}
	for _, rendition := range photoTL(p).Sizes {
		size, ok := rendition.(*tg.PhotoSize)
		if ok && size.Type == preferred {
			return size
		}
		if ok && size.Type == fallback {
			result = size
		}
	}
	return result
}

func (d *Dispatcher) basicGroupEntities(ctx context.Context, st *database.Store, viewerID int64, group *database.BasicGroup, members []database.BasicGroupMember) (*tg.Chat, *tg.ChatParticipants, []tg.UserClass, error) {
	participants := make([]tg.ChatParticipantClass, 0, len(members))
	for _, member := range members {
		participants = append(participants, basicGroupParticipantTL(member))
	}
	users := d.basicGroupUsersTL(ctx, st, viewerID, members)
	wireID := -group.ID
	chat := basicGroupChatTL(group, viewerID, len(members), basicGroupMemberRole(members, viewerID))
	return chat, &tg.ChatParticipants{ChatID: wireID, Participants: participants, Version: group.Version}, users, nil
}

func basicGroupChatTL(group *database.BasicGroup, viewerID int64, memberCount int, viewerRole ...string) *tg.Chat {
	var photo tg.ChatPhotoClass = &tg.ChatPhotoEmpty{}
	if group.PhotoID != 0 {
		photo = &tg.ChatPhoto{PhotoID: group.PhotoID, DCID: photoDC}
	}
	chat := &tg.Chat{Creator: group.CreatorID == viewerID, ID: -group.ID, Title: group.Title, Photo: photo, ParticipantsCount: memberCount, Date: group.CreatedAt, Version: group.Version}
	chat.SetDefaultBannedRights(groupBannedRightsTL(group))
	if group.NoForwards {
		chat.SetNoforwards(true)
	}
	if group.ActiveCallID != 0 {
		chat.SetCallActive(true)
	}
	if group.CallNotEmpty {
		chat.SetCallNotEmpty(true)
	}
	role := group.ViewerRole
	if len(viewerRole) > 0 {
		role = viewerRole[0]
	}
	if group.CreatorID == viewerID || role == "admin" {
		chat.SetAdminRights(tg.ChatAdminRights{
			ChangeInfo: true, DeleteMessages: true, BanUsers: true, InviteUsers: true, PinMessages: true,
			AddAdmins: group.CreatorID == viewerID, Other: true, ManageCall: true, ManageRanks: true,
			PostStories: true, EditStories: true, DeleteStories: true,
		})
	}
	return chat
}

// The database stores the requested negative peer ID range. MTProto basic-group
// Chat.id and InputPeerChat.chat_id are positive, so translate only at the RPC edge.
func basicGroupLocalID(id int64) (int64, bool) {
	if id > 0 {
		if id < -database.BasicGroupIDStart || id >= 1000000000000 {
			return 0, false
		}
		id = -id
	}
	if id > database.BasicGroupIDStart || id <= -1000000000000 {
		return 0, false
	}
	return id, true
}

func basicGroupError(err error) error {
	switch {
	case errors.Is(err, database.ErrPhotoNotFound):
		return authErr(400, "PHOTO_INVALID")
	case errors.Is(err, database.ErrBasicGroupNotModified):
		return authErr(400, "CHAT_NOT_MODIFIED")
	case errors.Is(err, database.ErrBasicGroupNotFound):
		return authErr(400, "CHAT_ID_INVALID")
	case errors.Is(err, database.ErrBasicGroupNotMember):
		return authErr(403, "USER_NOT_PARTICIPANT")
	case errors.Is(err, database.ErrBasicGroupNotOwner):
		return authErr(403, "CHAT_ADMIN_REQUIRED")
	case errors.Is(err, database.ErrBasicGroupMemberExists):
		return authErr(400, "USER_ALREADY_PARTICIPANT")
	case errors.Is(err, database.ErrBasicGroupPermission):
		return authErr(403, "CHAT_WRITE_FORBIDDEN")
	case errors.Is(err, database.ErrBasicGroupInviteInvalid):
		return authErr(400, "INVITE_HASH_INVALID")
	case errors.Is(err, database.ErrBasicGroupInviteExpired):
		return authErr(406, "INVITE_HASH_EXPIRED")
	case errors.Is(err, database.ErrBasicGroupInviteLimit):
		return authErr(400, "USERS_TOO_MUCH")
	case errors.Is(err, database.ErrBasicGroupInviteRequestSent):
		return authErr(400, "INVITE_REQUEST_SENT")
	case errors.Is(err, database.ErrBasicGroupInvitePermanent):
		return authErr(400, "CHAT_INVITE_PERMANENT")
	case errors.Is(err, database.ErrBasicGroupInviteExpireInvalid):
		return authErr(400, "EXPIRE_DATE_INVALID")
	case errors.Is(err, database.ErrBasicGroupInviteUsageLimitInvalid):
		return authErr(400, "USAGE_LIMIT_INVALID")
	case errors.Is(err, database.ErrBasicGroupInviteTitleInvalid):
		return authErr(400, "TITLE_INVALID")
	case errors.Is(err, database.ErrBasicGroupJoinRequestMissing):
		return authErr(400, "HIDE_REQUESTER_MISSING")
	default:
		return err
	}
}

// basicGroupSharedUpdates builds NewMessage updates for pre-join messages
// shared with an invited member, plus the user entities for their authors.
func (d *Dispatcher) basicGroupSharedUpdates(ctx context.Context, st *database.Store, viewerID int64, shared []database.BasicGroupSharedUpdate) ([]tg.UpdateClass, []tg.UserClass, error) {
	ids := make([]int64, 0, len(shared))
	for _, s := range shared {
		ids = append(ids, s.MessageID)
	}
	msgs, err := st.GetVisibleMessages(ctx, viewerID, ids)
	if err != nil {
		return nil, nil, err
	}
	byID := make(map[int64]database.Message, len(msgs))
	for _, m := range msgs {
		byID[m.ID] = m
	}
	updates := make([]tg.UpdateClass, 0, len(shared))
	authorIDs := make(map[int64]bool)
	for _, s := range shared {
		m, ok := byID[s.MessageID]
		if !ok {
			continue
		}
		updates = append(updates, &tg.UpdateNewMessage{
			Message:  d.messageTL(ctx, st, &m, viewerID),
			Pts:      s.Pts,
			PtsCount: 1,
		})
		authorIDs[m.FromID] = true
	}
	users := make([]tg.UserClass, 0, len(authorIDs))
	for authorID := range authorIDs {
		if u, err := st.GetUserByID(ctx, authorID); err == nil && u != nil {
			users = append(users, d.userTLFor(ctx, st, u, viewerID))
		}
	}
	return updates, users, nil
}
