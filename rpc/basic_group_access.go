package rpc

import (
	"context"
	"errors"
	"strings"
	"time"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func registerBasicGroupAccessHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymMessagesExportChatInvite, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesExportChatInviteRequest)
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
		chatID, ok := basicGroupPeerID(req.Peer)
		if !ok {
			return nil, authErr(400, "PEER_ID_INVALID")
		}
		now := int(time.Now().Unix())
		expireDate, _ := req.GetExpireDate()
		usageLimit, _ := req.GetUsageLimit()
		title, _ := req.GetTitle()
		if expireDate != 0 && expireDate <= now {
			return nil, authErr(400, "EXPIRE_DATE_INVALID")
		}
		if usageLimit < 0 || usageLimit > 99999 {
			return nil, authErr(400, "USAGE_LIMIT_INVALID")
		}
		if utf8.RuneCountInString(title) > 128 {
			return nil, authErr(400, "TITLE_INVALID")
		}
		if req.LegacyRevokePermanent {
			if err := st.RevokeBasicGroupInvitesCreatedBy(ctx, actorID, chatID); err != nil {
				return nil, basicGroupError(err)
			}
		}
		var token string
		for attempt := 0; attempt < 3; attempt++ {
			token, err = database.NewBasicGroupInviteKey()
			if err != nil {
				return nil, err
			}
			err = st.CreateBasicGroupInvite(ctx, actorID, chatID, database.BasicGroupInvite{
				Key: token, CreatedAt: now, ExpireDate: expireDate, UsageLimit: usageLimit, Title: title, RequestNeeded: req.RequestNeeded,
			})
			if err == nil {
				break
			}
			if !strings.Contains(err.Error(), "Duplicate entry") {
				return nil, basicGroupError(err)
			}
		}
		if err != nil {
			return nil, basicGroupError(err)
		}
		invite := &tg.ChatInviteExported{Link: inviteLink(token), AdminID: actorID, Date: now, RequestNeeded: req.RequestNeeded}
		invite.Permanent = expireDate == 0 && usageLimit == 0
		invite.SetExpireDate(expireDate)
		invite.SetUsageLimit(usageLimit)
		invite.SetTitle(title)
		return invite, nil
	}); err != nil {
		d.log.Warn("rpc: register exportChatInvite", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesGetExportedChatInvites, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesGetExportedChatInvitesRequest)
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
		chatID, ok := basicGroupPeerID(req.Peer)
		if !ok {
			return nil, authErr(400, "PEER_ID_INVALID")
		}
		creatorID := int64(0)
		if input, isEmpty := req.AdminID.(*tg.InputUserEmpty); !isEmpty && input != nil {
			user, err := resolveUserRef(ctx, st, req.AdminID, actorID)
			if err != nil {
				return nil, err
			}
			creatorID = user.ID
		}
		offsetKey := inviteToken(req.OffsetLink)
		invites, err := st.ListBasicGroupInvites(ctx, actorID, chatID, creatorID, req.Revoked, req.OffsetDate, offsetKey, req.Limit)
		if err != nil {
			return nil, basicGroupError(err)
		}
		out := make([]tg.ExportedChatInviteClass, 0, len(invites))
		users := make([]tg.UserClass, 0, len(invites))
		seenUsers := make(map[int64]bool)
		for _, item := range invites {
			out = append(out, inviteTL(item))
			if seenUsers[item.CreatorID] {
				continue
			}
			seenUsers[item.CreatorID] = true
			user, err := st.GetUserByID(ctx, item.CreatorID)
			if err == nil {
				users = append(users, d.userTLFor(ctx, st, user, actorID))
			}
		}
		return &tg.MessagesExportedChatInvites{Count: len(out), Invites: out, Users: users}, nil
	}); err != nil {
		d.log.Warn("rpc: register getExportedChatInvites", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesGetChatInviteImporters, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesGetChatInviteImportersRequest)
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
		chatID, ok := basicGroupPeerID(req.Peer)
		if !ok {
			return nil, authErr(400, "PEER_ID_INVALID")
		}
		link := ""
		if req.Link != "" {
			link = inviteToken(req.Link)
			if link == "" {
				return nil, authErr(400, "INVITE_HASH_INVALID")
			}
		}
		if req.Q != "" && link != "" {
			return nil, authErr(400, "SEARCH_WITH_LINK_NOT_SUPPORTED")
		}
		if req.Requested {
			var offsetUserID int64
			if req.OffsetUser != nil {
				if u, err := resolveUserRef(ctx, st, req.OffsetUser, actorID); err == nil {
					offsetUserID = u.ID
				}
			}
			items, count, err := st.BasicGroupJoinRequests(ctx, actorID, chatID, link, req.Q, req.OffsetDate, offsetUserID, req.Limit)
			if err != nil {
				return nil, basicGroupError(err)
			}
			importers := make([]tg.ChatInviteImporter, 0, len(items))
			users := make([]tg.UserClass, 0, len(items))
			seen := make(map[int64]bool, len(items))
			for _, item := range items {
				importer := tg.ChatInviteImporter{Requested: true, UserID: item.UserID, Date: item.Date}
				importer.SetAbout(item.About)
				importers = append(importers, importer)
				if seen[item.UserID] {
					continue
				}
				seen[item.UserID] = true
				if u, err := st.GetUserByID(ctx, item.UserID); err == nil && u != nil {
					users = append(users, d.userTLFor(ctx, st, u, actorID))
				}
			}
			return &tg.MessagesChatInviteImporters{Count: count, Importers: importers, Users: users}, nil
		}
		var offsetUserID int64
		if req.OffsetUser != nil {
			if u, err := resolveUserRef(ctx, st, req.OffsetUser, actorID); err == nil {
				offsetUserID = u.ID
			}
		}
		items, count, err := st.BasicGroupInviteImporters(ctx, actorID, chatID, link, req.OffsetDate, offsetUserID, req.Q, req.Limit)
		if err != nil {
			return nil, basicGroupError(err)
		}
		importers := make([]tg.ChatInviteImporter, 0, len(items))
		users := make([]tg.UserClass, 0, len(items))
		seen := make(map[int64]bool, len(items))
		for _, item := range items {
			importers = append(importers, tg.ChatInviteImporter{UserID: item.UserID, Date: item.Date})
			if seen[item.UserID] {
				continue
			}
			seen[item.UserID] = true
			if u, err := st.GetUserByID(ctx, item.UserID); err == nil && u != nil {
				users = append(users, d.userTLFor(ctx, st, u, actorID))
			}
		}
		return &tg.MessagesChatInviteImporters{Count: count, Importers: importers, Users: users}, nil
	}); err != nil {
		d.log.Warn("rpc: register getChatInviteImporters", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesDeleteExportedChatInvite, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesDeleteExportedChatInviteRequest)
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
		chatID, ok := basicGroupPeerID(req.Peer)
		if !ok {
			return nil, authErr(400, "PEER_ID_INVALID")
		}
		token := inviteToken(req.Link)
		if token == "" {
			return nil, authErr(400, "INVITE_HASH_INVALID")
		}
		if err := st.RevokeBasicGroupInvite(ctx, actorID, chatID, token); err != nil {
			return nil, basicGroupError(err)
		}
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register deleteExportedChatInvite", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesEditExportedChatInvite, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesEditExportedChatInviteRequest)
		if !ok || req == nil {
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
		chatID, ok := basicGroupPeerID(req.Peer)
		if !ok {
			return nil, authErr(400, "PEER_ID_INVALID")
		}
		token := inviteToken(req.Link)
		if token == "" {
			return nil, authErr(400, "INVITE_HASH_INVALID")
		}
		now := int(time.Now().Unix())
		if req.Revoked {
			newKey, err := database.NewBasicGroupInviteKey()
			if err != nil {
				return nil, authErr(500, "INTERNAL")
			}
			revoked, replacement, err := st.RevokeBasicGroupInviteWithReplacement(ctx, actorID, chatID, token, newKey, now)
			if err != nil {
				return nil, basicGroupError(err)
			}
			if replacement != nil {
				return &tg.MessagesExportedChatInviteReplaced{
					Invite:    inviteTL(revoked),
					NewInvite: inviteTL(*replacement),
					Users:     d.basicGroupInviteUsers(ctx, st, actorID, revoked.CreatorID, replacement.CreatorID),
				}, nil
			}
			return &tg.MessagesExportedChatInvite{
				Invite: inviteTL(revoked),
				Users:  d.basicGroupInviteUsers(ctx, st, actorID, revoked.CreatorID),
			}, nil
		}
		edit := database.BasicGroupInviteEdit{}
		if req.Flags.Has(0) {
			v := req.ExpireDate
			edit.ExpireDate = &v
		}
		if req.Flags.Has(1) {
			v := req.UsageLimit
			edit.UsageLimit = &v
		}
		if req.Flags.Has(3) {
			v := req.RequestNeeded
			edit.RequestNeeded = &v
		}
		if req.Flags.Has(4) {
			v := req.Title
			edit.Title = &v
		}
		updated, err := st.EditBasicGroupInvite(ctx, actorID, chatID, token, edit, now)
		if err != nil {
			return nil, basicGroupError(err)
		}
		return &tg.MessagesExportedChatInvite{
			Invite: inviteTL(updated),
			Users:  d.basicGroupInviteUsers(ctx, st, actorID, updated.CreatorID),
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register editExportedChatInvite", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesCheckChatInvite, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesCheckChatInviteRequest)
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
		token := inviteToken(req.Hash)
		if token == "" {
			return nil, authErr(400, "INVITE_HASH_INVALID")
		}
		inviteInfo, group, count, err := st.GetBasicGroupInviteForPreview(ctx, token)
		if err != nil {
			return nil, basicGroupError(err)
		}
		// GetBasicGroup returns ErrBasicGroupNotFound when the viewer is not a
		// member (JOIN on basic_group_members). The group itself was already
		// verified by GetBasicGroupInviteForPreview above.
		if memberGroup, memberErr := st.GetBasicGroupViewer(ctx, actorID, group.ID); memberErr == nil {
			chat := basicGroupChatTL(memberGroup, actorID, memberGroup.MemberCount, memberGroup.ViewerRole)
			return &tg.ChatInviteAlready{Chat: chat}, nil
		} else if !errors.Is(memberErr, database.ErrBasicGroupNotMember) && !errors.Is(memberErr, database.ErrBasicGroupNotFound) {
			return nil, basicGroupError(memberErr)
		}
		invite := &tg.ChatInvite{Title: group.Title, Photo: &tg.PhotoEmpty{}, ParticipantsCount: count}
		if group.About != "" {
			invite.SetAbout(group.About)
		}
		invite.RequestNeeded = inviteInfo.RequestNeeded
		if err := st.GrantBasicGroupPhotoPreview(ctx, actorID, group.ID, group.PhotoID); err != nil {
			return nil, err
		}
		if group.PhotoID != 0 {
			if photo, err := st.GetLivePhoto(ctx, group.PhotoID); err == nil {
				invite.Photo = photoTL(photo)
			}
		}
		memberIDs, err := st.BasicGroupInviteParticipants(ctx, group.ID, 5)
		if err != nil {
			return nil, err
		}
		participants := d.usersTLByIDs(ctx, st, actorID, memberIDs)
		invite.SetParticipants(participants)
		return invite, nil
	}); err != nil {
		d.log.Warn("rpc: register checkChatInvite", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesImportChatInvite, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesImportChatInviteRequest)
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
		token := inviteToken(req.Hash)
		if token == "" {
			return nil, authErr(400, "INVITE_HASH_INVALID")
		}
		inviteInfo, _, _, err := st.GetBasicGroupInviteForPreview(ctx, token)
		if err != nil {
			return nil, basicGroupError(err)
		}
		if inviteInfo.RequestNeeded {
			chatID, err := st.CreateBasicGroupJoinRequest(ctx, actorID, token)
			if err != nil {
				return nil, basicGroupError(err)
			}
			d.pushBasicGroupPendingJoinRequests(ctx, st, chatID)
			return nil, authErr(400, "INVITE_REQUEST_SENT")
		}
		chatID, service, ptsByUser, err := st.JoinBasicGroupByInvite(ctx, actorID, token)
		if err != nil {
			return nil, basicGroupError(err)
		}
		group, members, err := st.GetBasicGroup(ctx, actorID, chatID)
		if err != nil {
			return nil, basicGroupError(err)
		}
		participants := basicGroupParticipants(group, members)
		updates, err := d.basicGroupRefreshUpdates(ctx, st, actorID, group, members, basicGroupMemberIDs(members),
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
			memberUserIDs := append([]int64{actorID}, d.basicGroupMessageUserIDs(ctx, st, member.UserID, service)...)
			memberUpdates, err := d.basicGroupRefreshUpdates(ctx, st, member.UserID, group, members, memberUserIDs,
				&tg.UpdateNewMessage{Message: d.messageTL(ctx, st, service, member.UserID), Pts: pts, PtsCount: 1},
				&tg.UpdateChatParticipants{Participants: participants})
			if err != nil {
				continue
			}
			d.history.invalidate(member.UserID, chatID)
			d.dialogs.invalidate(member.UserID)
			d.pushToUserAsync(member.UserID, memberUpdates)
		}
		return &tg.MessagesChatInviteJoinResultOk{Updates: updates}, nil
	}); err != nil {
		d.log.Warn("rpc: register importChatInvite", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesHideChatJoinRequest, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesHideChatJoinRequestRequest)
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
		chatID, ok := basicGroupPeerID(req.Peer)
		if !ok {
			return nil, authErr(400, "PEER_ID_INVALID")
		}
		target, err := resolveUserRef(ctx, st, req.UserID, actorID)
		if err != nil {
			return nil, authErr(400, "USER_ID_INVALID")
		}
		service, ptsByUser, err := st.DecideBasicGroupJoinRequest(ctx, actorID, chatID, target.ID, req.Approved)
		if err != nil {
			return nil, basicGroupError(err)
		}
		if service != nil {
			if err := d.pushBasicGroupApprovedJoin(ctx, st, actorID, chatID, service, ptsByUser); err != nil {
				return nil, err
			}
		}
		return d.basicGroupPendingJoinRequestsUpdate(ctx, st, chatID)
	}); err != nil {
		d.log.Warn("rpc: register hideChatJoinRequest", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesHideAllChatJoinRequests, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesHideAllChatJoinRequestsRequest)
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
		chatID, ok := basicGroupPeerID(req.Peer)
		if !ok {
			return nil, authErr(400, "PEER_ID_INVALID")
		}
		link := ""
		if req.Link != "" {
			link = inviteToken(req.Link)
			if link == "" {
				return nil, authErr(400, "INVITE_HASH_INVALID")
			}
		}
		services, ptsList, err := st.DecideAllBasicGroupJoinRequests(ctx, actorID, chatID, link, req.Approved)
		if err != nil {
			return nil, basicGroupError(err)
		}
		for i, service := range services {
			if err := d.pushBasicGroupApprovedJoin(ctx, st, actorID, chatID, service, ptsList[i]); err != nil {
				return nil, err
			}
		}
		return d.basicGroupPendingJoinRequestsUpdate(ctx, st, chatID)
	}); err != nil {
		d.log.Warn("rpc: register hideAllChatJoinRequests", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesEditChatAdmin, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesEditChatAdminRequest)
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
		target, err := resolveUserRef(ctx, st, req.UserID, actorID)
		if err != nil {
			return nil, err
		}
		if err := st.SetBasicGroupAdmin(ctx, actorID, chatID, target.ID, req.IsAdmin); err != nil {
			return nil, basicGroupError(err)
		}
		group, members, err := st.GetBasicGroup(ctx, actorID, chatID)
		if err != nil {
			return nil, basicGroupError(err)
		}
		// messages.editChatAdmin returns Bool, so the change is delivered only
		// through the pushed update stream.
		update := &tg.UpdateChatParticipantAdmin{
			ChatID:  -chatID,
			UserID:  target.ID,
			IsAdmin: req.IsAdmin,
			Version: group.Version,
		}
		for _, member := range members {
			memberUpdates, err := d.basicGroupRefreshUpdates(ctx, st, member.UserID, group, members, []int64{target.ID}, update)
			if err != nil {
				if member.UserID == actorID {
					return nil, err
				}
				continue
			}
			d.history.invalidate(member.UserID, chatID)
			d.dialogs.invalidate(member.UserID)
			d.pushToUserAsync(member.UserID, memberUpdates)
		}
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register editChatAdmin", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesEditChatParticipantRank, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesEditChatParticipantRankRequest)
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
		chatID, ok := basicGroupPeerID(req.Peer)
		if !ok {
			return nil, authErr(400, "PEER_ID_INVALID")
		}
		group, members, err := st.GetBasicGroup(ctx, actorID, chatID)
		if err != nil {
			return nil, basicGroupError(err)
		}
		if !basicGroupMemberCan(group, members, actorID, database.BasicGroupBanViewMessages) {
			return nil, authErr(400, "PEER_ID_INVALID")
		}
		target, err := resolveUserPeer(ctx, st, req.Participant, actorID)
		if err != nil {
			return nil, err
		}
		if basicGroupMemberRole(members, target.ID) == "" {
			return nil, authErr(400, "USER_NOT_PARTICIPANT")
		}
		rank := strings.TrimSpace(req.Rank)
		if err := validateBasicGroupRank(rank); err != nil {
			return nil, err
		}
		version, err := st.SetBasicGroupRank(ctx, actorID, chatID, target.ID, rank)
		if err != nil {
			return nil, basicGroupError(err)
		}
		group, members, err = st.GetBasicGroup(ctx, actorID, chatID)
		if err != nil {
			return nil, basicGroupError(err)
		}
		update := &tg.UpdateChatParticipantRank{
			ChatID:  -chatID,
			UserID:  target.ID,
			Rank:    rank,
			Version: version,
		}
		updates, err := d.basicGroupRefreshUpdates(ctx, st, actorID, group, members, []int64{target.ID}, update)
		if err != nil {
			return nil, err
		}
		d.history.invalidate(actorID, chatID)
		d.dialogs.invalidate(actorID)
		for _, member := range members {
			if member.UserID == actorID {
				continue
			}
			memberUpdates, err := d.basicGroupRefreshUpdates(ctx, st, member.UserID, group, members, []int64{target.ID}, update)
			if err != nil {
				continue
			}
			d.history.invalidate(member.UserID, chatID)
			d.dialogs.invalidate(member.UserID)
			d.pushToUserAsync(member.UserID, memberUpdates)
		}
		return updates, nil
	}); err != nil {
		d.log.Warn("rpc: register editChatParticipantRank", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesEditChatDefaultBannedRights, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesEditChatDefaultBannedRightsRequest)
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
		chatID, ok := basicGroupPeerID(req.Peer)
		if !ok {
			return nil, authErr(400, "PEER_ID_INVALID")
		}
		rights := bannedRightsBits(req.BannedRights)
		untilDate := req.BannedRights.UntilDate
		now := int(time.Now().Unix())
		if rights != 0 && untilDate != 0 {
			remaining := untilDate - now
			if remaining <= 0 {
				// A past until_date clears the restrictions instead of
				// accidentally creating a permanent ban.
				rights, untilDate = 0, 0
			} else if remaining < 30 || remaining > 366*24*60*60 {
				return nil, authErr(400, "UNTIL_DATE_INVALID")
			}
		}
		if err := st.SetBasicGroupDefaultBannedRights(ctx, actorID, chatID, rights, untilDate); err != nil {
			return nil, basicGroupError(err)
		}
		group, members, err := st.GetBasicGroup(ctx, actorID, chatID)
		if err != nil {
			return nil, basicGroupError(err)
		}
		update := &tg.UpdateChatDefaultBannedRights{Peer: &tg.PeerChat{ChatID: -chatID}, DefaultBannedRights: groupBannedRightsTL(group), Version: group.Version}
		updates, err := d.basicGroupRefreshUpdates(ctx, st, actorID, group, members, nil, update)
		if err != nil {
			return nil, err
		}
		d.history.invalidate(actorID, chatID)
		d.dialogs.invalidate(actorID)
		for _, member := range members {
			if member.UserID == actorID {
				continue
			}
			memberUpdates, err := d.basicGroupRefreshUpdates(ctx, st, member.UserID, group, members, nil, update)
			if err == nil {
				d.dialogs.invalidate(member.UserID)
				d.pushToUserAsync(member.UserID, memberUpdates)
			}
		}
		return updates, nil
	}); err != nil {
		d.log.Warn("rpc: register editChatDefaultBannedRights", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesToggleNoForwards, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesToggleNoForwardsRequest)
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
		chatID, ok := basicGroupPeerID(req.Peer)
		if !ok {
			return nil, authErr(400, "PEER_ID_INVALID")
		}
		viewerGroup, err := st.GetBasicGroupViewer(ctx, actorID, chatID)
		if err != nil {
			return nil, basicGroupError(err)
		}
		if viewerGroup.ViewerRole != "owner" && viewerGroup.ViewerRole != "admin" {
			return nil, authErr(403, "CHAT_ADMIN_REQUIRED")
		}
		if err := st.SetBasicGroupNoForwards(ctx, actorID, chatID, req.Enabled); err != nil {
			return nil, basicGroupError(err)
		}
		group, members, err := st.GetBasicGroup(ctx, actorID, chatID)
		if err != nil {
			return nil, basicGroupError(err)
		}
		updates, err := d.basicGroupRefreshUpdates(ctx, st, actorID, group, members, nil)
		if err != nil {
			return nil, err
		}
		d.history.invalidate(actorID, chatID)
		d.dialogs.invalidate(actorID)
		for _, member := range members {
			if member.UserID == actorID {
				continue
			}
			memberUpdates, err := d.basicGroupRefreshUpdates(ctx, st, member.UserID, group, members, nil)
			if err != nil {
				continue
			}
			d.history.invalidate(member.UserID, chatID)
			d.dialogs.invalidate(member.UserID)
			d.pushToUserAsync(member.UserID, memberUpdates)
		}
		return updates, nil
	}); err != nil {
		d.log.Warn("rpc: register toggleNoForwards", "err", err)
	}
}

func basicGroupPeerID(peer tg.InputPeerClass) (int64, bool) {
	input, ok := peer.(*tg.InputPeerChat)
	if !ok || input == nil {
		return 0, false
	}
	return basicGroupLocalID(input.ChatID)
}

// inviteToken extracts the invite hash from a link. It accepts links generated
// with the configured LINK as well as the historical t.me forms so
// previously issued links keep working.
func inviteToken(value string) string {
	value = strings.TrimSpace(value)
	prefixes := []string{invitePrefix(), "https://t.me/+", "http://t.me/+", "t.me/+", "https://t.me/joinchat/", "http://t.me/joinchat/", "t.me/joinchat/"}
	for _, prefix := range prefixes {
		if prefix != "" && strings.HasPrefix(value, prefix) {
			value = strings.TrimPrefix(value, prefix)
			break
		}
	}
	if len(value) < 16 || len(value) > 96 || strings.ContainsAny(value, "/?#& ") {
		return ""
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return ""
		}
	}
	return value
}

func (d *Dispatcher) basicGroupInviteUsers(ctx context.Context, st *database.Store, viewerID int64, creatorIDs ...int64) []tg.UserClass {
	return d.usersTLByIDs(ctx, st, viewerID, creatorIDs)
}

func inviteTL(invite database.BasicGroupInvite) *tg.ChatInviteExported {
	out := &tg.ChatInviteExported{
		Revoked: invite.Revoked, Permanent: invite.ExpireDate == 0 && invite.UsageLimit == 0,
		RequestNeeded: invite.RequestNeeded,
		Link:          inviteLink(invite.Key), AdminID: invite.CreatorID, Date: invite.CreatedAt,
	}
	out.SetExpireDate(invite.ExpireDate)
	out.SetUsageLimit(invite.UsageLimit)
	out.SetUsage(invite.Usage)
	out.SetRequested(invite.Requested)
	out.SetTitle(invite.Title)
	return out
}

func (d *Dispatcher) basicGroupPendingJoinRequestsUpdate(ctx context.Context, st *database.Store, chatID int64) (layerx.Out, error) {
	count, recent, err := st.PendingBasicGroupJoinRequests(ctx, chatID)
	if err != nil {
		return nil, err
	}
	update := &tg.UpdatePendingJoinRequests{
		Peer: &tg.PeerChat{ChatID: -chatID}, RequestsPending: count, RecentRequesters: recent,
	}
	out := &tg.Updates{Updates: []tg.UpdateClass{update}, Date: int(time.Now().Unix()), Seq: 0}
	admins, err := st.BasicGroupAdminIDs(ctx, chatID)
	if err != nil {
		return nil, err
	}
	for _, id := range admins {
		d.pushToUserAsync(id, out)
	}
	return out, nil
}

func (d *Dispatcher) pushBasicGroupPendingJoinRequests(ctx context.Context, st *database.Store, chatID int64) {
	_, _ = d.basicGroupPendingJoinRequestsUpdate(ctx, st, chatID)
}

func (d *Dispatcher) pushBasicGroupApprovedJoin(ctx context.Context, st *database.Store, viewerID, chatID int64, service *database.Message, ptsByUser map[int64]int) error {
	group, members, err := st.GetBasicGroup(ctx, viewerID, chatID)
	if err != nil {
		return err
	}
	participants := basicGroupParticipants(group, members)
	for _, member := range members {
		pts, ok := ptsByUser[member.UserID]
		if !ok {
			continue
		}
		memberUserIDs := d.basicGroupMessageUserIDs(ctx, st, member.UserID, service)
		if service != nil && member.UserID == service.FromID {
			memberUserIDs = basicGroupMemberIDs(members)
		}
		memberUpdates, err := d.basicGroupRefreshUpdates(ctx, st, member.UserID, group, members, memberUserIDs,
			&tg.UpdateNewMessage{Message: d.messageTL(ctx, st, service, member.UserID), Pts: pts, PtsCount: 1},
			&tg.UpdateChatParticipants{Participants: participants})
		if err != nil {
			continue
		}
		d.history.invalidate(member.UserID, chatID)
		d.dialogs.invalidate(member.UserID)
		d.pushToUserAsync(member.UserID, memberUpdates)
	}
	return nil
}

func bannedRightsBits(rights tg.ChatBannedRights) uint64 {
	var bits uint64
	flags := []struct {
		banned bool
		mask   uint64
	}{
		{rights.ViewMessages, database.BasicGroupBanViewMessages}, {rights.SendMessages, database.BasicGroupBanSendMessages},
		{rights.SendMedia, database.BasicGroupBanSendMedia}, {rights.SendStickers, database.BasicGroupBanSendStickers},
		{rights.SendGifs, database.BasicGroupBanSendGifs}, {rights.SendGames, database.BasicGroupBanSendGames},
		{rights.SendInline, database.BasicGroupBanSendInline}, {rights.EmbedLinks, database.BasicGroupBanEmbedLinks},
		{rights.SendPolls, database.BasicGroupBanSendPolls}, {rights.ChangeInfo, database.BasicGroupBanChangeInfo},
		{rights.InviteUsers, database.BasicGroupBanInviteUsers}, {rights.PinMessages, database.BasicGroupBanPinMessages},
		{rights.ManageTopics, database.BasicGroupBanManageTopics}, {rights.SendPhotos, database.BasicGroupBanSendPhotos},
		{rights.SendVideos, database.BasicGroupBanSendVideos}, {rights.SendRoundvideos, database.BasicGroupBanSendRoundVideos},
		{rights.SendAudios, database.BasicGroupBanSendAudios}, {rights.SendVoices, database.BasicGroupBanSendVoices},
		{rights.SendDocs, database.BasicGroupBanSendDocs}, {rights.SendPlain, database.BasicGroupBanSendPlain},
		{rights.EditRank, database.BasicGroupBanEditRank}, {rights.SendReactions, database.BasicGroupBanSendReactions},
		{rights.ManageLinkedPeers, database.BasicGroupBanManageLinkedPeers},
	}
	for _, flag := range flags {
		if flag.banned {
			bits |= flag.mask
		}
	}
	return bits
}

func groupBannedRightsTL(group *database.BasicGroup) tg.ChatBannedRights {
	bits := group.DefaultBannedRights
	until := group.DefaultRightsUntil
	if until != 0 && until <= int(time.Now().Unix()) {
		bits = 0
		until = 0
	}
	flag := func(mask uint64) bool { return bits&mask != 0 }
	rights := tg.ChatBannedRights{
		ViewMessages: flag(database.BasicGroupBanViewMessages), SendMessages: flag(database.BasicGroupBanSendMessages),
		SendMedia: flag(database.BasicGroupBanSendMedia), SendStickers: flag(database.BasicGroupBanSendStickers),
		SendGifs: flag(database.BasicGroupBanSendGifs), SendGames: flag(database.BasicGroupBanSendGames),
		SendInline: flag(database.BasicGroupBanSendInline), EmbedLinks: flag(database.BasicGroupBanEmbedLinks),
		SendPolls: flag(database.BasicGroupBanSendPolls), ChangeInfo: flag(database.BasicGroupBanChangeInfo),
		InviteUsers: flag(database.BasicGroupBanInviteUsers), PinMessages: flag(database.BasicGroupBanPinMessages),
		ManageTopics: flag(database.BasicGroupBanManageTopics), SendPhotos: flag(database.BasicGroupBanSendPhotos),
		SendVideos: flag(database.BasicGroupBanSendVideos), SendRoundvideos: flag(database.BasicGroupBanSendRoundVideos),
		SendAudios: flag(database.BasicGroupBanSendAudios), SendVoices: flag(database.BasicGroupBanSendVoices),
		SendDocs: flag(database.BasicGroupBanSendDocs), SendPlain: flag(database.BasicGroupBanSendPlain),
		EditRank: flag(database.BasicGroupBanEditRank), SendReactions: flag(database.BasicGroupBanSendReactions),
		ManageLinkedPeers: flag(database.BasicGroupBanManageLinkedPeers), UntilDate: until,
	}
	rights.SetFlags()
	return rights
}

func basicGroupMemberRole(members []database.BasicGroupMember, userID int64) string {
	for _, member := range members {
		if member.UserID == userID {
			return member.Role
		}
	}
	return ""
}

func basicGroupMemberCan(group *database.BasicGroup, members []database.BasicGroupMember, userID int64, banned uint64) bool {
	return basicGroupRoleCan(group, basicGroupMemberRole(members, userID), banned)
}

func basicGroupRoleCan(group *database.BasicGroup, role string, banned uint64) bool {
	if role == "owner" || role == "admin" {
		return true
	}
	if group.DefaultRightsUntil != 0 && group.DefaultRightsUntil <= int(time.Now().Unix()) {
		return true
	}
	return group.DefaultBannedRights&banned == 0
}

func basicGroupParticipantTL(member database.BasicGroupMember) tg.ChatParticipantClass {
	switch member.Role {
	case "owner":
		participant := &tg.ChatParticipantCreator{UserID: member.UserID}
		if member.Rank != "" {
			participant.SetRank(member.Rank)
		}
		return participant
	case "admin":
		participant := &tg.ChatParticipantAdmin{UserID: member.UserID, InviterID: member.InviterID, Date: member.JoinedAt}
		if member.Rank != "" {
			participant.SetRank(member.Rank)
		}
		return participant
	default:
		participant := &tg.ChatParticipant{UserID: member.UserID, InviterID: member.InviterID, Date: member.JoinedAt}
		if member.Rank != "" {
			participant.SetRank(member.Rank)
		}
		return participant
	}
}

func basicGroupParticipants(group *database.BasicGroup, members []database.BasicGroupMember) *tg.ChatParticipants {
	participants := make([]tg.ChatParticipantClass, 0, len(members))
	for _, member := range members {
		participants = append(participants, basicGroupParticipantTL(member))
	}
	return &tg.ChatParticipants{ChatID: -group.ID, Participants: participants, Version: group.Version}
}

const maxBasicGroupRankUTF16 = 16

func validateBasicGroupRank(rank string) error {
	if len(utf16.Encode([]rune(rank))) > maxBasicGroupRankUTF16 {
		return authErr(400, "ADMIN_RANK_INVALID")
	}
	for _, r := range rank {
		if isEmojiRune(r) {
			return authErr(400, "ADMIN_RANK_EMOJI_NOT_ALLOWED")
		}
		if unicode.IsControl(r) {
			return authErr(400, "ADMIN_RANK_INVALID")
		}
	}
	return nil
}

func isEmojiRune(r rune) bool {
	switch {
	case r >= 0x1F000 && r <= 0x1FAFF,
		r >= 0x2600 && r <= 0x27BF,
		r >= 0x2300 && r <= 0x23FF,
		r >= 0x2B00 && r <= 0x2BFF,
		r >= 0xFE00 && r <= 0xFE0F,
		r == 0x200D,
		r == 0x20E3,
		r == 0x3030,
		r == 0x303D,
		r == 0x3297,
		r == 0x3299,
		r >= 0xE0020 && r <= 0xE007F:
		return true
	}
	return false
}

func (d *Dispatcher) basicGroupRefreshUpdates(ctx context.Context, st *database.Store, viewerID int64, group *database.BasicGroup, members []database.BasicGroupMember, userIDs []int64, extra ...tg.UpdateClass) (*tg.Updates, error) {
	chat := basicGroupChatTL(group, viewerID, len(members), basicGroupMemberRole(members, viewerID))
	ids := make([]int64, 0, len(userIDs)+1)
	ids = append(ids, viewerID)
	ids = append(ids, userIDs...)
	users := d.usersTLByIDs(ctx, st, viewerID, ids)
	updates := append([]tg.UpdateClass(nil), extra...)
	updates = append(updates, &tg.UpdateChat{ChatID: chat.ID})
	return &tg.Updates{Updates: updates, Users: users, Chats: []tg.ChatClass{chat}, Date: int(time.Now().Unix()), Seq: 0}, nil
}
