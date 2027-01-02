package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"time"
	"unicode/utf8"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

const (
	maxMessageChars         = 4096
	defaultPageSize         = 50
	maxPageSize             = 100
	scheduleUntilOnline     = 0x7FFFFFFE
	scheduleImmediateWindow = 20
	scheduledLeaseSeconds   = 60
)

func registerMessageHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymMessagesGetWebPagePreview, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesGetWebPagePreviewRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		if req.Message == "" {
			return nil, authErr(400, "MESSAGE_EMPTY")
		}
		if utf8.RuneCountInString(req.Message) > maxMessageChars {
			return nil, authErr(400, "MESSAGE_TOO_LONG")
		}
		if err := d.allowWebPreviewRequest(ctx, st, viewerID); err != nil {
			return nil, err
		}
		preview := d.webPreview(ctx, st, req.Message, req.Entities)
		if preview == nil {
			d.log.Debug("rpc: webpage preview unavailable", "chars", utf8.RuneCountInString(req.Message))
			preview = &tg.MessageMediaEmpty{}
		} else {
			d.log.Debug("rpc: webpage preview ready", "chars", utf8.RuneCountInString(req.Message))
		}
		return &tg.MessagesWebPagePreview{Media: preview, Chats: []tg.ChatClass{}, Users: []tg.UserClass{}}, nil
	}); err != nil {
		d.log.Warn("rpc: register getWebPagePreview", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesSendMessage, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesSendMessageRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		if req.Message == "" {
			return nil, authErr(400, "MESSAGE_EMPTY")
		}
		if utf8.RuneCountInString(req.Message) > maxMessageChars {
			return nil, authErr(400, "MESSAGE_TOO_LONG")
		}
		var peer *database.User
		var groupID int64
		var group *database.BasicGroup
		var groupMembers []database.BasicGroupMember
		if inputGroup, isGroup := req.Peer.(*tg.InputPeerChat); isGroup {
			var valid bool
			groupID, valid = basicGroupLocalID(inputGroup.ChatID)
			if !valid {
				return nil, authErr(400, "PEER_ID_INVALID")
			}
			group, groupMembers, err = st.GetBasicGroup(ctx, viewerID, groupID)
			if err != nil {
				return nil, basicGroupError(err)
			}
			if !basicGroupMemberCan(group, groupMembers, viewerID, database.BasicGroupBanViewMessages) {
				return nil, authErr(400, "CHAT_RESTRICTED")
			}
			if !basicGroupMemberCan(group, groupMembers, viewerID, database.BasicGroupBanSendMessages|database.BasicGroupBanSendPlain) {
				return nil, authErr(403, "CHAT_WRITE_FORBIDDEN")
			}
		} else {
			peer, err = resolvePeerUser(ctx, st, req.Peer, viewerID)
			if err != nil {
				return nil, err
			}
		}
		convPeerID := groupID
		if peer != nil {
			convPeerID = peer.ID
		}
		now := int(time.Now().Unix())
		entitiesList := req.Entities
		if len(entitiesList) == 0 {
			entitiesList = autoMessageEntities(req.Message)
		}
		entities, err := encodeMessageEntities(entitiesList)
		if err != nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		flags := 0
		if req.Noforwards {
			flags |= database.MediaFlagNoForwards
		}
		if req.InvertMedia {
			flags |= database.MediaFlagInvert
		}
		if req.ScheduleRepeatPeriod != 0 {
			return nil, authErr(400, "SCHEDULE_DATE_INVALID")
		}
		if req.RandomID == 0 {
			return nil, authErr(400, "RANDOM_ID_EMPTY")
		}
		scheduled := req.ScheduleDate != 0 && (req.ScheduleDate == scheduleUntilOnline || req.ScheduleDate > now+scheduleImmediateWindow)
		fingerprint := withMediaFingerprint(sendFingerprint{
			viewerID: viewerID, convPeerID: convPeerID, reply: req.ReplyTo,
			peerID: convPeerID, text: req.Message, silent: req.Silent, entities: entities,
			groupedIDKnown: true,
		}, nil, false, req.Noforwards)
		if groupID != 0 && req.ScheduleDate == scheduleUntilOnline {
			return nil, authErr(400, tg.ErrScheduleDateInvalid)
		}
		if req.ScheduleDate != 0 {
			if upd, replayed, err := d.replayScheduled(ctx, st, viewerID, req.RandomID, req.ScheduleDate, fingerprint); err != nil {
				return nil, err
			} else if replayed {
				return upd, nil
			}
		}
		if !scheduled {
			if upd, replayed, err := d.replaySentMessage(ctx, st, viewerID, req.RandomID, fingerprint); err != nil {
				return nil, err
			} else if replayed {
				return upd, nil
			}
		}
		reply, err := d.parseReplyTo(ctx, st, viewerID, convPeerID, req.ReplyTo)
		if err != nil {
			return nil, err
		}
		if group != nil {
			if scheduled {
				return d.scheduleOutgoing(ctx, st, viewerID, group.ID, scheduledSend{
					randomID: req.RandomID, text: req.Message, silent: req.Silent, reply: reply,
					scheduleDate: req.ScheduleDate, mediaFlags: flags, entities: entities,
				}, now)
			}
			return d.sendBasicGroupMessage(ctx, st, viewerID, group, groupMembers, privateSend{
				text: req.Message, silent: req.Silent, reply: reply, randomID: req.RandomID, date: now,
				mediaFlags: flags, entities: entities,
			})
		}
		if scheduled {
			return d.scheduleOutgoing(ctx, st, viewerID, peer.ID, scheduledSend{
				randomID: req.RandomID, text: req.Message, silent: req.Silent,
				reply: reply, scheduleDate: req.ScheduleDate,
				mediaFlags: flags, entities: entities,
			}, now)
		}
		_, _, upd, err := d.sendPrivateMessage(ctx, st, viewerID, peer, privateSend{
			text: req.Message, silent: req.Silent, reply: reply, randomID: req.RandomID, date: now,
			mediaFlags: flags, entities: entities,
		})
		if err != nil {
			return nil, err
		}
		return upd, nil
	}); err != nil {
		d.log.Warn("rpc: register sendMessage", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesGetDialogs, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesGetDialogsRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		limit := req.Limit
		if limit <= 0 || limit > maxPageSize {
			limit = defaultPageSize
		}
		folderID := req.FolderID
		if folderID != database.FolderMain && folderID != database.FolderArchive {
			exists, ferr := st.DialogFilterExists(ctx, viewerID, folderID)
			if ferr != nil {
				return nil, ferr
			}
			if !exists {
				return nil, authErr(400, "FOLDER_ID_INVALID")
			}
			filter, ok, err := d.loadCustomFilter(ctx, st, viewerID, folderID)
			if err != nil {
				return nil, err
			}
			if !ok {
				return nil, authErr(400, "FOLDER_ID_INVALID")
			}
			dialogs, messages, users, hashes, total, err := d.customFolderDialogs(ctx, st, viewerID, filter,
				req.ExcludePinned, req.OffsetID, req.OffsetDate, limit)
			if err != nil {
				return nil, err
			}
			if req.Hash != 0 && dialogHash(hashes, nil) == req.Hash {
				return &tg.MessagesDialogsNotModified{Count: total}, nil
			}
			return &tg.MessagesDialogs{
				Dialogs:  dialogs,
				Messages: messages,
				Chats:    []tg.ChatClass{},
				Users:    users,
			}, nil
		}
		var archiveDlg *tg.DialogFolder
		firstPage := req.OffsetID == 0 && req.OffsetDate == 0
		authKey := database.MessageAuthKey(ctx)
		if firstPage {
			if snap, ok := d.dialogs.getSnapshot(viewerID, folderID, limit, req.ExcludePinned, authKey); ok {
				if req.Hash != 0 && snap.hash == req.Hash {
					return &tg.MessagesDialogsNotModified{Count: snap.total}, nil
				}
				return &tg.MessagesDialogs{
					Dialogs:  snap.dialogs,
					Messages: snap.messages,
					Chats:    snap.chats,
					Users:    snap.users,
				}, nil
			}
		}
		var pinnedIDs []int64
		if !req.ExcludePinned && firstPage {
			pinnedIDs, err = st.PinnedDialogIDs(ctx, viewerID, folderID)
			if err != nil {
				return nil, err
			}
		}
		pageLimit := limit - len(pinnedIDs)
		if pageLimit < 0 {
			pageLimit = 0
		}
		var tops []database.Message
		if pageLimit > 0 {
			tops, err = st.GetDialogsPageFiltered(ctx, viewerID, database.DialogListFilter{
				FolderID:      folderID,
				ExcludePinned: true,
				OffsetID:      int64(req.OffsetID),
				OffsetDate:    int64(req.OffsetDate),
				Limit:         pageLimit,
			})
			if err != nil {
				return nil, err
			}
		}
		total, err := st.CountDialogsFiltered(ctx, viewerID, folderID, req.ExcludePinned)
		if err != nil {
			return nil, err
		}
		if folderID == database.FolderMain {
			groupCount, err := st.CountVisibleBasicGroupsForUser(ctx, viewerID, database.BasicGroupBanViewMessages)
			if err != nil {
				return nil, err
			}
			total += groupCount
		}
		warmIDs := make([]int64, 0, len(pinnedIDs)+len(tops)+1)
		warmIDs = append(warmIDs, viewerID)
		warmIDs = append(warmIDs, pinnedIDs...)
		for i := range tops {
			msg := &tops[i]
			if peerID := dialogTopPeerID(viewerID, msg); peerID > 0 {
				warmIDs = append(warmIDs, peerID)
			}
		}
		d.privacyWarm(ctx, st, warmIDs...)
		aliases := d.contactAliasMapFor(ctx, st, viewerID, warmIDs...)
		dialogs := make([]tg.DialogClass, 0, len(pinnedIDs)+len(tops))
		messages := make([]tg.MessageClass, 0, len(pinnedIDs)+len(tops))
		chats := make([]tg.ChatClass, 0)
		users := make([]tg.UserClass, 0, len(pinnedIDs)+len(tops)+1)
		seen := make(map[int64]bool, len(pinnedIDs)+len(tops)+1)
		hashEntries := make([]dialogHashEntry, 0, len(pinnedIDs)+len(tops))
		if len(pinnedIDs) > 0 {
			pdialogs, pmessages, pusers, err := d.dialogEntriesForPeers(ctx, st, viewerID, pinnedIDs, true)
			if err != nil {
				return nil, err
			}
			for _, u := range pusers {
				if id, ok := tlUserID(u); ok {
					if seen[id] {
						continue
					}
					seen[id] = true
				}
				users = append(users, u)
			}
			dialogs = append(dialogs, pdialogs...)
			messages = append(messages, pmessages...)
			for _, dlg := range pdialogs {
				dd, ok := dlg.(*tg.Dialog)
				if !ok {
					continue
				}
				pu, ok := dd.Peer.(*tg.PeerUser)
				if !ok {
					continue
				}
				hashEntries = append(hashEntries, dialogHashEntry{
					peerID: pu.UserID, topID: int64(dd.TopMessage), unread: dd.UnreadCount,
					readInbox: int64(dd.ReadInboxMaxID), readOutbox: int64(dd.ReadOutboxMaxID),
					pinned: true, folderID: folderID, ttlPeriod: dialogTTLOf(dd),
				})
			}
		}
		if folderID == database.FolderMain && firstPage && !req.ExcludePinned {
			// include archive folder row
			folderDialog, fmessages, fusers, err := d.archiveFolderDialog(ctx, st, viewerID)
			if err != nil {
				return nil, err
			}
			if folderDialog != nil {
				archiveDlg = folderDialog
				dialogs = append([]tg.DialogClass{folderDialog}, dialogs...)
				messages = append(fmessages, messages...)
				users = dedupeUsers(append(fusers, users...))
				for _, u := range fusers {
					if id, ok := tlUserID(u); ok {
						seen[id] = true
					}
				}
			}
		}
		if !seen[viewerID] {
			if me, err := st.GetUserByID(ctx, viewerID); err == nil {
				users = append(users, d.userTLFor(ctx, st, me, viewerID))
				seen[viewerID] = true
			}
		}
		pagePeerIDs := make([]int64, 0, len(tops))
		for i := range tops {
			pagePeerIDs = append(pagePeerIDs, dialogTopPeerID(viewerID, &tops[i]))
		}
		metas, err := st.DialogMetas(ctx, viewerID, pagePeerIDs)
		if err != nil {
			return nil, err
		}
		ttls, err := st.ChatHistoryTTLs(ctx, viewerID, pagePeerIDs)
		if err != nil {
			return nil, err
		}
		for i := range tops {
			msg := &tops[i]
			peerID := pagePeerIDs[i]
			inbox, outbox, err := st.ReadState(ctx, viewerID, peerID)
			if err != nil {
				return nil, err
			}
			unread, err := st.UnreadCount(ctx, viewerID, peerID, inbox)
			if err != nil {
				return nil, err
			}
			meta := metas[peerID]
			if isBasicGroupPeerID(peerID) {
				group, err := st.GetBasicGroupViewer(ctx, viewerID, peerID)
				if err != nil {
					continue
				}
				if !basicGroupRoleCan(group, group.ViewerRole, database.BasicGroupBanViewMessages) {
					continue
				}
				chat := basicGroupChatTL(group, viewerID, group.MemberCount, group.ViewerRole)
				dlg := &tg.Dialog{
					Peer:            &tg.PeerChat{ChatID: -peerID},
					TopMessage:      int(msg.ID),
					ReadInboxMaxID:  int(inbox),
					ReadOutboxMaxID: int(outbox),
					UnreadCount:     unread,
					NotifySettings:  tg.PeerNotifySettings{},
				}
				pinned := meta.Pinned
				if pinned {
					dlg.SetPinned(true)
				}
				if meta.FolderID != 0 {
					dlg.SetFolderID(meta.FolderID)
				}
				ttl := group.TTLPeriod
				if ttl > 0 {
					dlg.SetTTLPeriod(ttl)
				}
				dialogs = append(dialogs, dlg)
				messages = append(messages, d.messageTL(ctx, st, msg, viewerID))
				chats = append(chats, chat)
				hashEntries = append(hashEntries, dialogHashEntry{
					peerID: peerID, topID: msg.ID, unread: unread,
					readInbox: inbox, readOutbox: outbox, pinned: pinned, folderID: meta.FolderID,
					ttlPeriod: ttl, chatVersion: group.Version,
				})
				if msg.FromID > 0 && !seen[msg.FromID] {
					seen[msg.FromID] = true
					if u, err := st.GetUserByID(ctx, msg.FromID); err == nil {
						users = append(users, d.userTLFor(ctx, st, u, viewerID))
					}
				}
				continue
			}
			dlg := &tg.Dialog{
				Peer:            &tg.PeerUser{UserID: peerID},
				TopMessage:      int(msg.ID),
				ReadInboxMaxID:  int(inbox),
				ReadOutboxMaxID: int(outbox),
				UnreadCount:     unread,
				NotifySettings:  tg.PeerNotifySettings{},
			}
			if meta.Pinned {
				dlg.SetPinned(true)
			}
			if meta.FolderID != 0 {
				dlg.SetFolderID(meta.FolderID)
			}
			ttl := dialogTTL(ttls, peerID)
			if ttl > 0 {
				dlg.SetTTLPeriod(ttl)
			}
			dialogs = append(dialogs, dlg)
			messages = append(messages, d.messageTL(ctx, st, msg, viewerID))
			hashEntries = append(hashEntries, dialogHashEntry{
				peerID: peerID, topID: msg.ID, unread: unread,
				readInbox: inbox, readOutbox: outbox, pinned: meta.Pinned, folderID: meta.FolderID,
				ttlPeriod: ttl,
			})
			if !seen[peerID] {
				seen[peerID] = true
				if u, err := st.GetUserByID(ctx, peerID); err == nil {
					users = append(users, d.userTLFor(ctx, st, contactDisplay(u, aliases), viewerID))
				}
			}
		}
		hash := dialogHash(hashEntries, archiveDlg)
		if req.Hash != 0 && hash == req.Hash {
			return &tg.MessagesDialogsNotModified{Count: total}, nil
		}
		users = d.appendReplyUsers(ctx, st, users, viewerID, collectReplyInfos(tops)...)
		users = d.appendForwardUsers(ctx, st, users, viewerID, tops...)
		users = d.appendContactUsers(ctx, st, users, viewerID, tops...)
		users = dedupeUsers(users)
		if firstPage {
			d.dialogs.putSnapshot(viewerID, folderID, limit, req.ExcludePinned, authKey, dialogSnapshot{
				dialogs: dialogs, messages: messages, chats: chats, users: users, hash: hash, total: total,
			})
		}
		return &tg.MessagesDialogs{
			Dialogs:  dialogs,
			Messages: messages,
			Chats:    chats,
			Users:    users,
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register getDialogs", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesGetPeerDialogs, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesGetPeerDialogsRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		if len(req.Peers) > maxPageSize {
			return nil, authErr(400, "LIMIT_INVALID")
		}
		aliases := d.contactAliasMap(ctx, st, viewerID)
		dialogs := make([]tg.DialogClass, 0, len(req.Peers))
		messages := make([]tg.MessageClass, 0, len(req.Peers))
		chats := make([]tg.ChatClass, 0, len(req.Peers))
		topMessages := make([]database.Message, 0, len(req.Peers))
		replies := make([]database.ReplyInfo, 0, len(req.Peers))
		groupUserIDs := make([]int64, 0, len(req.Peers))
		users := make([]tg.UserClass, 0, len(req.Peers)+1)
		seen := make(map[int64]bool, len(req.Peers)+1)
		if me, err := st.GetUserByID(ctx, viewerID); err == nil && me != nil {
			users = append(users, d.userTLFor(ctx, st, me, viewerID))
			seen[viewerID] = true
		}
		for _, p := range req.Peers {
			dp, ok := p.(*tg.InputDialogPeer)
			if !ok {
				continue
			}
			if inputGroup, isGroup := dp.Peer.(*tg.InputPeerChat); isGroup {
				groupID, valid := basicGroupLocalID(inputGroup.ChatID)
				if !valid {
					continue
				}
				group, err := st.GetBasicGroupViewer(ctx, viewerID, groupID)
				if err != nil {
					continue
				}
				if !basicGroupRoleCan(group, group.ViewerRole, database.BasicGroupBanViewMessages) {
					continue
				}
				chat := basicGroupChatTL(group, viewerID, group.MemberCount, group.ViewerRole)
				last, err := st.LastVisibleBasicGroupMessage(ctx, viewerID, groupID)
				if err != nil {
					return nil, err
				}
				inbox, outbox, err := st.ReadState(ctx, viewerID, groupID)
				if err != nil {
					return nil, err
				}
				unread, err := st.UnreadCount(ctx, viewerID, groupID, inbox)
				if err != nil {
					return nil, err
				}
				meta, err := st.GetDialogMeta(ctx, viewerID, groupID)
				if err != nil {
					return nil, err
				}
				dlg := &tg.Dialog{
					Peer:           &tg.PeerChat{ChatID: -groupID},
					ReadInboxMaxID: int(inbox), ReadOutboxMaxID: int(outbox),
					UnreadCount:    unread,
					NotifySettings: tg.PeerNotifySettings{},
				}
				if last != nil {
					dlg.TopMessage = int(last.ID)
					messages = append(messages, d.messageTL(ctx, st, last, viewerID))
					topMessages = append(topMessages, *last)
					groupUserIDs = append(groupUserIDs, last.FromID)
					if !last.Reply.Empty() {
						replies = append(replies, last.Reply)
					}
				}
				if meta.Pinned {
					dlg.SetPinned(true)
				}
				if meta.FolderID != 0 {
					dlg.SetFolderID(meta.FolderID)
				}
				if group.TTLPeriod > 0 {
					dlg.SetTTLPeriod(group.TTLPeriod)
				}
				dialogs = append(dialogs, dlg)
				chats = append(chats, chat)
				continue
			}
			peer, err := resolvePeerUser(ctx, st, dp.Peer, viewerID)
			if err != nil {
				continue
			}
			msgs, err := st.GetHistoryPage(ctx, viewerID, peer.ID, 0, 0, 0, 1)
			if err != nil {
				return nil, err
			}
			if len(msgs) == 0 {
				continue
			}
			msg := &msgs[0]
			inbox, outbox, err := st.ReadState(ctx, viewerID, peer.ID)
			if err != nil {
				return nil, err
			}
			unread, err := st.UnreadCount(ctx, viewerID, peer.ID, inbox)
			if err != nil {
				return nil, err
			}
			meta, err := st.GetDialogMeta(ctx, viewerID, peer.ID)
			if err != nil {
				return nil, err
			}
			ttl, _, err := st.ChatHistoryTTL(ctx, viewerID, peer.ID)
			if err != nil {
				return nil, err
			}
			dlg := &tg.Dialog{
				Peer:            &tg.PeerUser{UserID: peer.ID},
				TopMessage:      int(msg.ID),
				ReadInboxMaxID:  int(inbox),
				ReadOutboxMaxID: int(outbox),
				UnreadCount:     unread,
				NotifySettings:  tg.PeerNotifySettings{},
			}
			if meta.Pinned {
				dlg.SetPinned(true)
			}
			if meta.FolderID != 0 {
				dlg.SetFolderID(meta.FolderID)
			}
			if ttl > 0 {
				dlg.SetTTLPeriod(ttl)
			}
			dialogs = append(dialogs, dlg)
			messages = append(messages, d.messageTL(ctx, st, msg, viewerID))
			topMessages = append(topMessages, *msg)
			if !msg.Reply.Empty() {
				replies = append(replies, msg.Reply)
			}
			if !seen[peer.ID] {
				seen[peer.ID] = true
				users = append(users, d.userTLFor(ctx, st, contactDisplay(peer, aliases), viewerID))
			}
		}
		users = d.appendUserIDs(ctx, st, users, viewerID, groupUserIDs)
		users = d.appendReplyUsers(ctx, st, users, viewerID, replies...)
		users = d.appendForwardUsers(ctx, st, users, viewerID, topMessages...)
		users = d.appendContactUsers(ctx, st, users, viewerID, topMessages...)
		pts, _, date, err := st.GetUserState(ctx, viewerID)
		if err != nil {
			return nil, err
		}
		if date == 0 {
			date = int(time.Now().Unix())
		}
		return &tg.MessagesPeerDialogs{
			Dialogs:  dialogs,
			Messages: messages,
			Chats:    chats,
			Users:    users,
			State:    tg.UpdatesState{Pts: pts, Seq: 0, Date: date},
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register getPeerDialogs", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesGetHistory, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesGetHistoryRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		if inputGroup, isGroup := req.Peer.(*tg.InputPeerChat); isGroup {
			groupID, valid := basicGroupLocalID(inputGroup.ChatID)
			if !valid {
				return nil, authErr(400, "PEER_ID_INVALID")
			}
			group, err := st.GetBasicGroupViewer(ctx, viewerID, groupID)
			if err != nil {
				return nil, basicGroupError(err)
			}
			if !basicGroupRoleCan(group, group.ViewerRole, database.BasicGroupBanViewMessages) {
				return nil, authErr(400, "PEER_ID_INVALID")
			}
			limit := req.Limit
			if limit <= 0 || limit > maxPageSize {
				limit = defaultPageSize
			}
			msgs, count, err := st.BasicGroupHistory(ctx, viewerID, groupID, req.OffsetID, req.OffsetDate, req.MaxID, req.MinID, limit)
			if err != nil {
				return nil, err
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
			messages := make([]tg.MessageClass, 0, len(msgs))
			for i := range msgs {
				messages = append(messages, d.messageTL(ctx, st, &msgs[i], viewerID))
			}
			chat := basicGroupChatTL(group, viewerID, group.MemberCount, group.ViewerRole)
			return &tg.MessagesMessagesSlice{Count: count, Messages: messages, Chats: []tg.ChatClass{chat}, Users: users}, nil
		}
		peer, err := resolvePeerUser(ctx, st, req.Peer, viewerID)
		if err != nil {
			return nil, err
		}
		limit := req.Limit
		if limit <= 0 || limit > maxPageSize {
			limit = defaultPageSize
		}
		count, err := st.CountConversation(ctx, viewerID, peer.ID)
		if err != nil {
			return nil, err
		}
		var msgs []database.Message
		switch {
		case req.MinID > 0:
			msgs, err = st.GetHistoryNewer(ctx, viewerID, peer.ID, int64(req.MinID), limit)
		case req.OffsetID == 0 && req.OffsetDate > 0:
			msgs, err = st.GetHistoryBeforeDate(ctx, viewerID, peer.ID, req.OffsetDate, limit)
		case req.OffsetID == 0 && req.AddOffset == 0 && limit <= hotHistoryLimit:
			msgs, err = d.history.get(ctx, st, viewerID, peer.ID)
			if err == nil && len(msgs) > limit {
				msgs = msgs[:limit]
			}
		default:
			msgs, err = st.GetHistoryPage(ctx, viewerID, peer.ID, req.OffsetID, req.AddOffset, req.MaxID, limit)
		}
		if err != nil {
			return nil, err
		}
		aliases := d.contactAliasMapFor(ctx, st, viewerID, peer.ID)
		users := []tg.UserClass{d.userTLFor(ctx, st, contactDisplay(peer, aliases), viewerID)}
		if me, err := st.GetUserByID(ctx, viewerID); err == nil {
			users = append(users, d.userTLFor(ctx, st, me, viewerID))
		}
		if req.Hash != 0 && historyHash(msgs) == req.Hash {
			return &tg.MessagesMessagesNotModified{Count: count}, nil
		}
		messages := make([]tg.MessageClass, 0, len(msgs))
		for i := range msgs {
			messages = append(messages, d.messageTL(ctx, st, &msgs[i], viewerID))
		}
		users = d.appendReplyUsers(ctx, st, users, viewerID, collectReplyInfos(msgs)...)
		users = d.appendForwardUsers(ctx, st, users, viewerID, msgs...)
		users = d.appendContactUsers(ctx, st, users, viewerID, msgs...)
		return &tg.MessagesMessagesSlice{
			Count:    count,
			Messages: messages,
			Chats:    []tg.ChatClass{},
			Users:    users,
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register getHistory", "err", err)
	}
}

type groupCallActionPayload struct {
	CallID       int64   `json:"call_id"`
	AccessHash   int64   `json:"access_hash"`
	Duration     int     `json:"duration"`
	ScheduleDate int     `json:"schedule_date"`
	Users        []int64 `json:"users"`
}

func (d *Dispatcher) serviceActionTL(ctx context.Context, st *database.Store, m *database.Message, viewerID int64) tg.MessageActionClass {
	switch layerx.Sym(m.ServiceAction) {
	case layerx.SymMessageActionGroupCall:
		var p groupCallActionPayload
		if err := json.Unmarshal([]byte(m.Text), &p); err != nil || p.CallID == 0 {
			return &tg.MessageActionEmpty{}
		}
		action := &tg.MessageActionGroupCall{Call: &tg.InputGroupCall{ID: p.CallID, AccessHash: p.AccessHash}}
		if p.Duration > 0 {
			action.SetDuration(p.Duration)
		}
		return action
	case layerx.SymMessageActionGroupCallScheduled:
		var p groupCallActionPayload
		if err := json.Unmarshal([]byte(m.Text), &p); err != nil || p.CallID == 0 {
			return &tg.MessageActionEmpty{}
		}
		return &tg.MessageActionGroupCallScheduled{
			Call:         &tg.InputGroupCall{ID: p.CallID, AccessHash: p.AccessHash},
			ScheduleDate: p.ScheduleDate,
		}
	case layerx.SymMessageActionInviteToGroupCall:
		var p groupCallActionPayload
		if err := json.Unmarshal([]byte(m.Text), &p); err != nil || p.CallID == 0 {
			return &tg.MessageActionEmpty{}
		}
		users := p.Users
		if users == nil {
			users = []int64{}
		}
		return &tg.MessageActionInviteToGroupCall{
			Call:  &tg.InputGroupCall{ID: p.CallID, AccessHash: p.AccessHash},
			Users: users,
		}
	case layerx.SymMessageActionConferenceCall:
		var p conferenceCallActionPayload
		if err := json.Unmarshal([]byte(m.Text), &p); err != nil {
			return &tg.MessageActionEmpty{}
		}
		callID := m.ActionLong
		if callID == 0 {
			callID = p.CallID
		}
		if callID == 0 {
			return &tg.MessageActionEmpty{}
		}
		action := &tg.MessageActionConferenceCall{
			Video:  p.Video || m.ActionInt&1 != 0,
			CallID: callID,
		}
		if len(p.OtherParticipants) > 0 {
			peers := make([]tg.PeerClass, 0, len(p.OtherParticipants))
			for _, id := range p.OtherParticipants {
				if id > 0 {
					peers = append(peers, &tg.PeerUser{UserID: id})
				}
			}
			if len(peers) > 0 {
				action.SetOtherParticipants(peers)
			}
		}
		return action
	case layerx.SymMessageActionChatDeletePhoto:
		return &tg.MessageActionChatDeletePhoto{}
	case layerx.SymMessageActionSuggestProfilePhoto, layerx.SymMessageActionChatEditPhoto:
		var photo tg.PhotoClass = &tg.PhotoEmpty{}
		if p, err := d.photos.get(ctx, st, m.MediaID); err == nil && p != nil {
			photo = photoTL(p)
		}
		if m.ServiceAction == database.ServiceActionChatEditPhoto {
			return &tg.MessageActionChatEditPhoto{Photo: photo}
		}
		return &tg.MessageActionSuggestProfilePhoto{Photo: photo}
	case layerx.SymMessageActionSuggestBirthday:
		b := tg.Birthday{Day: int(m.ActionInt & 0xff), Month: int((m.ActionInt >> 8) & 0xff)}
		if m.ActionLong != 0 {
			b.SetYear(int(m.ActionLong))
		}
		return &tg.MessageActionSuggestBirthday{Birthday: b}
	case layerx.Sym(pinActionPinMsg):
		return &tg.MessageActionPinMessage{}
	case layerx.Sym(phoneActionPhoneCall):
		return decodePhoneCallServiceAction(m.ActionInt, m.ActionLong)
	case layerx.SymMessageActionSetChatTheme:
		return &tg.MessageActionSetChatTheme{Theme: &tg.ChatTheme{Emoticon: m.Text}}
	case layerx.SymMessageActionSetChatWallPaper:
		action := &tg.MessageActionSetChatWallPaper{}
		if m.ActionInt&wallPaperActionFlagSame != 0 {
			action.SetSame(true)
		}
		if m.ActionInt&wallPaperActionFlagForBoth != 0 {
			action.SetForBoth(true)
		}
		wp, _ := d.chatWallPaperTLFromJSON(ctx, st, viewerID, m.Text)
		if wp == nil {
			var fallbackID int64
			if rec, ok := parseChatWallPaperRecord(m.Text); ok {
				fallbackID = rec.ID
			}
			wp = &tg.WallPaperNoFile{ID: fallbackID}
		}
		action.Wallpaper = wp
		return action
	case layerx.SymMessageActionSetMessagesTTL:
		action := &tg.MessageActionSetMessagesTTL{Period: int(m.ActionInt)}
		if m.ActionLong != 0 {
			action.SetAutoSettingFrom(m.ActionLong)
		}
		return action
	case layerx.SymMessageActionChatCreate:
		var payload struct {
			Title string  `json:"title"`
			Users []int64 `json:"users"`
		}
		if err := json.Unmarshal([]byte(m.Text), &payload); err != nil {
			return &tg.MessageActionEmpty{}
		}
		return &tg.MessageActionChatCreate{Title: payload.Title, Users: payload.Users}
	case layerx.SymMessageActionChatAddUser:
		var payload struct {
			Users []int64 `json:"users"`
		}
		if err := json.Unmarshal([]byte(m.Text), &payload); err != nil {
			return &tg.MessageActionEmpty{}
		}
		return &tg.MessageActionChatAddUser{Users: payload.Users}
	case layerx.SymMessageActionChatJoinedByLink:
		return &tg.MessageActionChatJoinedByLink{InviterID: m.ActionLong}
	case layerx.SymMessageActionChatJoinedByRequest:
		return &tg.MessageActionChatJoinedByRequest{}
	case layerx.SymMessageActionChatDeleteUser:
		return &tg.MessageActionChatDeleteUser{UserID: m.ActionLong}
	case layerx.SymMessageActionChatEditTitle:
		return &tg.MessageActionChatEditTitle{Title: m.Text}
	default:
		return &tg.MessageActionEmpty{}
	}
}

func (d *Dispatcher) messageTL(ctx context.Context, st *database.Store, m *database.Message, viewerID int64) tg.MessageClass {
	peerID := m.FromID
	if viewerID == m.FromID {
		peerID = m.ToID
	}
	var peer tg.PeerClass = &tg.PeerUser{UserID: peerID}
	if m.ToID <= -1000000000 && m.ToID > -1000000000000 {
		peer = &tg.PeerChat{ChatID: -m.ToID}
		peerID = m.ToID
	}
	if m.ServiceAction != 0 {
		svc := &tg.MessageService{
			ID:     int(m.ID),
			PeerID: peer,
			Date:   m.Date,
			Action: d.serviceActionTL(ctx, st, m, viewerID),
		}
		svc.SetOut(viewerID == m.FromID)
		svc.SetFromID(&tg.PeerUser{UserID: m.FromID})
		if m.TTLPeriod > 0 {
			svc.SetTTLPeriod(m.TTLPeriod)
		}
		if m.Reply.MsgID != 0 {
			reply := &tg.MessageReplyHeader{}
			reply.SetReplyToMsgID(int(m.Reply.MsgID))
			svc.SetReplyTo(reply)
		}
		return svc
	}
	msg := &tg.Message{
		ID:      int(m.ID),
		PeerID:  peer,
		Date:    m.Date,
		Message: m.Text,
	}
	msg.SetOut(viewerID == m.FromID)
	msg.SetFromID(&tg.PeerUser{UserID: m.FromID})
	if m.ToID <= -1000000000 && m.ToID > -1000000000000 && m.FromID != 0 {
		if rank, err := st.BasicGroupMemberRank(ctx, m.ToID, m.FromID); err == nil && rank != "" {
			msg.SetFromRank(rank)
		}
	}
	if m.Silent {
		msg.SetSilent(true)
	}
	if m.MediaKind != "" {
		if media := d.messageMediaTL(ctx, st, m.MediaKind, m.MediaID, m.MediaFlags, viewerID); media != nil {
			msg.SetMedia(media)
		}
	}
	if m.MediaKind == "" {
		ents := decodeMessageEntities(m.Entities)
		if rawURL, ok := firstPreviewURL(m.Text, ents); ok {
			var wp *tg.MessageMediaWebPage
			if card, found := d.webPreviewCardForURL(ctx, st, rawURL); found {
				if media, ok := card.media().(*tg.MessageMediaWebPage); ok {
					applyWebPagePresentation(media, m.MediaFlags)
					wp = media
				}
			} else if media := pendingWebPreview(m.Text, ents); media != nil {
				if pending, ok := media.(*tg.MessageMediaWebPage); ok {
					applyWebPagePresentation(pending, m.MediaFlags)
					wp = pending
				}
			}
			if wp != nil {
				msg.SetMedia(wp)
			}
		}
	}
	if m.GroupedID != 0 {
		msg.SetGroupedID(m.GroupedID)
	}
	if m.MediaFlags&database.MediaFlagInvert != 0 {
		msg.SetInvertMedia(true)
	}
	if m.MediaFlags&database.MediaFlagNoForwards != 0 {
		msg.SetNoforwards(true)
	}
	if ents := decodeMessageEntities(m.Entities); len(ents) > 0 {
		msg.SetEntities(ents)
	}
	if markup := replyMarkupTL(m.ReplyMarkup); markup != nil {
		msg.SetReplyMarkup(markup)
	}
	if header := d.replyHeaderTL(ctx, st, m.FromID, m.ToID, m.Reply, viewerID); header != nil {
		msg.SetReplyTo(header)
	}
	if fwd := forwardHeaderTL(m.Forward, m.FromID == viewerID && m.ToID == viewerID); fwd != nil {
		msg.SetFwdFrom(*fwd)
	}
	if m.EditDate > 0 {
		msg.SetEditDate(m.EditDate)
	}
	if m.TTLPeriod > 0 {
		msg.SetTTLPeriod(m.TTLPeriod)
	}
	pinOwner, pinPeer := viewerID, peerID
	if isBasicGroupPeerID(peerID) {
		// Basic group pins are stored once per group, not per member.
		pinOwner, pinPeer = peerID, peerID
	}
	if d.isPinned(ctx, st, pinOwner, pinPeer, m.ID) {
		msg.SetPinned(true)
	}
	return msg
}

// dialogTopPeerID returns the conversation peer of a top message. Basic group
// messages are keyed by their negative to_id regardless of the sender.
func dialogTopPeerID(viewerID int64, msg *database.Message) int64 {
	if isBasicGroupPeerID(msg.ToID) || viewerID == msg.FromID {
		return msg.ToID
	}
	return msg.FromID
}

type privateSend struct {
	text                 string
	silent               bool
	reply                database.ReplyInfo
	forward              database.MessageForward
	forwardSourceID      int64
	forwardSourcePeerID  int64
	forwardDropCaptions  bool
	forwardDropAuthor    bool
	forwardSourceGroupID int64
	randomID             int64
	date                 int
	mediaKind            string
	mediaID              int64
	mediaFlags           int
	groupedID            int64
	entities             []byte
}

func (d *Dispatcher) sendPrivateMessage(ctx context.Context, st *database.Store, viewerID int64, peer *database.User, p privateSend) (*database.Message, bool, *tg.Updates, error) {
	//newcontext
	sent, err := st.SendMessageExPts(ctx, database.SendMessageRequest{
		FromID: viewerID, ToID: peer.ID, Text: p.text, Date: p.date,
		Silent: p.silent, Reply: p.reply, Forward: p.forward, ForwardSourceID: p.forwardSourceID,
		ForwardSourcePeerID: p.forwardSourcePeerID, ForwardDropCaptions: p.forwardDropCaptions,
		ForwardDropAuthor: p.forwardDropAuthor, ForwardSourceGroupID: p.forwardSourceGroupID, RandomID: p.randomID,
		MediaKind: p.mediaKind, MediaID: p.mediaID, MediaFlags: p.mediaFlags, GroupedID: p.groupedID,
		Entities:      p.entities,
		AutoTTLAction: int(layerx.SymMessageActionSetMessagesTTL),
	})
	if err != nil {
		if errors.Is(err, database.ErrRandomIDDuplicate) {
			return nil, false, nil, authErr(500, "RANDOM_ID_DUPLICATE")
		}
		return nil, false, nil, err
	}
	msg, dup, senderPts, peerPts := sent.Message, sent.Dup, sent.SenderPts, sent.PeerPts
	autoSvc, autoFromPts, autoToPts := sent.AutoTTL, sent.AutoTTLSenderPts, sent.AutoTTLPeerPts
	d.history.invalidate(viewerID, peer.ID)
	d.history.invalidate(peer.ID, viewerID)
	d.dialogs.invalidate(viewerID)
	d.dialogs.invalidate(peer.ID)
	if !dup && p.mediaKind == "" {
		d.maybeEnqueueWebPageResolve(ctx, viewerID, peer.ID, int(msg.ID), p.text, p.entities)
	}
	me, err := st.GetUserByID(ctx, viewerID)
	if err != nil {
		return nil, false, nil, err
	}
	aliases := d.contactAliasMapFor(ctx, st, viewerID, peer.ID, viewerID)
	pts := senderPts
	if dup {
		pts, _, _, _ = st.GetUserState(ctx, viewerID)
	}
	updates := make([]tg.UpdateClass, 0, 3)
	//uploadMessageID update is only sent to the sender, not to the recipient
	if p.randomID != 0 {
		updates = append(updates, &tg.UpdateMessageID{ID: int(msg.ID), RandomID: p.randomID})
	}
	if autoSvc != nil && !dup {
		updates = append(updates, &tg.UpdateNewMessage{
			Message:  d.messageTL(ctx, st, autoSvc, viewerID),
			Pts:      autoFromPts,
			PtsCount: 1,
		})
	}
	updates = append(updates, &tg.UpdateNewMessage{Message: d.messageTL(ctx, st, msg, viewerID), Pts: pts, PtsCount: 1})
	users := d.appendReplyUsers(ctx, st, []tg.UserClass{d.userTLFor(ctx, st, contactDisplay(peer, aliases), viewerID), d.userTLFor(ctx, st, me, viewerID)}, viewerID, p.reply)
	users = d.appendForwardUsers(ctx, st, users, viewerID, *msg)
	users = d.appendContactUsers(ctx, st, users, viewerID, *msg)
	upd := &tg.Updates{
		Updates: updates,
		Users:   users,
		Chats:   []tg.ChatClass{},
		Date:    p.date,
		Seq:     0,
	}
	if !dup {
		if autoSvc != nil {
			if peer.ID == viewerID {
				d.pushMessageToExceptCurrent(ctx, st, autoSvc, viewerID, autoFromPts)
			} else {
				d.pushMessageTo(ctx, st, autoSvc, peer.ID, autoToPts)
				d.pushMessageToExceptCurrent(ctx, st, autoSvc, viewerID, autoFromPts)
			}
		}
		if peer.ID == viewerID {
			d.pushMessageToExceptCurrent(ctx, st, msg, viewerID, senderPts)
		} else {
			d.pushMessageTo(ctx, st, msg, peer.ID, peerPts)
			d.pushMessageToExceptCurrent(ctx, st, msg, viewerID, senderPts)
		}
	}
	return msg, dup, upd, nil
}

func (d *Dispatcher) sendBasicGroupMessage(ctx context.Context, st *database.Store, viewerID int64, group *database.BasicGroup, members []database.BasicGroupMember, p privateSend) (*tg.Updates, error) {
	groupID := group.ID
	mediaFlags := p.mediaFlags
	if group.NoForwards {
		mediaFlags |= database.MediaFlagNoForwards
	}
	sent, err := st.SendMessageExPts(ctx, database.SendMessageRequest{
		FromID: viewerID, ToID: groupID, Text: p.text, Date: p.date,
		Silent: p.silent, Reply: p.reply, Forward: p.forward, ForwardSourceID: p.forwardSourceID,
		ForwardSourcePeerID: p.forwardSourcePeerID, ForwardDropCaptions: p.forwardDropCaptions,
		ForwardDropAuthor: p.forwardDropAuthor, ForwardSourceGroupID: p.forwardSourceGroupID,
		RandomID:  p.randomID,
		MediaKind: p.mediaKind, MediaID: p.mediaID, MediaFlags: mediaFlags,
		GroupedID: p.groupedID, Entities: p.entities,
	})
	if err != nil {
		if errors.Is(err, database.ErrRandomIDDuplicate) {
			return nil, authErr(500, "RANDOM_ID_DUPLICATE")
		}
		return nil, err
	}
	msg := sent.Message
	d.history.invalidate(viewerID, groupID)
	d.dialogs.invalidate(viewerID)
	msgUserIDs := d.basicGroupMessageUserIDs(ctx, st, viewerID, msg)
	memberIDs := basicGroupMemberIDs(members)
	rowIDs := make([]int64, 0, len(memberIDs)+len(msgUserIDs)+1)
	rowIDs = append(rowIDs, viewerID)
	rowIDs = append(rowIDs, memberIDs...)
	rowIDs = append(rowIDs, msgUserIDs...)
	rows := d.userRowsByIDs(ctx, st, rowIDs)
	chatUsers := d.usersTLForRows(ctx, st, viewerID, rows, append([]int64{viewerID}, msgUserIDs...))
	pts := sent.SenderPts
	if sent.Dup {
		pts, _, _, _ = st.GetUserState(ctx, viewerID)
	}
	updates := make([]tg.UpdateClass, 0, 2)
	if p.randomID != 0 {
		updates = append(updates, &tg.UpdateMessageID{ID: int(msg.ID), RandomID: p.randomID})
	}
	updates = append(updates, &tg.UpdateNewMessage{Message: d.messageTL(ctx, st, msg, viewerID), Pts: pts, PtsCount: 1})
	result := &tg.Updates{Updates: updates, Users: chatUsers, Chats: []tg.ChatClass{basicGroupChatTL(group, viewerID, len(members), basicGroupMemberRole(members, viewerID))}, Date: p.date, Seq: 0}
	if !sent.Dup {
		recipientIDs := make([]int64, 0, len(members))
		for _, member := range members {
			if member.UserID != viewerID {
				recipientIDs = append(recipientIDs, member.UserID)
			}
		}
		memberPts, err := st.RecordBasicGroupMessageForUsers(ctx, recipientIDs, msg.ID, groupID, p.date)
		if err != nil {
			d.log.Warn("rpc: record basic group updates", "chat_id", groupID, "err", err)
			memberPts = make(map[int64]int, len(recipientIDs))
			for _, uid := range recipientIDs {
				if userPts, rerr := st.RecordBasicGroupMessageForUser(ctx, uid, msg.ID, groupID, p.date); rerr == nil {
					memberPts[uid] = userPts
				}
			}
		}
		for _, member := range members {
			if member.UserID == viewerID {
				continue
			}
			memberPtsValue, ok := memberPts[member.UserID]
			if !ok {
				continue
			}
			d.dialogs.invalidate(member.UserID)
			if !basicGroupMemberCan(group, members, member.UserID, database.BasicGroupBanViewMessages) {
				continue
			}
			memberID := member.UserID
			memberRole := member.Role
			ptsValue := memberPtsValue
			d.asyncPush(memberID, func() {
				pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
				defer cancel()
				recipientUsers := d.usersTLForRows(pctx, st, memberID, rows, append([]int64{memberID}, msgUserIDs...))
				d.pushToUser(memberID, &tg.Updates{
					Updates: []tg.UpdateClass{&tg.UpdateNewMessage{Message: d.messageTL(pctx, st, msg, memberID), Pts: ptsValue, PtsCount: 1}},
					Users:   recipientUsers, Chats: []tg.ChatClass{basicGroupChatTL(group, memberID, len(members), memberRole)}, Date: p.date, Seq: 0,
				})
			})
		}
	}
	return result, nil
}

func (d *Dispatcher) pushMessageTo(ctx context.Context, st *database.Store, msg *database.Message, targetID int64, pts int) {
	d.asyncPush(targetID, func() {
		pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		d.pushMessageNow(pctx, st, msg, targetID, pts)
	})
}

// which gets updates via the rpc response
func (d *Dispatcher) pushMessageToExceptCurrent(ctx context.Context, st *database.Store, msg *database.Message, targetID int64, pts int) {
	if meta, ok := presenceMetaFromContext(ctx); ok && meta.authKeyHex != "" && meta.sessionID != 0 && d.sessionPushExcept != nil {
		d.asyncPush(targetID, func() {
			pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancel()
			upd, ok := d.messagePushUpdates(pctx, st, msg, targetID, pts)
			if !ok {
				return
			}
			d.sessionPushExcept(targetID, meta.authKeyHex, meta.sessionID, upd)
		})
		return
	}
	d.pushMessageTo(ctx, st, msg, targetID, pts)
}

func (d *Dispatcher) messagePushUpdates(ctx context.Context, st *database.Store, msg *database.Message, targetID int64, pts int) (*tg.Updates, bool) {
	from, err := st.GetUserByID(ctx, msg.FromID)
	if err != nil {
		return nil, false
	}
	to, err := st.GetUserByID(ctx, msg.ToID)
	if err != nil {
		return nil, false
	}
	updates := make([]tg.UpdateClass, 0, 2)
	if msg.RandomID != 0 && targetID == msg.FromID {
		updates = append(updates, &tg.UpdateMessageID{ID: int(msg.ID), RandomID: msg.RandomID})
	}
	updates = append(updates, &tg.UpdateNewMessage{Message: d.messageTL(ctx, st, msg, targetID), Pts: pts, PtsCount: 1})
	aliases := d.contactAliasMapFor(ctx, st, targetID, msg.FromID, msg.ToID)
	users := d.appendReplyUsers(ctx, st, []tg.UserClass{d.userTLFor(ctx, st, contactDisplay(from, aliases), targetID), d.userTLFor(ctx, st, contactDisplay(to, aliases), targetID)}, targetID, msg.Reply)
	users = d.appendForwardUsers(ctx, st, users, targetID, *msg)
	users = d.appendContactUsers(ctx, st, users, targetID, *msg)
	return &tg.Updates{
		Updates: updates,
		Users:   users,
		Chats:   []tg.ChatClass{},
		Date:    msg.Date,
		Seq:     0,
	}, true
}

func (d *Dispatcher) pushMessageNow(ctx context.Context, st *database.Store, msg *database.Message, targetID int64, pts int) {
	upd, ok := d.messagePushUpdates(ctx, st, msg, targetID, pts)
	if !ok {
		return
	}
	d.pushToUser(targetID, upd)
}

// replyMarkupTL converts the persisted JSON reply markup into TL inline keyboard rows.
func replyMarkupTL(raw []byte) tg.ReplyMarkupClass {
	if len(raw) == 0 {
		return nil
	}
	var rm database.ReplyMarkup
	if err := json.Unmarshal(raw, &rm); err != nil || len(rm.Inline) == 0 {
		return nil
	}
	rows := make([]tg.KeyboardInlineButtonRow, 0, len(rm.Inline))
	for _, row := range rm.Inline {
		buttons := make([]tg.KeyboardInlineButton, 0, len(row))
		for _, b := range row {
			if b.Text == "" || b.Data == "" {
				continue
			}
			buttons = append(buttons, tg.KeyboardInlineButton{
				Text: b.Text,
				Type: &tg.InlineButtonTypeCallback{Data: []byte(b.Data)},
			})
		}
		if len(buttons) > 0 {
			rows = append(rows, tg.KeyboardInlineButtonRow{Buttons: buttons})
		}
	}
	if len(rows) == 0 {
		return nil
	}
	return &tg.ReplyInlineMarkup{Rows: rows}
}

// encodeReplyMarkup marshals an inline keyboard for storage in messages.reply_markup.
func encodeReplyMarkup(markup database.ReplyMarkup) []byte {
	if len(markup.Inline) == 0 {
		return nil
	}
	raw, err := json.Marshal(markup)
	if err != nil {
		return nil
	}
	return raw
}
