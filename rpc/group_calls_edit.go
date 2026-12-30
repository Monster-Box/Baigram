package rpc

import (
	"context"
	"errors"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/sfu"
)

func (d *Dispatcher) registerGroupCallEditHandlers() {
	add := func(sym layerx.Sym, name string, fn func(context.Context, *layerx.Mark) (layerx.Out, error)) {
		if err := d.table.Add(sym, fn); err != nil {
			d.log.Warn("rpc: register "+name, "err", err)
		}
	}
	add(layerx.SymPhoneEditGroupCallParticipant, "editGroupCallParticipant", func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneEditGroupCallParticipantRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneEditGroupCallParticipant(ctx, req)
	})
	add(layerx.SymPhoneEditGroupCallTitle, "editGroupCallTitle", func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneEditGroupCallTitleRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneEditGroupCallTitle(ctx, req)
	})
	add(layerx.SymPhoneToggleGroupCallSettings, "toggleGroupCallSettings", func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneToggleGroupCallSettingsRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneToggleGroupCallSettings(ctx, req)
	})
	add(layerx.SymPhoneInviteToGroupCall, "inviteToGroupCall", func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneInviteToGroupCallRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneInviteToGroupCall(ctx, req)
	})
	add(layerx.SymPhoneToggleGroupCallRecord, "toggleGroupCallRecord", func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneToggleGroupCallRecordRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneToggleGroupCallRecord(ctx, req)
	})
	add(layerx.SymPhoneGetGroupCallJoinAs, "getGroupCallJoinAs", func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneGetGroupCallJoinAsRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneGetGroupCallJoinAs(ctx, req)
	})
	add(layerx.SymPhoneSaveDefaultGroupCallJoinAs, "saveDefaultGroupCallJoinAs", func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneSaveDefaultGroupCallJoinAsRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneSaveDefaultGroupCallJoinAs(ctx, req)
	})
	add(layerx.SymPhoneSaveDefaultSendAs, "saveDefaultSendAs", func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneSaveDefaultSendAsRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneSaveDefaultSendAs(ctx, req)
	})
	add(layerx.SymPhoneGetGroupCallStars, "getGroupCallStars", func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneGetGroupCallStarsRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneGetGroupCallStars(ctx, req)
	})
	add(layerx.SymPhoneExportGroupCallInvite, "exportGroupCallInvite", func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneExportGroupCallInviteRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneExportGroupCallInvite(ctx, req)
	})
	add(layerx.SymPhoneJoinGroupCallPresentation, "joinGroupCallPresentation", func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneJoinGroupCallPresentationRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneJoinGroupCallPresentation(ctx, req)
	})
	add(layerx.SymPhoneLeaveGroupCallPresentation, "leaveGroupCallPresentation", func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneLeaveGroupCallPresentationRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneLeaveGroupCallPresentation(ctx, req.Call)
	})
}

func (d *Dispatcher) groupCallEmptyUpdates() *tg.Updates {
	return &tg.Updates{Updates: []tg.UpdateClass{}, Date: d.groupCallClockNow(), Seq: 0}
}

func (d *Dispatcher) groupCallParticipantTarget(currentUserID int64, peer tg.InputPeerClass) (int64, error) {
	switch v := peer.(type) {
	case *tg.InputPeerSelf:
		return currentUserID, nil
	case *tg.InputPeerUser:
		if v.UserID <= 0 {
			return 0, authErr(400, "PEER_ID_INVALID")
		}
		return v.UserID, nil
	default:
		return 0, authErr(400, "PEER_ID_INVALID")
	}
}

func (d *Dispatcher) onPhoneEditGroupCallParticipant(ctx context.Context, req *tg.PhoneEditGroupCallParticipantRequest) (layerx.Out, error) {
	scope, err := d.groupCallScopeFrom(ctx, req.Call)
	if err != nil {
		return nil, err
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	targetID, err := d.groupCallParticipantTarget(scope.userID, req.Participant)
	if err != nil {
		return nil, err
	}
	target, found, err := st.GetGroupCallParticipant(ctx, scope.call.ID, targetID)
	if err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	if !found || target.Left {
		return nil, authErr(400, "GROUPCALL_JOIN_MISSING")
	}
	switch {
	case targetID == scope.userID:
		return d.editSelfGroupCallParticipant(ctx, st, scope, req, target)
	case scope.canManage():
		return d.adminEditGroupCallParticipant(ctx, st, scope, req, target)
	default:
		return d.memberOverrideGroupCallParticipant(ctx, st, scope, req, targetID)
	}
}

func (d *Dispatcher) editSelfGroupCallParticipant(ctx context.Context, st *database.Store, scope *groupCallScope, req *tg.PhoneEditGroupCallParticipantRequest, self database.GroupCallParticipant) (layerx.Out, error) {
	update := database.GroupCallParticipantUpdate{Now: d.groupCallClockNow()}
	if raise, ok := req.GetRaiseHand(); ok {
		if raise {
			rating, err := st.NextGroupCallRaiseHandRating(ctx, scope.call.ID)
			if err != nil {
				return nil, authErr(500, "INTERNAL")
			}
			update.RaiseHandRating = &rating
		} else {
			zero := int64(0)
			update.RaiseHandRating = &zero
		}
	}
	if muted, ok := req.GetMuted(); ok {
		if self.MutedByAdmin && !muted {
			return nil, authErr(403, "GROUPCALL_FORBIDDEN")
		}
		update.Muted = &muted
	}
	videoEdit := false
	if stopped, ok := req.GetVideoStopped(); ok {
		videoEdit = true
		if state, found := decodeVideoState(self.VideoJSON); found {
			state.Active = !stopped && len(state.SourceGroups) > 0
			if !state.Active {
				state.Paused = false
			}
			raw := encodeVideoState(state)
			update.VideoJSON = &raw
		}
	}
	if paused, ok := req.GetVideoPaused(); ok {
		videoEdit = true
		if state, found := decodeVideoState(self.VideoJSON); found && state.Active {
			state.Paused = paused
			raw := encodeVideoState(state)
			update.VideoJSON = &raw
		}
	}
	if paused, ok := req.GetPresentationPaused(); ok {
		videoEdit = true
		if state, found := decodeVideoState(self.PresentationJSON); found && state.Active {
			state.Paused = paused
			raw := encodeVideoState(state)
			update.PresentationJSON = &raw
		}
	}
	mut, changed, err := st.UpdateGroupCallParticipant(ctx, scope.call.ID, scope.userID, update)
	if err != nil {
		if videoEdit {
			return d.groupCallEmptyUpdates(), nil
		}
		return nil, groupCallErr(err)
	}
	if !changed {
		if videoEdit {
			return d.groupCallEmptyUpdates(), nil
		}
		return nil, authErr(400, "GROUPCALL_NOT_MODIFIED")
	}
	group := d.groupCallMutationFanout(ctx, st, scope.group, scope.members, mut)
	return d.groupCallUpdateContainer(ctx, st, group, scope.members, scope.userID, []tg.UpdateClass{
		&tg.UpdateGroupCallParticipants{
			Call:         &tg.InputGroupCall{ID: mut.Call.ID, AccessHash: mut.Call.AccessHash},
			Participants: tgGroupCallParticipants([]database.GroupCallParticipant{mut.Participant}, scope.userID),
			Version:      mut.Call.Version,
		},
	}, []int64{scope.userID}), nil
}

func (d *Dispatcher) adminEditGroupCallParticipant(ctx context.Context, st *database.Store, scope *groupCallScope, req *tg.PhoneEditGroupCallParticipantRequest, target database.GroupCallParticipant) (layerx.Out, error) {
	update := database.GroupCallParticipantUpdate{Now: d.groupCallClockNow()}
	if muted, ok := req.GetMuted(); ok {
		mutedByAdmin := muted
		update.MutedByAdmin = &mutedByAdmin
		// An admin unmute must clear the participant's own muted flag too,
		// otherwise the stored row stays muted and the client keeps showing
		// the participant as muted.
		update.Muted = &muted
		if !muted {
			zero := int64(0)
			update.RaiseHandRating = &zero
		}
	}
	if raise, ok := req.GetRaiseHand(); ok && !raise {
		zero := int64(0)
		update.RaiseHandRating = &zero
	}
	if volume, ok := req.GetVolume(); ok {
		if volume < 1 || volume > 20000 {
			return nil, authErr(400, "USER_VOLUME_INVALID")
		}
		update.VolumeByAdmin = &volume
	}
	return d.applyGroupCallParticipantMutation(ctx, st, scope, target.UserID, update)
}

func (d *Dispatcher) memberOverrideGroupCallParticipant(ctx context.Context, st *database.Store, scope *groupCallScope, req *tg.PhoneEditGroupCallParticipantRequest, targetID int64) (layerx.Out, error) {
	ov, _, err := st.GetGroupCallParticipantOverride(ctx, scope.call.ID, scope.userID, targetID)
	if err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	changed := false
	if muted, ok := req.GetMuted(); ok {
		if ov.MutedByYou != muted {
			ov.MutedByYou = muted
			changed = true
		}
	}
	if volume, ok := req.GetVolume(); ok {
		if volume < 0 || volume > 20000 {
			return nil, authErr(400, "USER_VOLUME_INVALID")
		}
		if ov.Volume != volume {
			ov.Volume = volume
			changed = true
		}
	}
	if !changed {
		return nil, authErr(400, "GROUPCALL_NOT_MODIFIED")
	}
	clear := !ov.MutedByYou && ov.Volume == 0
	if err := st.SetGroupCallParticipantOverride(ctx, scope.call.ID, scope.userID, targetID, ov, clear); err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	target, found, err := st.GetGroupCallParticipant(ctx, scope.call.ID, targetID)
	if err != nil || !found {
		return d.groupCallEmptyUpdates(), nil
	}
	row := applyParticipantOverride(tgGroupCallParticipant(target, scope.userID), ov)
	update := &tg.UpdateGroupCallParticipants{
		Call:         &tg.InputGroupCall{ID: scope.call.ID, AccessHash: scope.call.AccessHash},
		Participants: []tg.GroupCallParticipant{row},
		Version:      scope.call.Version,
	}
	out := d.groupCallUpdateContainer(ctx, st, scope.group, scope.members, scope.userID, []tg.UpdateClass{update}, []int64{targetID})
	d.pushToUserAsync(scope.userID, out)
	return out, nil
}

func (d *Dispatcher) applyGroupCallParticipantMutation(ctx context.Context, st *database.Store, scope *groupCallScope, targetID int64, update database.GroupCallParticipantUpdate) (layerx.Out, error) {
	mut, changed, err := st.UpdateGroupCallParticipant(ctx, scope.call.ID, targetID, update)
	if err != nil {
		return nil, groupCallErr(err)
	}
	if !changed {
		return nil, authErr(400, "GROUPCALL_NOT_MODIFIED")
	}
	group := d.groupCallMutationFanout(ctx, st, scope.group, scope.members, mut)
	return d.groupCallUpdateContainer(ctx, st, group, scope.members, scope.userID, []tg.UpdateClass{
		&tg.UpdateGroupCallParticipants{
			Call:         &tg.InputGroupCall{ID: mut.Call.ID, AccessHash: mut.Call.AccessHash},
			Participants: tgGroupCallParticipants([]database.GroupCallParticipant{mut.Participant}, scope.userID),
			Version:      mut.Call.Version,
		},
	}, []int64{targetID}), nil
}

func (d *Dispatcher) onPhoneEditGroupCallTitle(ctx context.Context, req *tg.PhoneEditGroupCallTitleRequest) (layerx.Out, error) {
	scope, err := d.groupCallScopeFrom(ctx, req.Call)
	if err != nil {
		return nil, err
	}
	if !scope.canManage() {
		return nil, authErr(400, "CHAT_ADMIN_REQUIRED")
	}
	title, valid := normalizeGroupCallTitle(req.Title)
	if !valid || title == "" {
		return nil, authErr(400, "TITLE_INVALID")
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	call, _, err := st.SetGroupCallTitle(ctx, scope.call.ID, title)
	if err != nil {
		return nil, groupCallErr(err)
	}
	d.pushGroupCallUpdate(ctx, st, scope.group, scope.members, call)
	return d.groupCallUpdateContainer(ctx, st, scope.group, scope.members, scope.userID,
		[]tg.UpdateClass{d.groupCallUpdateFor(scope.call.ChatID, call, scope.userID, true)},
		[]int64{scope.call.CreatorUserID}), nil
}

func (d *Dispatcher) onPhoneToggleGroupCallSettings(ctx context.Context, req *tg.PhoneToggleGroupCallSettingsRequest) (layerx.Out, error) {
	scope, err := d.groupCallScopeFrom(ctx, req.Call)
	if err != nil {
		return nil, err
	}
	if !scope.canManage() {
		return nil, authErr(400, "CHAT_ADMIN_REQUIRED")
	}
	joinMuted, hasJoinMuted := req.GetJoinMuted()
	resetInviteHash := req.GetResetInviteHash()
	messagesEnabled, hasMessagesEnabled := req.GetMessagesEnabled()
	paidStars, hasPaidStars := req.GetSendPaidMessagesStars()
	if !hasJoinMuted && !resetInviteHash && !hasMessagesEnabled && !hasPaidStars {
		return nil, authErr(400, "GROUPCALL_NOT_MODIFIED")
	}
	if hasPaidStars && paidStars < 0 {
		return nil, authErr(400, "STARS_AMOUNT_INVALID")
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	call := scope.call
	changed := false
	if resetInviteHash {
		rotated, err := d.resetGroupCallInvite(ctx, st, scope)
		if err != nil {
			return nil, err
		}
		call = rotated
		changed = true
	}
	if hasJoinMuted {
		updated, mutedChanged, err := st.SetGroupCallJoinMuted(ctx, call.ID, joinMuted)
		if err != nil {
			return nil, groupCallErr(err)
		}
		if mutedChanged {
			call = updated
			changed = true
		}
	}
	if hasMessagesEnabled {
		updated, enabledChanged, err := st.SetGroupCallMessagesEnabled(ctx, call.ID, messagesEnabled)
		if err != nil {
			return nil, groupCallErr(err)
		}
		if enabledChanged {
			call = updated
			changed = true
		}
	}
	if hasPaidStars {
		updated, starsChanged, err := st.SetGroupCallSendPaidMessagesStars(ctx, call.ID, paidStars)
		if err != nil {
			return nil, groupCallErr(err)
		}
		if starsChanged {
			call = updated
			changed = true
		}
	}
	if !changed {
		return nil, authErr(400, "GROUPCALL_NOT_MODIFIED")
	}
	d.pushGroupCallUpdate(ctx, st, scope.group, scope.members, call)
	return d.groupCallUpdateContainer(ctx, st, scope.group, scope.members, scope.userID,
		[]tg.UpdateClass{d.groupCallUpdateFor(scope.call.ChatID, call, scope.userID, true)},
		[]int64{scope.call.CreatorUserID}), nil
}

// resetGroupCallInvite invalidates the call's current invite link. Conference
// calls rotate their slug; group calls rotate the group's default invite link,
// which is the link exported for the call.
func (d *Dispatcher) resetGroupCallInvite(ctx context.Context, st *database.Store, scope *groupCallScope) (database.GroupCall, error) {
	if scope.call.Conference() {
		slug, err := randomConferenceSlug()
		if err != nil {
			return database.GroupCall{}, authErr(500, "INTERNAL")
		}
		call, err := st.RotateConferenceInviteSlug(ctx, scope.call.ID, slug, conferenceInviteLink(slug))
		if err != nil {
			return database.GroupCall{}, groupCallErr(err)
		}
		return call, nil
	}
	now := int(d.groupCallClockNow())
	newKey, err := database.NewBasicGroupInviteKey()
	if err != nil {
		return database.GroupCall{}, authErr(500, "INTERNAL")
	}
	invite, err := st.GetBasicGroupDefaultInvite(ctx, scope.call.ChatID)
	if err != nil {
		return database.GroupCall{}, authErr(500, "INTERNAL")
	}
	if invite == nil {
		if err := st.CreateBasicGroupInvite(ctx, scope.userID, scope.call.ChatID, database.BasicGroupInvite{
			Key: newKey, CreatedAt: now,
		}); err != nil {
			return database.GroupCall{}, basicGroupError(err)
		}
		return scope.call, nil
	}
	if _, _, err := st.RevokeBasicGroupInviteWithReplacement(ctx, scope.userID, scope.call.ChatID, invite.Key, newKey, now); err != nil {
		return database.GroupCall{}, basicGroupError(err)
	}
	return scope.call, nil
}

func (d *Dispatcher) onPhoneInviteToGroupCall(ctx context.Context, req *tg.PhoneInviteToGroupCallRequest) (layerx.Out, error) {
	scope, err := d.groupCallScopeFrom(ctx, req.Call)
	if err != nil {
		return nil, err
	}
	if scope.call.Conference() {
		return nil, authErr(404, "NOT_FOUND")
	}
	if len(req.Users) == 0 || len(req.Users) > maxInviteToGroupCallUsers {
		return nil, authErr(400, "LIMIT_INVALID")
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	targetIDs := make([]int64, 0, len(req.Users))
	for _, in := range req.Users {
		u, err := resolveUserRef(ctx, st, in, scope.userID)
		if err != nil {
			return nil, err
		}
		if u == nil || u.ID == 0 {
			return nil, authErr(400, "USER_ID_INVALID")
		}
		if basicGroupMemberRole(scope.members, u.ID) == "" {
			return nil, authErr(400, "USER_NOT_PARTICIPANT")
		}
		targetIDs = append(targetIDs, u.ID)
	}
	now := d.groupCallClockNow()
	service, ptsByUser, err := st.AddBasicGroupServiceMessagePayload(ctx, scope.userID, scope.call.ChatID,
		database.ServiceActionInviteToGroupCall, groupCallServicePayload(scope.call, 0, 0, targetIDs), now)
	if err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	d.pushGroupCallServiceMessage(ctx, st, scope.group, scope.members, service, ptsByUser)
	updates := []tg.UpdateClass{&tg.UpdateNewMessage{Message: d.messageTL(ctx, st, service, scope.userID), Pts: ptsByUser[scope.userID], PtsCount: 1}}
	out := d.groupCallUpdateContainer(ctx, st, scope.group, scope.members, scope.userID, updates, append([]int64{scope.userID}, targetIDs...))
	out.Date = service.Date
	d.history.invalidate(scope.userID, scope.call.ChatID)
	d.dialogs.invalidate(scope.userID)
	return out, nil
}

func (d *Dispatcher) onPhoneToggleGroupCallRecord(ctx context.Context, req *tg.PhoneToggleGroupCallRecordRequest) (layerx.Out, error) {
	scope, err := d.groupCallScopeFrom(ctx, req.Call)
	if err != nil {
		return nil, err
	}
	if !scope.canManage() {
		return nil, authErr(400, "CHAT_ADMIN_REQUIRED")
	}
	if rawTitle, present := req.GetTitle(); present {
		if _, valid := normalizeGroupCallTitle(rawTitle); !valid {
			return nil, authErr(400, "TITLE_INVALID")
		}
	}
	startDate := 0
	videoActive := false
	if req.Start {
		startDate = d.groupCallClockNow()
		videoActive = req.Video
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	call, changed, err := st.SetGroupCallRecording(ctx, scope.call.ID, startDate, videoActive)
	if err != nil {
		return nil, groupCallErr(err)
	}
	if changed {
		d.pushGroupCallUpdate(ctx, st, scope.group, scope.members, call)
	}
	return d.groupCallUpdateContainer(ctx, st, scope.group, scope.members, scope.userID,
		[]tg.UpdateClass{d.groupCallUpdateFor(scope.call.ChatID, call, scope.userID, scope.canManage())},
		[]int64{scope.userID}), nil
}

func (d *Dispatcher) onPhoneGetGroupCallJoinAs(ctx context.Context, req *tg.PhoneGetGroupCallJoinAsRequest) (layerx.Out, error) {
	userID, err := requireUser(ctx)
	if err != nil {
		return nil, err
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	out := &tg.PhoneJoinAsPeers{
		Peers: []tg.PeerClass{&tg.PeerUser{UserID: userID}},
		Chats: []tg.ChatClass{},
		Users: d.groupCallUsers(ctx, st, userID, []int64{userID}),
	}
	chatID, ok := basicGroupPeerID(req.Peer)
	if !ok {
		return out, nil
	}
	group, members, err := st.GetBasicGroup(ctx, userID, chatID)
	if err != nil {
		return out, nil
	}
	role := basicGroupMemberRole(members, userID)
	if role == "owner" || role == "admin" {
		out.Peers = append(out.Peers, &tg.PeerChat{ChatID: -group.ID})
		out.Chats = append(out.Chats, d.groupCallChatForViewer(group, members, userID))
	}
	return out, nil
}

func (d *Dispatcher) onPhoneSaveDefaultGroupCallJoinAs(ctx context.Context, req *tg.PhoneSaveDefaultGroupCallJoinAsRequest) (layerx.Out, error) {
	userID, err := requireUser(ctx)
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
	group, members, err := st.GetBasicGroup(ctx, userID, chatID)
	if err != nil {
		return nil, authErr(400, "PEER_ID_INVALID")
	}
	role := basicGroupMemberRole(members, userID)
	isAdmin := role == "owner" || role == "admin"
	switch v := req.JoinAs.(type) {
	case *tg.InputPeerSelf:
		if err := st.SaveGroupCallDefaultJoinAs(ctx, userID, chatID, "user", userID); err != nil {
			return nil, authErr(500, "INTERNAL")
		}
	case *tg.InputPeerUser:
		if v.UserID != userID {
			return nil, authErr(400, "JOIN_AS_PEER_INVALID")
		}
		if err := st.SaveGroupCallDefaultJoinAs(ctx, userID, chatID, "user", userID); err != nil {
			return nil, authErr(500, "INTERNAL")
		}
	case *tg.InputPeerChat:
		if !isAdmin || v.ChatID != -group.ID {
			return nil, authErr(400, "JOIN_AS_PEER_INVALID")
		}
		if err := st.SaveGroupCallDefaultJoinAs(ctx, userID, chatID, "chat", group.ID); err != nil {
			return nil, authErr(500, "INTERNAL")
		}
	default:
		return nil, authErr(400, "JOIN_AS_PEER_INVALID")
	}
	return &tg.BoolTrue{}, nil
}

func (d *Dispatcher) onPhoneSaveDefaultSendAs(ctx context.Context, req *tg.PhoneSaveDefaultSendAsRequest) (layerx.Out, error) {
	scope, err := d.groupCallScopeFrom(ctx, req.Call)
	if err != nil {
		return nil, err
	}
	if scope.call.Conference() || scope.group == nil {
		return nil, authErr(400, "GROUPCALL_INVALID")
	}
	switch v := req.SendAs.(type) {
	case *tg.InputPeerSelf:
		return &tg.BoolTrue{}, nil
	case *tg.InputPeerUser:
		if v.UserID != scope.userID {
			return nil, authErr(400, "SEND_AS_PEER_INVALID")
		}
		return &tg.BoolTrue{}, nil
	case *tg.InputPeerChat:
		if scope.canManage() && v.ChatID == -scope.group.ID {
			return &tg.BoolTrue{}, nil
		}
	}
	return nil, authErr(400, "SEND_AS_PEER_INVALID")
}

func (d *Dispatcher) onPhoneGetGroupCallStars(ctx context.Context, req *tg.PhoneGetGroupCallStarsRequest) (layerx.Out, error) {
	if _, err := d.groupCallScopeFrom(ctx, req.Call); err != nil {
		return nil, err
	}
	return &tg.PhoneGroupCallStars{
		TopDonors: []tg.GroupCallDonor{},
		Chats:     []tg.ChatClass{},
		Users:     []tg.UserClass{},
	}, nil
}

func (d *Dispatcher) onPhoneExportGroupCallInvite(ctx context.Context, req *tg.PhoneExportGroupCallInviteRequest) (layerx.Out, error) {
	scope, err := d.groupCallScopeFrom(ctx, req.Call)
	if err != nil {
		return nil, err
	}
	if !scope.call.Active() {
		return nil, authErr(400, "GROUPCALL_INVALID")
	}
	if scope.call.Conference() {
		link := scope.call.InviteLink
		if slug := scope.call.InviteSlug; slug != "" {
			link = conferenceInviteLink(slug)
		}
		if link == "" {
			return nil, authErr(400, "GROUPCALL_INVALID")
		}
		return &tg.PhoneExportedGroupCallInvite{Link: link}, nil
	}
	if scope.group == nil {
		return nil, authErr(400, "GROUPCALL_INVALID")
	}
	if !basicGroupMemberCan(scope.group, scope.members, scope.userID, database.BasicGroupBanInviteUsers) {
		return nil, authErr(403, "CHAT_WRITE_FORBIDDEN")
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	invite, err := st.GetBasicGroupDefaultInvite(ctx, scope.call.ChatID)
	if err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	if invite == nil {
		return nil, authErr(403, "PUBLIC_CHANNEL_MISSING")
	}
	return &tg.PhoneExportedGroupCallInvite{Link: inviteLink(invite.Key)}, nil
}

func (d *Dispatcher) onPhoneJoinGroupCallPresentation(ctx context.Context, req *tg.PhoneJoinGroupCallPresentationRequest) (layerx.Out, error) {
	scope, err := d.groupCallScopeFrom(ctx, req.Call)
	if err != nil {
		return nil, err
	}
	if !scope.call.Active() {
		return nil, authErr(400, "GROUPCALL_ALREADY_DISCARDED")
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	self, found, err := st.GetGroupCallParticipant(ctx, scope.call.ID, scope.userID)
	if err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	if !found || self.Left {
		return nil, authErr(400, "GROUPCALL_JOIN_MISSING")
	}
	offer, ssrc, err := parseGroupCallJoinPayload(req.Params.Data)
	if err != nil {
		return nil, authErr(400, "GROUPCALL_INVALID")
	}
	endpoint := groupCallEndpointID(sfu.EndpointPresentation, offer.AudioSSRC)
	state := participantVideoState{
		Endpoint:     endpoint,
		SourceGroups: groupCallSsrcGroupsFromOffer(offer),
		Active:       true,
		AudioSource:  ssrc,
	}
	sfuService := d.sfuService()
	answer, err := sfuService.Join(ctx, scope.call.ID, scope.userID, sfu.EndpointPresentation, offer)
	if err != nil {
		d.log.Warn("group call presentation sfu join", "call_id", scope.call.ID, "err", err)
		return nil, authErr(500, "INTERNAL")
	}
	raw := encodeVideoState(state)
	update := database.GroupCallParticipantUpdate{PresentationJSON: &raw, Now: d.groupCallClockNow()}
	mut, changed, err := st.UpdateGroupCallParticipant(ctx, scope.call.ID, scope.userID, update)
	if err != nil {
		_ = sfuService.Leave(ctx, scope.call.ID, scope.userID, sfu.EndpointPresentation)
		return nil, groupCallErr(err)
	}
	params, err := buildGroupCallConnectionParams(answer, endpoint)
	if err != nil {
		_ = sfuService.Leave(ctx, scope.call.ID, scope.userID, sfu.EndpointPresentation)
		return nil, authErr(500, "INTERNAL")
	}
	group := scope.group
	if changed {
		group = d.groupCallMutationFanout(ctx, st, scope.group, scope.members, mut)
	} else {
		mut = database.GroupCallMutation{Call: scope.call, Participant: self}
	}
	out := d.groupCallUpdateContainer(ctx, st, group, scope.members, scope.userID, []tg.UpdateClass{
		&tg.UpdateGroupCallParticipants{
			Call:         &tg.InputGroupCall{ID: mut.Call.ID, AccessHash: mut.Call.AccessHash},
			Participants: tgGroupCallParticipants([]database.GroupCallParticipant{mut.Participant}, scope.userID),
			Version:      mut.Call.Version,
		},
	}, []int64{scope.userID})
	conn := &tg.UpdateGroupCallConnection{Params: tg.DataJSON{Data: params}}
	conn.SetPresentation(true)
	out.Updates = append(out.Updates, conn)
	return out, nil
}

func (d *Dispatcher) onPhoneLeaveGroupCallPresentation(ctx context.Context, call tg.InputGroupCallClass) (layerx.Out, error) {
	scope, err := d.groupCallScopeFrom(ctx, call)
	if err != nil {
		return nil, err
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	_ = d.sfuService().Leave(ctx, scope.call.ID, scope.userID, sfu.EndpointPresentation)
	idempotentSnapshot := func() (layerx.Out, error) {
		return d.groupCallUpdateContainer(ctx, st, scope.group, scope.members, scope.userID,
			[]tg.UpdateClass{d.groupCallUpdateFor(scope.call.ChatID, scope.call, scope.userID, scope.canManage())},
			[]int64{scope.call.CreatorUserID}), nil
	}
	self, found, err := st.GetGroupCallParticipant(ctx, scope.call.ID, scope.userID)
	if err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	if !found || self.Left || len(self.PresentationJSON) == 0 {
		return idempotentSnapshot()
	}
	empty := []byte(nil)
	mut, changed, err := st.UpdateGroupCallParticipant(ctx, scope.call.ID, scope.userID,
		database.GroupCallParticipantUpdate{PresentationJSON: &empty, Now: d.groupCallClockNow()})
	if err != nil {
		if errors.Is(err, database.ErrGroupCallNotJoined) || errors.Is(err, database.ErrGroupCallDiscarded) {
			return idempotentSnapshot()
		}
		return nil, groupCallErr(err)
	}
	if !changed {
		mut = database.GroupCallMutation{Call: scope.call, Participant: self}
	}
	group := scope.group
	if changed {
		group = d.groupCallMutationFanout(ctx, st, scope.group, scope.members, mut)
	}
	return d.groupCallUpdateContainer(ctx, st, group, scope.members, scope.userID, []tg.UpdateClass{
		&tg.UpdateGroupCallParticipants{
			Call:         &tg.InputGroupCall{ID: mut.Call.ID, AccessHash: mut.Call.AccessHash},
			Participants: tgGroupCallParticipants([]database.GroupCallParticipant{mut.Participant}, scope.userID),
			Version:      mut.Call.Version,
		},
	}, []int64{scope.userID}), nil
}
