package rpc

import (
	"context"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func (d *Dispatcher) registerGroupCallScheduledHandlers() {
	if err := d.table.Add(layerx.SymPhoneStartScheduledGroupCall, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneStartScheduledGroupCallRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneStartScheduledGroupCall(ctx, req.Call)
	}); err != nil {
		d.log.Warn("rpc: register startScheduledGroupCall", "err", err)
	}
	if err := d.table.Add(layerx.SymPhoneToggleGroupCallStartSubscription, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneToggleGroupCallStartSubscriptionRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneToggleGroupCallStartSubscription(ctx, req)
	}); err != nil {
		d.log.Warn("rpc: register toggleGroupCallStartSubscription", "err", err)
	}
}

func (d *Dispatcher) onPhoneStartScheduledGroupCall(ctx context.Context, in tg.InputGroupCallClass) (layerx.Out, error) {
	scope, err := d.groupCallScopeFrom(ctx, in)
	if err != nil {
		return nil, err
	}
	if scope.call.Conference() {
		return nil, authErr(400, "GROUPCALL_INVALID")
	}
	if !scope.canManage() {
		return nil, authErr(400, "CHAT_ADMIN_REQUIRED")
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	call, changed, err := st.StartScheduledGroupCall(ctx, scope.call.ID)
	if err != nil {
		return nil, groupCallErr(err)
	}
	if !changed {
		return d.groupCallUpdateContainer(ctx, st, scope.group, scope.members, scope.userID,
			[]tg.UpdateClass{d.groupCallUpdateFor(scope.call.ChatID, call, scope.userID, true)},
			[]int64{scope.call.CreatorUserID}), nil
	}
	now := d.groupCallClockNow()
	service, ptsByUser, svcErr := st.AddBasicGroupServiceMessagePayload(ctx, scope.userID, scope.call.ChatID,
		database.ServiceActionGroupCall, groupCallServicePayload(call, 0, 0, nil), now)
	if svcErr != nil {
		d.log.Warn("scheduled group call started service message", "chat_id", scope.call.ChatID, "err", svcErr)
	} else {
		_ = st.SetGroupCallStartedMessageID(ctx, call.ID, service.ID)
	}
	d.pushGroupCallUpdate(ctx, st, scope.group, scope.members, call)
	if service != nil {
		d.pushGroupCallServiceMessage(ctx, st, scope.group, scope.members, service, ptsByUser)
	}
	updates := []tg.UpdateClass{d.groupCallUpdateFor(scope.call.ChatID, call, scope.userID, true)}
	if service != nil {
		updates = append(updates, &tg.UpdateNewMessage{Message: d.messageTL(ctx, st, service, scope.userID), Pts: ptsByUser[scope.userID], PtsCount: 1})
	}
	out := d.groupCallUpdateContainer(ctx, st, scope.group, scope.members, scope.userID, updates, []int64{scope.userID})
	if service != nil {
		out.Date = service.Date
	}
	d.history.invalidate(scope.userID, scope.call.ChatID)
	d.dialogs.invalidate(scope.userID)
	return out, nil
}

func (d *Dispatcher) onPhoneToggleGroupCallStartSubscription(ctx context.Context, req *tg.PhoneToggleGroupCallStartSubscriptionRequest) (layerx.Out, error) {
	scope, err := d.groupCallScopeFrom(ctx, req.Call)
	if err != nil {
		return nil, err
	}
	if scope.call.Conference() {
		return nil, authErr(400, "GROUPCALL_INVALID")
	}
	if !scope.call.Active() {
		return nil, authErr(400, "GROUPCALL_ALREADY_DISCARDED")
	}
	if scope.call.ScheduleDate == 0 {
		return nil, authErr(400, "GROUPCALL_INVALID")
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	if err := st.SetGroupCallScheduleSubscription(ctx, scope.call.ID, scope.userID, req.Subscribed); err != nil {
		return nil, groupCallErr(err)
	}
	call := scope.call
	call.ScheduleStartSubscribed = req.Subscribed
	update := d.groupCallUpdateFor(scope.call.ChatID, call, scope.userID, scope.canManage())
	out := d.groupCallUpdateContainer(ctx, st, scope.group, scope.members, scope.userID, []tg.UpdateClass{update}, nil)
	d.pushToUserAsync(scope.userID, out)
	return out, nil
}
