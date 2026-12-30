package rpc

import (
	"context"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/phone"
)

const (
	phoneActionPhoneCall     = 2
	phoneActionReasonShift   = 1
	phoneActionReasonMask    = 0xF
	phoneActionDurationShift = 5
	phoneActionMaxDuration   = (1 << (31 - phoneActionDurationShift)) - 1
)

func phoneDiscardReasonCode(reason phone.DiscardReason) uint32 {
	switch reason {
	case phone.DiscardReasonMissed:
		return 1
	case phone.DiscardReasonDisconnect:
		return 2
	case phone.DiscardReasonHangup:
		return 3
	case phone.DiscardReasonBusy:
		return 4
	case phone.DiscardReasonMigrateConference:
		return 5
	default:
		return 3
	}
}

func phoneDiscardReasonFromCode(code uint32) phone.DiscardReason {
	switch code {
	case 1:
		return phone.DiscardReasonMissed
	case 2:
		return phone.DiscardReasonDisconnect
	case 4:
		return phone.DiscardReasonBusy
	case 5:
		return phone.DiscardReasonMigrateConference
	default:
		return phone.DiscardReasonHangup
	}
}

func encodePhoneCallServiceAction(call phone.Call) int32 {
	duration := call.Duration
	if duration < 0 {
		duration = 0
	}
	if duration > phoneActionMaxDuration {
		duration = phoneActionMaxDuration
	}
	code := phoneDiscardReasonCode(call.DiscardReason) & phoneActionReasonMask
	var flags uint32
	if call.Video {
		flags |= 1
	}
	flags |= code << phoneActionReasonShift
	flags |= uint32(duration) << phoneActionDurationShift
	return int32(flags)
}

func decodePhoneCallServiceAction(actionInt int32, callID int64) *tg.MessageActionPhoneCall {
	flags := uint32(actionInt)
	video := flags&1 != 0
	reason := phoneDiscardReasonFromCode((flags >> phoneActionReasonShift) & phoneActionReasonMask)
	duration := int((flags >> phoneActionDurationShift) & phoneActionMaxDuration)
	out := &tg.MessageActionPhoneCall{
		Video:  video,
		CallID: callID,
	}
	if tlReason := tgPhoneCallDiscardReason(reason); tlReason != nil {
		out.SetReason(tlReason)
	}
	if duration > 0 {
		out.SetDuration(duration)
	}
	return out
}

func (d *Dispatcher) sendPhoneCallServiceMessage(ctx context.Context, st *database.Store, call phone.Call) {
	if st == nil || !call.Ended() || call.AdminID == 0 || call.ParticipantID == 0 {
		return
	}
	rec := database.CallRecord{
		CallID:     call.ID,
		AccessHash: call.AccessHash,
		CallerID:   call.AdminID,
		CalleeID:   call.ParticipantID,
		Video:      call.Video,
		Duration:   call.Duration,
		Date:       call.Date,
		StartDate:  call.StartDate,
		EndedAt:    int64(call.DiscardedAt),
	}
	saveCtx := context.WithoutCancel(ctx)
	var recErr error
	for attempt := 0; attempt < 3; attempt++ {
		recErr = st.SaveCallRecord(saveCtx, rec)
		if recErr == nil {
			break
		}
		if attempt < 2 {
			time.Sleep(time.Duration(attempt+1) * 25 * time.Millisecond)
		}
	}
	if recErr != nil {
		d.log.Error("phone call record", "call_id", call.ID, "err", recErr)
	}
	msg, senderPts, receiverPts, err := st.AddServiceMessageEx(ctx, database.ServiceMessageRequest{
		FromID:     call.AdminID,
		ToID:       call.ParticipantID,
		Action:     phoneActionPhoneCall,
		ActionInt:  encodePhoneCallServiceAction(call),
		ActionLong: call.ID,
		Date:       int(time.Now().Unix()),
	})
	if err != nil {
		d.log.Warn("phone call service message", "call_id", call.ID, "err", err)
		return
	}
	d.history.invalidate(call.AdminID, call.ParticipantID)
	d.history.invalidate(call.ParticipantID, call.AdminID)
	d.dialogs.invalidate(call.AdminID)
	d.dialogs.invalidate(call.ParticipantID)
	pushCtx := context.WithoutCancel(ctx)
	d.pushMessageTo(pushCtx, st, msg, call.AdminID, senderPts)
	d.pushMessageTo(pushCtx, st, msg, call.ParticipantID, receiverPts)
}

const maxPhoneCallHistoryDeleteBatch = 500

func registerPhoneCallHistoryHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymMessagesDeletePhoneCallHistory, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesDeletePhoneCallHistoryRequest)
		if !ok || req == nil {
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
		total, msgs, err := st.SearchPhoneCallMessages(ctx, viewerID, 0, "", false, 0, 0, 0, 0, maxPhoneCallHistoryDeleteBatch)
		if err != nil {
			return nil, authErr(500, "INTERNAL")
		}
		if len(msgs) == 0 {
			pts, _, _, _ := st.GetUserState(ctx, viewerID)
			return &tg.MessagesAffectedFoundMessages{Pts: pts, Messages: []int{}}, nil
		}
		ids := make([]int64, 0, len(msgs))
		for i := range msgs {
			ids = append(ids, msgs[i].ID)
		}
		now := int(time.Now().Unix())
		res, err := st.DeleteMessagesTx(ctx, viewerID, ids, req.Revoke, now)
		if err != nil {
			return nil, authErr(500, "INTERNAL")
		}
		if len(res.Deleted) == 0 {
			pts, _, _, _ := st.GetUserState(ctx, viewerID)
			return &tg.MessagesAffectedFoundMessages{Pts: pts, Messages: []int{}}, nil
		}
		deletedIDs := make([]int, 0, len(res.Deleted))
		for _, id := range res.Deleted {
			deletedIDs = append(deletedIDs, int(id))
		}
		actorDeletePts := res.DeletePts[viewerID]
		if actorDeletePts == 0 {
			actorDeletePts = res.LastPts[viewerID]
		}
		actorCorrections := 0
		for _, c := range res.ReadCorrections {
			if c.UserID == viewerID {
				actorCorrections++
			}
		}
		actorFinalPts := res.LastPts[viewerID]
		d.pushDeleteUpdatesToUser(ctx, st, viewerID, deletedIDs, actorDeletePts, now)
		for _, p := range res.Peers {
			d.history.invalidate(viewerID, p)
			d.history.invalidate(p, viewerID)
			d.dialogs.invalidate(p)
			if req.Revoke {
				pts, ok := res.DeletePts[p]
				if !ok {
					pts = res.LastPts[p]
				}
				if pts > 0 {
					d.pushDeleteUpdatesToUser(ctx, st, p, deletedIDs, pts, now)
				}
			}
		}
		for _, c := range res.ReadCorrections {
			d.history.invalidate(c.UserID, c.PeerID)
			d.history.invalidate(c.PeerID, c.UserID)
			d.dialogs.invalidate(c.UserID)
			d.pushReadInboxUpdateToUser(ctx, st, c.UserID, c.PeerID, int64(c.MaxID), c.Pts, now)
		}
		d.dialogs.invalidate(viewerID)
		if actorFinalPts == 0 {
			actorFinalPts, _, _, _ = st.GetUserState(ctx, viewerID)
		}
		offset := 0
		if total > len(ids) {
			offset = total - len(ids)
		}
		return &tg.MessagesAffectedFoundMessages{
			Pts:      actorFinalPts,
			PtsCount: len(deletedIDs) + actorCorrections,
			Offset:   offset,
			Messages: deletedIDs,
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register deletePhoneCallHistory", "err", err)
	}
}
