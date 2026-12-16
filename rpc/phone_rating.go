package rpc

import (
	"context"

	"github.com/Monster-Box/Baigram/database"
)

func (d *Dispatcher) recordCallRating(ctx context.Context, st *database.Store, userID, callID, accessHash int64, rating int, comment string, userInitiative bool) error {
	callerID, calleeID := int64(0), int64(0)
	var video bool
	var duration, callDate int
	if snap, found := d.calls.Snapshot(ctx, callID, accessHash); found {
		if !snap.Ended() || snap.StartDate == 0 || !snap.Involves(userID) {
			return authErr(400, "CALL_PEER_INVALID")
		}
		callerID, calleeID = snap.AdminID, snap.ParticipantID
		video, duration, callDate = snap.Video, snap.Duration, snap.StartDate
	} else {
		rec, ok, err := st.FindCallRecord(ctx, callID, accessHash)
		if err != nil {
			return authErr(500, "INTERNAL")
		}
		if !ok || rec.StartDate == 0 || (userID != rec.CallerID && userID != rec.CalleeID) {
			return authErr(400, "CALL_PEER_INVALID")
		}
		callerID, calleeID = rec.CallerID, rec.CalleeID
		video, duration, callDate = rec.Video, rec.Duration, rec.StartDate
	}
	peerID := callerID
	if userID == callerID {
		peerID = calleeID
	}
	if err := st.SaveCallRating(ctx, database.CallRating{
		CallID:         callID,
		UserID:         userID,
		PeerID:         peerID,
		Rating:         rating,
		Comment:        comment,
		UserInitiative: userInitiative,
		Video:          video,
		Duration:       duration,
		CallDate:       callDate,
	}); err != nil {
		return authErr(500, "INTERNAL")
	}
	return nil
}
