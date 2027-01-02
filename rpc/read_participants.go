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

const (
	readMarkSizeThreshold = 100
	readMarkExpirePeriod  = database.BasicGroupReadMarkExpireSeconds
)

// registerReadParticipantsHandler implements messages.getMessageReadParticipants
// for basic groups with at most chat_read_mark_size_threshold members. Read
// receipts older than chat_read_mark_expire_period are reported as MSG_TOO_OLD.
func registerReadParticipantsHandler(d *Dispatcher) {
	if err := d.table.Add(layerx.SymMessagesGetMessageReadParticipants, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesGetMessageReadParticipantsRequest)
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
		group, members, err := resolveBasicGroup(ctx, st, viewerID, req.Peer)
		if err != nil {
			return nil, authErr(400, "PEER_ID_INVALID")
		}
		if group == nil {
			return nil, authErr(400, "PEER_ID_INVALID")
		}
		if !basicGroupMemberCan(group, members, viewerID, database.BasicGroupBanViewMessages) {
			return nil, authErr(400, "PEER_ID_INVALID")
		}
		if req.MsgID <= 0 {
			return nil, authErr(400, "MSG_ID_INVALID")
		}
		if len(members) > readMarkSizeThreshold {
			return nil, authErr(400, "CHAT_TOO_BIG")
		}
		msg, err := st.GetVisibleMessage(ctx, viewerID, int64(req.MsgID))
		if errors.Is(err, sql.ErrNoRows) {
			return nil, authErr(400, "MSG_ID_INVALID")
		}
		if err != nil {
			return nil, err
		}
		if msg.ToID != group.ID {
			return nil, authErr(400, "MSG_ID_INVALID")
		}
		now := int(time.Now().Unix())
		if msg.Date <= 0 || now-msg.Date > readMarkExpirePeriod {
			return nil, authErr(400, "MSG_TOO_OLD")
		}
		parts, err := st.BasicGroupReadParticipants(ctx, group.ID, msg.ID, msg.FromID, msg.Date)
		if err != nil {
			return nil, err
		}
		elems := make([]tg.ReadParticipantDate, 0, len(parts))
		for _, p := range parts {
			elems = append(elems, tg.ReadParticipantDate{UserID: p.UserID, Date: p.Date})
		}
		return &tg.ReadParticipantDateVector{Elems: elems}, nil
	}); err != nil {
		d.log.Warn("rpc: register getMessageReadParticipants", "err", err)
	}
}
