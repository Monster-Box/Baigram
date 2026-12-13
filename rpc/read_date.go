package rpc

import (
	"context"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
)

func registerReadDateHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymMessagesGetOutboxReadDate, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesGetOutboxReadDateRequest)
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
		if req.MsgID <= 0 {
			return nil, authErr(400, "MESSAGE_ID_INVALID")
		}
		peer, err := resolvePeerUser(ctx, st, req.Peer, viewerID)
		if err != nil {
			return nil, err
		}
		date, found, err := st.OutboxReadDate(ctx, viewerID, peer.ID, int64(req.MsgID))
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, authErr(400, "MESSAGE_ID_INVALID")
		}
		if date == 0 {
			return nil, authErr(400, "MESSAGE_NOT_READ_YET")
		}
		return &tg.OutboxReadDate{Date: date}, nil
	}); err != nil {
		d.log.Warn("rpc: register getOutboxReadDate", "err", err)
	}
}
