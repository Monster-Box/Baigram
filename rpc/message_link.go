package rpc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func registerMessageLinkHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymChannelsExportMessageLink, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.ChannelsExportMessageLinkRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onChannelsExportMessageLink(ctx, req)
	}); err != nil {
		d.log.Warn("rpc: register exportMessageLink", "err", err)
	}
}

// messageLinkChannelID returns the positive client-facing basic group chat id
// addressed by an input channel peer.
func messageLinkChannelID(channel tg.InputChannelClass) (int64, bool) {
	var id int64
	switch v := channel.(type) {
	case *tg.InputChannel:
		if v == nil {
			return 0, false
		}
		id = v.ChannelID
	case *tg.InputChannelFromMessage:
		if v == nil {
			return 0, false
		}
		id = v.ChannelID
	default:
		return 0, false
	}
	groupID, ok := basicGroupLocalID(id)
	if !ok {
		return 0, false
	}
	return -groupID, true
}

func (d *Dispatcher) onChannelsExportMessageLink(ctx context.Context, req *tg.ChannelsExportMessageLinkRequest) (layerx.Out, error) {
	viewerID, err := requireUser(ctx)
	if err != nil {
		return nil, err
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	chatID, ok := messageLinkChannelID(req.Channel)
	if !ok {
		return nil, authErr(400, "CHANNEL_INVALID")
	}
	groupID, _ := basicGroupLocalID(chatID)
	if _, _, err := st.GetBasicGroup(ctx, viewerID, groupID); err != nil {
		switch {
		case errors.Is(err, database.ErrBasicGroupNotFound), errors.Is(err, database.ErrBasicGroupNotMember), errors.Is(err, database.ErrBasicGroupPermission):
			return nil, authErr(400, "CHANNEL_PRIVATE")
		default:
			return nil, err
		}
	}
	if req.ID <= 0 || req.ID > math.MaxInt32 {
		return nil, authErr(400, "MESSAGE_ID_INVALID")
	}
	msg, err := st.GetMessageInConv(ctx, viewerID, groupID, int64(req.ID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, authErr(400, "MESSAGE_ID_INVALID")
	}
	if err != nil {
		return nil, err
	}
	if msg.ServiceAction != 0 {
		return nil, authErr(400, "MESSAGE_ID_INVALID")
	}
	link := fmt.Sprintf("https://t.me/c/%d/%d", chatID, req.ID)
	return &tg.ExportedMessageLink{Link: link, HTML: link}, nil
}
