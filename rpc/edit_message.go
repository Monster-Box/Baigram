package rpc

import (
	"context"
	"database/sql"
	"errors"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func webPageEditFlags(req *tg.MessagesEditMessageRequest, setText bool) database.MessageEditFlags {
	var flags database.MessageEditFlags
	wp, webPageMedia := req.Media.(*tg.InputMediaWebPage)
	if req.InvertMedia || webPageMedia || !setText {
		flags.Clear |= database.MediaFlagInvert
		if req.InvertMedia {
			flags.Set |= database.MediaFlagInvert
		}
	}
	if webPageMedia {
		flags.Clear |= database.MediaFlagForceLarge | database.MediaFlagForceSmall
		switch {
		case wp.ForceLargeMedia:
			flags.Set |= database.MediaFlagForceLarge
		case wp.ForceSmallMedia:
			flags.Set |= database.MediaFlagForceSmall
		}
	}
	return flags
}

func (d *Dispatcher) editMediaFlags(ctx context.Context, st *database.Store, viewerID int64, req *tg.MessagesEditMessageRequest, setText, noForwards bool, existingFlags int) (database.MessageEditFlags, error) {
	flags := webPageEditFlags(req, setText)
	switch req.Media.(type) {
	case nil, *tg.InputMediaWebPage:
		return flags, nil
	case *tg.InputMediaEmpty:
		flags.SetMedia = true
		// Removing media must not strip noforwards from a protected message.
		if existingFlags&database.MediaFlagNoForwards != 0 {
			flags.MediaFlags |= database.MediaFlagNoForwards
		}
		return flags, nil
	case *tg.InputMediaUploadedPhoto, *tg.InputMediaUploadedDocument, *tg.InputMediaPhoto, *tg.InputMediaDocument:
		media, err := d.resolveInputMedia(ctx, st, viewerID, req.Media)
		if err != nil {
			return flags, err
		}
		if media == nil || (media.kind != database.MediaKindPhoto && media.kind != database.MediaKindDocument) {
			return flags, authErr(400, "MEDIA_INVALID")
		}
		flags.SetMedia = true
		flags.MediaKind = media.kind
		flags.MediaID = media.mediaID()
		flags.MediaFlags = (media.flags &^ flags.Clear) | flags.Set
		// Editing media must not strip noforwards from a message that was
		// already protected (sender set it, or the chat forbids forwards).
		if noForwards || existingFlags&database.MediaFlagNoForwards != 0 {
			flags.MediaFlags |= database.MediaFlagNoForwards
		}
		return flags, nil
	default:
		return flags, authErr(400, "MEDIA_INVALID")
	}
}

func (d *Dispatcher) editRegularMessage(ctx context.Context, st *database.Store, viewerID int64, peer *database.User, req *tg.MessagesEditMessageRequest, text string, setText bool, now int) (layerx.Out, error) {
	existing, err := st.GetMessageInConv(ctx, viewerID, peer.ID, int64(req.ID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, authErr(400, "MESSAGE_ID_INVALID")
	}
	if err != nil {
		return nil, err
	}
	if existing.ServiceAction != 0 {
		return nil, authErr(400, "MESSAGE_ID_INVALID")
	}
	if existing.FromID != viewerID {
		return nil, authErr(403, "MESSAGE_AUTHOR_REQUIRED")
	}
	entities, err := encodeMessageEntities(req.Entities)
	if err != nil {
		return nil, authErr(400, "BAD_REQUEST")
	}
	flags, err := d.editMediaFlags(ctx, st, viewerID, req, setText, false, existing.MediaFlags)
	if err != nil {
		return nil, err
	}
	msg, editorPts, peerPts, err := st.EditMessage(ctx, int64(req.ID), viewerID, text, setText, entities, now, flags)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, authErr(400, "MESSAGE_ID_INVALID")
	}
	if errors.Is(err, database.ErrMessageNotOwned) {
		return nil, authErr(403, "MESSAGE_AUTHOR_REQUIRED")
	}
	if err != nil {
		return nil, err
	}
	d.history.invalidate(viewerID, peer.ID)
	d.history.invalidate(peer.ID, viewerID)
	d.dialogs.invalidate(viewerID)
	d.dialogs.invalidate(peer.ID)

	me, err := st.GetUserByID(ctx, viewerID)
	if err != nil {
		return nil, err
	}
	aliases := d.contactAliasMap(ctx, st, viewerID)
	users := d.appendReplyUsers(ctx, st, []tg.UserClass{
		d.userTLFor(ctx, st, contactDisplay(peer, aliases), viewerID),
		d.userTLFor(ctx, st, me, viewerID),
	}, viewerID, msg.Reply)
	users = d.appendForwardUsers(ctx, st, users, viewerID, *msg)
	users = d.appendContactUsers(ctx, st, users, viewerID, *msg)
	editorUpdates := &tg.Updates{
		Updates: []tg.UpdateClass{&tg.UpdateEditMessage{
			Message:  d.messageTL(ctx, st, msg, viewerID),
			Pts:      editorPts,
			PtsCount: 0,
		}},
		Users: users,
		Chats: []tg.ChatClass{},
		Date:  now,
	}
	if peer.ID != viewerID && peerPts > 0 {
		peerAliases := d.contactAliasMap(ctx, st, peer.ID)
		peerUpdates := &tg.Updates{
			Updates: []tg.UpdateClass{&tg.UpdateEditMessage{
				Message:  d.messageTL(ctx, st, msg, peer.ID),
				Pts:      peerPts,
				PtsCount: 0,
			}},
			Users: d.appendContactUsers(ctx, st, d.appendForwardUsers(ctx, st, d.appendReplyUsers(ctx, st, []tg.UserClass{
				d.userTLFor(ctx, st, contactDisplay(me, peerAliases), peer.ID),
				d.userTLFor(ctx, st, peer, peer.ID),
			}, peer.ID, msg.Reply), peer.ID, *msg), peer.ID, *msg),
			Chats: []tg.ChatClass{},
			Date:  now,
		}
		d.pushMessageUpdateToUser(ctx, st, peer.ID, msg.ID, peerUpdates)
	}
	d.pushMessageUpdateToUser(ctx, st, viewerID, msg.ID, editorUpdates)
	return editorUpdates, nil
}
