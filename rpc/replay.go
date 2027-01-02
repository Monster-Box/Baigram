package rpc

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

type sendFingerprint struct {
	viewerID        int64
	convPeerID      int64
	reply           tg.InputReplyToClass
	peerID          int64
	text            string
	silent          bool
	entities        []byte
	mediaKind       string
	mediaKindKnown  bool
	mediaID         int64
	mediaIDKnown    bool
	mediaFlags      int
	mediaFlagsKnown bool
	groupedID       int64
	groupedIDKnown  bool
	uploadFileID    int64
	uploadKind      string
	// mediaContent 是位置/场馆等无上传文件、无引用 ID 的媒体的内容指纹（用于 replay 时
	// 与已存 message 的媒体行内容比对，防止同 random_id 但内容不同的重试被误判为重复）。
	mediaContent string
}

func withMediaFingerprint(fp sendFingerprint, in tg.InputMediaClass, invert, noforwards bool) sendFingerprint {
	fp.mediaKindKnown = true
	fp.mediaFlagsKnown = true
	base := 0
	if noforwards {
		base |= database.MediaFlagNoForwards
	}
	switch v := in.(type) {
	case nil:
		fp.mediaFlags = base
	case *tg.InputMediaEmpty, *tg.InputMediaWebPage:
		fp.mediaFlags = base
	case *tg.InputMediaUploadedPhoto:
		fp.mediaKind = database.MediaKindPhoto
		fp.mediaFlags = base
		if invert {
			fp.mediaFlags |= database.MediaFlagInvert
		}
		if v.Spoiler {
			fp.mediaFlags |= database.MediaFlagSpoiler
		}
		if fileID, _ := inputFileFingerprint(v.File); fileID != 0 {
			fp.uploadFileID = fileID
			fp.uploadKind = database.MediaKindPhoto
		}
	case *tg.InputMediaPhoto:
		fp.mediaKind = database.MediaKindPhoto
		fp.mediaFlags = base
		if invert {
			fp.mediaFlags |= database.MediaFlagInvert
		}
		if v.Spoiler {
			fp.mediaFlags |= database.MediaFlagSpoiler
		}
		if ref, ok := v.ID.(*tg.InputPhoto); ok && ref != nil {
			fp.mediaID = ref.ID
			fp.mediaIDKnown = true
		}
	case *tg.InputMediaUploadedDocument:
		fp.mediaKind = database.MediaKindDocument
		fp.mediaFlags = base | documentMediaFlags(documentAttributesFromTL(v.Attributes), v.ForceFile)
		if invert {
			fp.mediaFlags |= database.MediaFlagInvert
		}
		if v.Spoiler {
			fp.mediaFlags |= database.MediaFlagSpoiler
		}
		if fileID, _ := inputFileFingerprint(v.File); fileID != 0 {
			fp.uploadFileID = fileID
			fp.uploadKind = database.MediaKindDocument
		}
	case *tg.InputMediaDocument:
		fp.mediaKind = database.MediaKindDocument
		fp.mediaFlagsKnown = false
		if ref, ok := v.ID.(*tg.InputDocument); ok && ref != nil {
			fp.mediaID = ref.ID
			fp.mediaIDKnown = true
		}
	case *tg.InputMediaDice:
		fp.mediaKind = database.MediaKindDice
		fp.mediaFlags = base
		if invert {
			fp.mediaFlags |= database.MediaFlagInvert
		}
		fp.mediaContent = diceFingerprint(v.Emoticon)
	case *tg.InputMediaGeoPoint:
		fp.mediaKind = database.MediaKindGeo
		fp.mediaFlags = base
		if invert {
			fp.mediaFlags |= database.MediaFlagInvert
		}
		fp.mediaContent = geoInputFingerprint(v.GeoPoint)
	case *tg.InputMediaVenue:
		fp.mediaKind = database.MediaKindVenue
		fp.mediaFlags = base
		if invert {
			fp.mediaFlags |= database.MediaFlagInvert
		}
		fp.mediaContent = venueInputFingerprint(v)
	default:
		fp.mediaKindKnown = false
		fp.mediaFlagsKnown = false
	}
	return fp
}

func sameSentMessage(m *database.Message, fp sendFingerprint) bool {
	if m.ToID != fp.peerID || m.Text != fp.text || m.Silent != fp.silent || !bytes.Equal(m.Entities, fp.entities) {
		return false
	}
	if !m.Forward.Empty() || m.ForwardSourceID != 0 {
		return false
	}
	if !sameReplyInput(fp.viewerID, fp.convPeerID, fp.reply, m.Reply) {
		return false
	}
	if (fp.mediaKindKnown || m.MediaKind == database.MediaKindDice) && m.MediaKind != fp.mediaKind {
		return false
	}
	if fp.mediaIDKnown && m.MediaID != fp.mediaID {
		return false
	}
	if fp.mediaFlagsKnown && m.MediaFlags != fp.mediaFlags {
		return false
	}
	if fp.groupedIDKnown && m.GroupedID != fp.groupedID {
		return false
	}
	return true
}

func sameScheduledMessage(m database.ScheduledMessage, fp sendFingerprint, scheduleDate int) bool {
	if !sameScheduledContent(m, fp) {
		return false
	}
	return m.ScheduleDate == scheduleDate && m.SendWhenOnline == (scheduleDate == scheduleUntilOnline)
}

func sameScheduledContent(m database.ScheduledMessage, fp sendFingerprint) bool {
	if m.PeerID != fp.peerID || m.Text != fp.text || m.Silent != fp.silent || !bytes.Equal(m.Entities, fp.entities) {
		return false
	}
	if !m.Forward.Empty() || m.ForwardSourceID != 0 {
		return false
	}
	if !sameReplyInput(fp.viewerID, fp.convPeerID, fp.reply, m.Reply) {
		return false
	}
	if (fp.mediaKindKnown || m.MediaKind == database.MediaKindDice) && m.MediaKind != fp.mediaKind {
		return false
	}
	if fp.mediaIDKnown && m.MediaID != fp.mediaID {
		return false
	}
	if fp.mediaFlagsKnown && m.MediaFlags != fp.mediaFlags {
		return false
	}
	if fp.groupedIDKnown && m.GroupedID != fp.groupedID {
		return false
	}
	return true
}

func sameReplyInput(viewerID, convPeerID int64, input tg.InputReplyToClass, stored database.ReplyInfo) bool {
	if input == nil {
		return stored.Empty()
	}
	switch req := input.(type) {
	case *tg.InputReplyToStory:
		if req.StoryID <= 0 || stored.StoryID != int64(req.StoryID) {
			return false
		}
		ownerID, ok := inputPeerUserID(viewerID, req.Peer)
		if !ok {
			return false
		}
		return stored.PeerID == ownerID
	case *tg.InputReplyToMessage:
		if req.Zero() {
			return stored.Empty()
		}
		if req.ReplyToMsgID <= 0 || stored.MsgID != int64(req.ReplyToMsgID) {
			return false
		}
		peerID := convPeerID
		if peer, ok := req.GetReplyToPeerID(); ok {
			id, ok := inputPeerUserID(viewerID, peer)
			if !ok {
				return false
			}
			peerID = id
		}
		if peerID == convPeerID {
			if stored.PeerID != 0 {
				return false
			}
		} else if stored.PeerID != peerID {
			return false
		}
		quoteText, hasQuote := req.GetQuoteText()
		quoteEntities, _ := req.GetQuoteEntities()
		quoteOffset, _ := req.GetQuoteOffset()
		if !hasQuote {
			return stored.QuoteText == "" && stored.QuoteOffset == 0 && len(stored.QuoteEntities) == 0
		}
		if stored.QuoteText != quoteText || stored.QuoteOffset != quoteOffset {
			return false
		}
		encoded, err := encodeMessageEntities(quoteEntities)
		if err != nil {
			return false
		}
		return bytes.Equal(stored.QuoteEntities, encoded)
	default:
		return false
	}
}

func inputPeerUserID(viewerID int64, peer tg.InputPeerClass) (int64, bool) {
	switch v := peer.(type) {
	case *tg.InputPeerSelf:
		return viewerID, true
	case *tg.InputPeerUser:
		if v.UserID > 0 {
			return v.UserID, true
		}
	}
	return 0, false
}

func (d *Dispatcher) sameUploadedMedia(ctx context.Context, st *database.Store, viewerID int64, fp sendFingerprint, storedMediaID int64) (bool, error) {
	if fp.uploadFileID == 0 {
		return true, nil
	}
	receipt, found, err := st.GetUploadReceipt(ctx, viewerID, fp.uploadFileID, fp.uploadKind)
	if err != nil {
		return false, err
	}
	if !found {
		return true, nil
	}
	return receipt.MediaID == storedMediaID, nil
}

// sameMediaContent 比对已存消息关联的 geo/venue 媒体行内容与本次请求的内容指纹；
// 其他媒体（无 mediaContent 指纹）直接返回 true。
func (d *Dispatcher) sameMediaContent(ctx context.Context, st *database.Store, fp sendFingerprint, mediaKind string, mediaID int64) (bool, error) {
	if fp.mediaContent == "" {
		return true, nil
	}
	switch mediaKind {
	case database.MediaKindDice:
		dice, err := loadDiceMedia(ctx, st, mediaID)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if _, max := diceSpec(dice.Emoticon); max == 0 {
			return false, nil
		}
		return diceFingerprint(dice.Emoticon) == fp.mediaContent, nil
	case database.MediaKindGeo:
		g, err := st.GetGeoPoint(ctx, mediaID)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		return geoPointFingerprint(g.Lat, g.Lng, g.AccuracyRadius) == fp.mediaContent, nil
	case database.MediaKindVenue:
		v, err := st.GetVenue(ctx, mediaID)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		return venueFingerprint(v.Lat, v.Lng, v.Title, v.Address, v.Provider, v.VenueID, v.VenueType) == fp.mediaContent, nil
	default:
		return true, nil
	}
}

func (d *Dispatcher) replaySentMessage(ctx context.Context, st *database.Store, viewerID, randomID int64, fp sendFingerprint) (*tg.Updates, bool, error) {
	if randomID == 0 {
		return nil, false, nil
	}
	existing, ok, err := st.FindMessageByRandomID(ctx, viewerID, randomID)
	if err != nil {
		return nil, false, err
	}
	if ok {
		if !sameSentMessage(existing, fp) {
			return nil, false, authErr(500, "RANDOM_ID_DUPLICATE")
		}
		if hidden, err := st.MessageHiddenFor(ctx, viewerID, existing.ID); err != nil {
			return nil, false, err
		} else if hidden {
			return nil, false, authErr(500, "RANDOM_ID_DUPLICATE")
		}
		if same, err := d.sameUploadedMedia(ctx, st, viewerID, fp, existing.MediaID); err != nil {
			return nil, false, err
		} else if !same {
			return nil, false, authErr(500, "RANDOM_ID_DUPLICATE")
		}
		if same, err := d.sameMediaContent(ctx, st, fp, existing.MediaKind, existing.MediaID); err != nil {
			return nil, false, err
		} else if !same {
			return nil, false, authErr(500, "RANDOM_ID_DUPLICATE")
		}
		upd, err := d.replayMessageUpdates(ctx, st, viewerID, existing)
		if err != nil {
			return nil, false, err
		}
		return upd, true, nil
	}
	scheduled, ok, err := st.FindScheduledByRandomID(ctx, viewerID, randomID)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return nil, false, nil
	}
	if !sameScheduledContent(scheduled, fp) {
		return nil, false, authErr(500, "RANDOM_ID_DUPLICATE")
	}
	if same, err := d.sameUploadedMedia(ctx, st, viewerID, fp, scheduled.MediaID); err != nil {
		return nil, false, err
	} else if !same {
		return nil, false, authErr(500, "RANDOM_ID_DUPLICATE")
	}
	if same, err := d.sameMediaContent(ctx, st, fp, scheduled.MediaKind, scheduled.MediaID); err != nil {
		return nil, false, err
	} else if !same {
		return nil, false, authErr(500, "RANDOM_ID_DUPLICATE")
	}
	upd, err := d.scheduledMessageUpdates(ctx, st, viewerID, scheduled, randomID, int(time.Now().Unix()))
	if err != nil {
		return nil, false, err
	}
	return upd, true, nil
}

func (d *Dispatcher) replayScheduled(ctx context.Context, st *database.Store, viewerID, randomID int64, scheduleDate int, fp sendFingerprint) (*tg.Updates, bool, error) {
	if randomID == 0 {
		return nil, false, nil
	}
	existing, ok, err := st.FindScheduledByRandomID(ctx, viewerID, randomID)
	if err != nil {
		return nil, false, err
	}
	if ok {
		if !sameScheduledMessage(existing, fp, scheduleDate) {
			return nil, false, authErr(500, "RANDOM_ID_DUPLICATE")
		}
		if same, err := d.sameUploadedMedia(ctx, st, viewerID, fp, existing.MediaID); err != nil {
			return nil, false, err
		} else if !same {
			return nil, false, authErr(500, "RANDOM_ID_DUPLICATE")
		}
		if same, err := d.sameMediaContent(ctx, st, fp, existing.MediaKind, existing.MediaID); err != nil {
			return nil, false, err
		} else if !same {
			return nil, false, authErr(500, "RANDOM_ID_DUPLICATE")
		}
		upd, err := d.scheduledMessageUpdates(ctx, st, viewerID, existing, randomID, int(time.Now().Unix()))
		if err != nil {
			return nil, false, err
		}
		return upd, true, nil
	}
	delivered, ok, err := st.FindMessageByRandomID(ctx, viewerID, randomID)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return nil, false, nil
	}
	if !sameSentMessage(delivered, fp) {
		return nil, false, authErr(500, "RANDOM_ID_DUPLICATE")
	}
	if hidden, err := st.MessageHiddenFor(ctx, viewerID, delivered.ID); err != nil {
		return nil, false, err
	} else if hidden {
		return nil, false, authErr(500, "RANDOM_ID_DUPLICATE")
	}
	if same, err := d.sameUploadedMedia(ctx, st, viewerID, fp, delivered.MediaID); err != nil {
		return nil, false, err
	} else if !same {
		return nil, false, authErr(500, "RANDOM_ID_DUPLICATE")
	}
	if same, err := d.sameMediaContent(ctx, st, fp, delivered.MediaKind, delivered.MediaID); err != nil {
		return nil, false, err
	} else if !same {
		return nil, false, authErr(500, "RANDOM_ID_DUPLICATE")
	}
	upd, err := d.replayMessageUpdates(ctx, st, viewerID, delivered)
	if err != nil {
		return nil, false, err
	}
	return upd, true, nil
}

func (d *Dispatcher) replayMessageUpdates(ctx context.Context, st *database.Store, viewerID int64, msg *database.Message) (*tg.Updates, error) {
	pts, _, _, err := st.GetUserState(ctx, viewerID)
	if err != nil {
		return nil, err
	}
	users := make([]tg.UserClass, 0, 2)
	if peer, err := st.GetUserByID(ctx, msg.ToID); err == nil && peer != nil {
		aliases := d.contactAliasMap(ctx, st, viewerID)
		users = append(users, d.userTLFor(ctx, st, contactDisplay(peer, aliases), viewerID))
	}
	if me, err := st.GetUserByID(ctx, viewerID); err == nil && me != nil {
		users = append(users, d.userTLFor(ctx, st, me, viewerID))
	}
	updates := make([]tg.UpdateClass, 0, 3)
	if msg.RandomID != 0 {
		updates = append(updates, &tg.UpdateMessageID{ID: int(msg.ID), RandomID: msg.RandomID})
	}
	if svc, err := st.PrecedingAutoTTLService(ctx, msg, int(layerx.SymMessageActionSetMessagesTTL)); err == nil && svc != nil {
		svcPts := pts - 1
		if svcPts < 0 {
			svcPts = 0
		}
		updates = append(updates, &tg.UpdateNewMessage{Message: d.messageTL(ctx, st, svc, viewerID), Pts: svcPts, PtsCount: 1})
	}
	updates = append(updates, &tg.UpdateNewMessage{Message: d.messageTL(ctx, st, msg, viewerID), Pts: pts, PtsCount: 1})
	users = d.appendForwardUsers(ctx, st, users, viewerID, *msg)
	users = d.appendContactUsers(ctx, st, users, viewerID, *msg)
	return &tg.Updates{
		Updates: updates,
		Users:   d.appendReplyUsers(ctx, st, users, viewerID, msg.Reply),
		Chats:   d.replayChatsFor(ctx, st, viewerID, msg),
		Date:    msg.Date,
		Seq:     0,
	}, nil
}

func (d *Dispatcher) replayChatsFor(ctx context.Context, st *database.Store, viewerID int64, msg *database.Message) []tg.ChatClass {
	if msg.ToID <= database.BasicGroupIDStart && msg.ToID > -1000000000000 {
		if group, err := st.GetBasicGroupViewer(ctx, viewerID, msg.ToID); err == nil {
			return []tg.ChatClass{basicGroupChatTL(group, viewerID, group.MemberCount, group.ViewerRole)}
		}
	}
	return []tg.ChatClass{}
}

func (d *Dispatcher) replayAlbumMessages(ctx context.Context, st *database.Store, viewerID int64, randomIDs []int64, items []sendFingerprint) (*tg.Updates, bool, error) {
	found, err := st.FindMessagesByRandomIDs(ctx, viewerID, randomIDs)
	if err != nil {
		return nil, false, err
	}
	if len(found) == len(randomIDs) {
		return d.albumMessageReplay(ctx, st, viewerID, randomIDs, items, found)
	}
	scheduled, err := st.FindScheduledByRandomIDs(ctx, viewerID, randomIDs)
	if err != nil {
		return nil, false, err
	}
	if len(scheduled) != len(randomIDs) {
		return nil, false, nil
	}
	return d.albumScheduledReplay(ctx, st, viewerID, randomIDs, items, scheduled, 0, int(time.Now().Unix()))
}

func (d *Dispatcher) replayAlbumScheduled(ctx context.Context, st *database.Store, viewerID int64, randomIDs []int64, items []sendFingerprint, scheduleDate int, now int) (*tg.Updates, bool, error) {
	found, err := st.FindScheduledByRandomIDs(ctx, viewerID, randomIDs)
	if err != nil {
		return nil, false, err
	}
	if len(found) == len(randomIDs) {
		return d.albumScheduledReplay(ctx, st, viewerID, randomIDs, items, found, scheduleDate, now)
	}
	msgs, err := st.FindMessagesByRandomIDs(ctx, viewerID, randomIDs)
	if err != nil {
		return nil, false, err
	}
	if len(msgs) != len(randomIDs) {
		return nil, false, nil
	}
	return d.albumMessageReplay(ctx, st, viewerID, randomIDs, items, msgs)
}

func (d *Dispatcher) albumMessageReplay(ctx context.Context, st *database.Store, viewerID int64, randomIDs []int64, items []sendFingerprint, found map[int64]*database.Message) (*tg.Updates, bool, error) {
	msgs := make([]*database.Message, 0, len(randomIDs))
	groupedID := int64(0)
	for i, randomID := range randomIDs {
		msg := found[randomID]
		if msg == nil || !sameSentMessage(msg, items[i]) {
			return nil, false, authErr(500, "RANDOM_ID_DUPLICATE")
		}
		if hidden, err := st.MessageHiddenFor(ctx, viewerID, msg.ID); err != nil {
			return nil, false, err
		} else if hidden {
			return nil, false, authErr(500, "RANDOM_ID_DUPLICATE")
		}
		if same, err := d.sameUploadedMedia(ctx, st, viewerID, items[i], msg.MediaID); err != nil {
			return nil, false, err
		} else if !same {
			return nil, false, authErr(500, "RANDOM_ID_DUPLICATE")
		}
		if same, err := d.sameMediaContent(ctx, st, items[i], msg.MediaKind, msg.MediaID); err != nil {
			return nil, false, err
		} else if !same {
			return nil, false, authErr(500, "RANDOM_ID_DUPLICATE")
		}
		if msg.GroupedID == 0 || (groupedID != 0 && groupedID != msg.GroupedID) {
			return nil, false, authErr(500, "RANDOM_ID_DUPLICATE")
		}
		groupedID = msg.GroupedID
		msgs = append(msgs, msg)
	}
	combined := &tg.Updates{
		Updates: []tg.UpdateClass{},
		Users:   []tg.UserClass{},
		Chats:   []tg.ChatClass{},
		Date:    msgs[0].Date,
	}
	for _, msg := range msgs {
		upd, err := d.replayMessageUpdates(ctx, st, viewerID, msg)
		if err != nil {
			return nil, false, err
		}
		combined.Updates = append(combined.Updates, upd.Updates...)
		combined.Users = mergeUsers(combined.Users, upd.Users)
		combined.Chats = mergeChats(combined.Chats, upd.Chats)
	}
	return combined, true, nil
}

func (d *Dispatcher) albumScheduledReplay(ctx context.Context, st *database.Store, viewerID int64, randomIDs []int64, items []sendFingerprint, found map[int64]database.ScheduledMessage, scheduleDate int, now int) (*tg.Updates, bool, error) {
	if scheduleDate == 0 {
		first, ok := found[randomIDs[0]]
		if !ok {
			return nil, false, nil
		}
		scheduleDate = first.ScheduleDate
	}
	msgs := make([]database.ScheduledMessage, 0, len(randomIDs))
	groupedID := int64(0)
	for i, randomID := range randomIDs {
		msg, ok := found[randomID]
		if !ok || !sameScheduledMessage(msg, items[i], scheduleDate) {
			return nil, false, authErr(500, "RANDOM_ID_DUPLICATE")
		}
		if same, err := d.sameUploadedMedia(ctx, st, viewerID, items[i], msg.MediaID); err != nil {
			return nil, false, err
		} else if !same {
			return nil, false, authErr(500, "RANDOM_ID_DUPLICATE")
		}
		if same, err := d.sameMediaContent(ctx, st, items[i], msg.MediaKind, msg.MediaID); err != nil {
			return nil, false, err
		} else if !same {
			return nil, false, authErr(500, "RANDOM_ID_DUPLICATE")
		}
		if msg.GroupedID == 0 || (groupedID != 0 && groupedID != msg.GroupedID) {
			return nil, false, authErr(500, "RANDOM_ID_DUPLICATE")
		}
		groupedID = msg.GroupedID
		msgs = append(msgs, msg)
	}
	combined := &tg.Updates{
		Updates: []tg.UpdateClass{},
		Users:   []tg.UserClass{},
		Chats:   []tg.ChatClass{},
		Date:    now,
	}
	for _, msg := range msgs {
		upd, err := d.scheduledMessageUpdates(ctx, st, viewerID, msg, msg.RandomID, now)
		if err != nil {
			return nil, false, err
		}
		combined.Updates = append(combined.Updates, upd.Updates...)
		combined.Users = mergeUsers(combined.Users, upd.Users)
		combined.Chats = mergeChats(combined.Chats, upd.Chats)
	}
	return combined, true, nil
}

func (d *Dispatcher) scheduledMessageUpdates(ctx context.Context, st *database.Store, viewerID int64, msg database.ScheduledMessage, randomID int64, date int) (*tg.Updates, error) {
	if msg.MediaKind == database.MediaKindDice {
		return nil, authErr(400, tg.ErrScheduleDateInvalid)
	}
	users := make([]tg.UserClass, 0, 2)
	if me, err := st.GetUserByID(ctx, viewerID); err == nil && me != nil {
		users = append(users, d.userTLFor(ctx, st, me, viewerID))
	}
	chats := []tg.ChatClass{}
	if isBasicGroupPeerID(msg.PeerID) {
		if chat := d.scheduledGroupChatTL(ctx, st, viewerID, msg.PeerID); chat != nil {
			chats = append(chats, chat)
		}
	} else if peer, err := st.GetUserByID(ctx, msg.PeerID); err == nil && peer != nil {
		aliases := d.contactAliasMap(ctx, st, viewerID)
		users = append(users, d.userTLFor(ctx, st, contactDisplay(peer, aliases), viewerID))
	}
	users = d.appendForwardUsers(ctx, st, users, viewerID, database.Message{FromID: msg.OwnerID, ToID: msg.PeerID, Forward: msg.Forward})
	users = d.appendContactUser(ctx, st, users, viewerID, msg.MediaKind, msg.MediaID)
	return &tg.Updates{
		Updates: []tg.UpdateClass{
			&tg.UpdateMessageID{ID: msg.ID, RandomID: randomID},
			&tg.UpdateNewScheduledMessage{Message: d.scheduledMessageTL(ctx, st, msg, viewerID)},
		},
		Users: d.appendReplyUsers(ctx, st, users, viewerID, msg.Reply),
		Chats: chats,
		Date:  date,
		Seq:   0,
	}, nil
}
