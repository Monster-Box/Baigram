package rpc

import (
	"context"
	cryptorand "crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"time"
	"unicode/utf16"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/Monster-Box/Baigram/database"
)

const maxAlbumItems = 10

func registerSendMediaHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymMessagesSendMedia, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesSendMediaRequest)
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
		if err := d.checkGeoWriteRate(ctx, st, viewerID, req.Media); err != nil {
			return nil, err
		}
		if req.RandomID == 0 {
			return nil, authErr(400, "RANDOM_ID_EMPTY")
		}
		if captionTooLong(req.Message) {
			return nil, authErr(400, "MEDIA_CAPTION_TOO_LONG")
		}
		if req.ScheduleRepeatPeriod != 0 {
			return nil, authErr(400, "SCHEDULE_DATE_INVALID")
		}
		target, err := d.resolveSendTarget(ctx, st, viewerID, req.Peer, database.BasicGroupBanSendMedia)
		if err != nil {
			return nil, err
		}
		peerID := target.id()
		now := int(time.Now().Unix())
		entitiesList := req.Entities
		if len(entitiesList) == 0 {
			entitiesList = autoMessageEntities(req.Message)
		}
		entities, err := encodeMessageEntities(entitiesList)
		if err != nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		flags := webPageForceFlags(req.Media)
		if req.Noforwards {
			flags |= database.MediaFlagNoForwards
		}
		if req.InvertMedia {
			flags |= database.MediaFlagInvert
		}
		scheduled := req.ScheduleDate != 0 && (req.ScheduleDate == scheduleUntilOnline || req.ScheduleDate > now+scheduleImmediateWindow)
		if target.group != nil && req.ScheduleDate == scheduleUntilOnline {
			return nil, authErr(400, tg.ErrScheduleDateInvalid)
		}
		fingerprint := withMediaFingerprint(sendFingerprint{
			viewerID: viewerID, convPeerID: peerID, reply: req.ReplyTo,
			peerID: peerID, text: req.Message, silent: req.Silent, entities: entities,
			groupedIDKnown: true,
		}, req.Media, req.InvertMedia, req.Noforwards || (target.group != nil && target.group.NoForwards))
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
		reply, err := d.parseReplyTo(ctx, st, viewerID, peerID, req.ReplyTo)
		if err != nil {
			return nil, err
		}
		var media *resolvedMedia
		if scheduled {
			media, err = d.resolveScheduledInputMedia(ctx, st, viewerID, req.Media)
		} else {
			media, err = d.resolveInputMedia(ctx, st, viewerID, req.Media)
		}
		if err != nil {
			return nil, err
		}
		defer d.cleanupPreparedDice(st, media)
		if media == nil && req.Message == "" {
			return nil, authErr(400, "MESSAGE_EMPTY")
		}
		if media != nil {
			media.flags |= flags
			if req.InvertMedia {
				media.flags |= database.MediaFlagInvert
			}
			if target.group == nil {
				if err := d.checkVoicePrivacy(ctx, st, viewerID, peerID, media.flags); err != nil {
					return nil, err
				}
			}
		}
		if scheduled {
			p := scheduledSend{
				randomID: req.RandomID, text: req.Message, silent: req.Silent,
				reply: reply, scheduleDate: req.ScheduleDate,
				mediaFlags: flags, entities: entities,
			}
			if media != nil {
				p.mediaKind, p.mediaID, p.mediaFlags = media.kind, media.mediaID(), media.flags
			}
			if target.group != nil && target.group.NoForwards {
				p.mediaFlags |= database.MediaFlagNoForwards
			}
			return d.scheduleOutgoing(ctx, st, viewerID, peerID, p, now)
		}
		p := privateSend{
			text: req.Message, silent: req.Silent, reply: reply,
			randomID: req.RandomID, date: now, entities: entities,
		}
		if media != nil {
			p.mediaKind, p.mediaID, p.mediaFlags = media.kind, media.mediaID(), media.flags
		} else {
			p.mediaFlags = flags
		}
		return d.sendToTarget(ctx, st, viewerID, target, p)
	}); err != nil {
		d.log.Warn("rpc: register sendMedia", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesSendMultiMedia, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesSendMultiMediaRequest)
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
		if len(req.MultiMedia) == 0 || len(req.MultiMedia) > maxAlbumItems {
			return nil, authErr(400, "MULTI_MEDIA_TOO_LONG")
		}
		albumMedias := make([]tg.InputMediaClass, len(req.MultiMedia))
		for i := range req.MultiMedia {
			albumMedias[i] = req.MultiMedia[i].Media
		}
		if err := d.checkGeoWriteRate(ctx, st, viewerID, albumMedias...); err != nil {
			return nil, err
		}
		target, err := d.resolveSendTarget(ctx, st, viewerID, req.Peer, database.BasicGroupBanSendMedia)
		if err != nil {
			return nil, err
		}
		peerID := target.id()
		now := int(time.Now().Unix())
		seen := make(map[int64]struct{}, len(req.MultiMedia))
		randomIDs := make([]int64, len(req.MultiMedia))
		entities := make([][]byte, len(req.MultiMedia))
		items := make([]sendFingerprint, len(req.MultiMedia))
		for i, item := range req.MultiMedia {
			if item.RandomID == 0 {
				return nil, authErr(400, "RANDOM_ID_EMPTY")
			}
			if _, duplicate := seen[item.RandomID]; duplicate {
				return nil, authErr(500, "RANDOM_ID_DUPLICATE")
			}
			seen[item.RandomID] = struct{}{}
			if captionTooLong(item.Message) {
				return nil, authErr(400, "MEDIA_CAPTION_TOO_LONG")
			}
			if item.Media == nil {
				return nil, authErr(400, "MEDIA_INVALID")
			}
			encoded, err := encodeMessageEntities(item.Entities)
			if err != nil {
				return nil, authErr(400, "BAD_REQUEST")
			}
			randomIDs[i] = item.RandomID
			entities[i] = encoded
			items[i] = withMediaFingerprint(sendFingerprint{
				viewerID: viewerID, convPeerID: peerID, reply: req.ReplyTo,
				peerID: peerID, text: item.Message, silent: req.Silent, entities: encoded,
			}, item.Media, req.InvertMedia, req.Noforwards || (target.group != nil && target.group.NoForwards))
		}
		scheduled := req.ScheduleDate != 0 && (req.ScheduleDate == scheduleUntilOnline || req.ScheduleDate > now+scheduleImmediateWindow)
		if target.group != nil && req.ScheduleDate == scheduleUntilOnline {
			return nil, authErr(400, tg.ErrScheduleDateInvalid)
		}
		if req.ScheduleDate != 0 {
			if upd, replayed, err := d.replayAlbumScheduled(ctx, st, viewerID, randomIDs, items, req.ScheduleDate, now); err != nil {
				return nil, err
			} else if replayed {
				return upd, nil
			}
		}
		if !scheduled {
			if upd, replayed, err := d.replayAlbumMessages(ctx, st, viewerID, randomIDs, items); err != nil {
				return nil, err
			} else if replayed {
				return upd, nil
			}
		}
		reply, err := d.parseReplyTo(ctx, st, viewerID, peerID, req.ReplyTo)
		if err != nil {
			return nil, err
		}
		prepared := make([]*resolvedMedia, len(req.MultiMedia))
		for i, item := range req.MultiMedia {
			var media *resolvedMedia
			if scheduled {
				media, err = d.resolveScheduledInputMedia(ctx, st, viewerID, item.Media)
			} else {
				media, err = d.resolveInputMedia(ctx, st, viewerID, item.Media)
			}
			if err != nil {
				return nil, err
			}
			defer d.cleanupPreparedDice(st, media)
			if media == nil {
				return nil, authErr(400, "MEDIA_INVALID")
			}
			prepared[i] = media
		}
		reservationItems := make([]database.AlbumReservationItem, 0, len(req.MultiMedia))
		for _, item := range req.MultiMedia {
			reservationItems = append(reservationItems, database.AlbumReservationItem{
				RandomID: item.RandomID, IntentHash: albumItemIntentHash(item),
			})
		}
		groupedID, err := st.ReserveAlbumGroup(ctx, viewerID, peerID, reservationItems, randomGroupedID())
		if err != nil {
			if errors.Is(err, database.ErrAlbumIntentConflict) {
				return nil, authErr(500, "RANDOM_ID_DUPLICATE")
			}
			return nil, err
		}
		combined := &tg.Updates{
			Updates: []tg.UpdateClass{},
			Users:   []tg.UserClass{},
			Chats:   []tg.ChatClass{},
			Date:    now,
		}
		flags := 0
		if req.Noforwards {
			flags |= database.MediaFlagNoForwards
		}
		for i, item := range req.MultiMedia {
			media := prepared[i]
			itemEntities := entities[i]
			media.flags |= flags
			if req.InvertMedia {
				media.flags |= database.MediaFlagInvert
			}
			if target.group == nil {
				if err := d.checkVoicePrivacy(ctx, st, viewerID, peerID, media.flags); err != nil {
					return nil, err
				}
			}
			if scheduled {
				mediaFlags := media.flags
				if target.group != nil && target.group.NoForwards {
					mediaFlags |= database.MediaFlagNoForwards
				}
				upd, err := d.scheduleOutgoing(ctx, st, viewerID, peerID, scheduledSend{
					randomID: item.RandomID, text: item.Message, silent: req.Silent,
					reply: reply, scheduleDate: req.ScheduleDate, groupedID: groupedID,
					mediaKind: media.kind, mediaID: media.mediaID(), mediaFlags: mediaFlags,
					entities: itemEntities,
				}, now)
				if err != nil {
					return nil, err
				}
				combined.Updates = append(combined.Updates, upd.Updates...)
				combined.Users = mergeUsers(combined.Users, upd.Users)
				combined.Chats = mergeChats(combined.Chats, upd.Chats)
				continue
			}
			upd, err := d.sendToTarget(ctx, st, viewerID, target, privateSend{
				text: item.Message, silent: req.Silent, reply: reply,
				randomID: item.RandomID, date: now, groupedID: groupedID,
				mediaKind: media.kind, mediaID: media.mediaID(), mediaFlags: media.flags,
				entities: itemEntities,
			})
			if err != nil {
				return nil, err
			}
			combined.Updates = append(combined.Updates, upd.Updates...)
			combined.Users = mergeUsers(combined.Users, upd.Users)
			combined.Chats = mergeChats(combined.Chats, upd.Chats)
		}
		mediaStats.albumsSent.Add(1)
		return combined, nil
	}); err != nil {
		d.log.Warn("rpc: register sendMultiMedia", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesUploadMedia, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesUploadMediaRequest)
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
		if err := d.checkGeoWriteRate(ctx, st, viewerID, req.Media); err != nil {
			return nil, err
		}
		if _, empty := req.Peer.(*tg.InputPeerEmpty); !empty {
			if _, err := resolveBasicGroupViewer(ctx, st, viewerID, req.Peer); err != nil {
				return nil, err
			}
			if _, err := resolvePeerUser(ctx, st, req.Peer, viewerID); err != nil {
				var rpcErr *tgerr.Error
				if !errors.As(err, &rpcErr) || rpcErr.Message != "PEER_ID_INVALID" {
					return nil, err
				}
			}
		}
		media, err := d.resolveInputMedia(ctx, st, viewerID, req.Media)
		if err != nil {
			return nil, err
		}
		defer d.cleanupPreparedDice(st, media)
		if media == nil {
			return nil, authErr(400, "MEDIA_INVALID")
		}
		return media.tl(), nil
	}); err != nil {
		d.log.Warn("rpc: register uploadMedia", "err", err)
	}
}

func captionTooLong(text string) bool {
	return len(utf16.Encode([]rune(text))) > maxMessageChars
}

func randomGroupedID() int64 {
	var buf [8]byte
	if _, err := cryptorand.Read(buf[:]); err != nil {
		return 0
	}
	id := int64(binary.LittleEndian.Uint64(buf[:]) & 0x7fffffffffffffff)
	if id == 0 {
		id = 1
	}
	return id
}

func albumItemIntentHash(item tg.InputSingleMedia) []byte {
	payload, _ := json.Marshal(struct {
		RandomID int64  `json:"random_id"`
		Message  string `json:"message"`
		Media    string `json:"media"`
	}{item.RandomID, item.Message, mediaFingerprint(item.Media)})
	sum := sha256.Sum256(payload)
	return sum[:]
}

func mediaFingerprint(in tg.InputMediaClass) string {
	switch v := in.(type) {
	case *tg.InputMediaUploadedPhoto:
		fileID, parts := inputFileFingerprint(v.File)
		return fmt.Sprintf("photo:%d:%d:%t", fileID, parts, v.Spoiler)
	case *tg.InputMediaUploadedDocument:
		fileID, parts := inputFileFingerprint(v.File)
		attrs, _ := json.Marshal(documentAttributesFromTL(v.Attributes))
		return fmt.Sprintf("doc:%d:%d:%s:%t:%t:%t:%s", fileID, parts, v.MimeType, v.ForceFile, v.NosoundVideo, v.Spoiler, attrs)
	case *tg.InputMediaPhoto:
		if photo, ok := v.ID.(*tg.InputPhoto); ok && photo != nil {
			return fmt.Sprintf("photo-ref:%d:%d:%t", photo.ID, photo.AccessHash, v.Spoiler)
		}
	case *tg.InputMediaDocument:
		if doc, ok := v.ID.(*tg.InputDocument); ok && doc != nil {
			return fmt.Sprintf("doc-ref:%d:%d:%t", doc.ID, doc.AccessHash, v.Spoiler)
		}
	case *tg.InputMediaContact:
		return fmt.Sprintf("contact:%s:%s:%s:%s", v.PhoneNumber, v.FirstName, v.LastName, v.Vcard)
	case *tg.InputMediaGeoPoint:
		return geoInputFingerprint(v.GeoPoint)
	case *tg.InputMediaVenue:
		return venueInputFingerprint(v)
	case *tg.InputMediaDice:
		return diceFingerprint(v.Emoticon)
	}
	return fmt.Sprintf("%T", in)
}

func inputFileFingerprint(in tg.InputFileClass) (int64, int) {
	switch f := in.(type) {
	case *tg.InputFile:
		return f.ID, f.Parts
	case *tg.InputFileBig:
		return f.ID, f.Parts
	}
	return 0, 0
}

func (d *Dispatcher) checkVoicePrivacy(ctx context.Context, st *database.Store, viewerID, peerID int64, flags int) error {
	if flags&(database.MediaFlagVoice|database.MediaFlagRound) == 0 {
		return nil
	}
	allowed, err := d.canViewPrivacy(ctx, st, peerID, viewerID, database.PrivacyKeyVoiceMessages)
	if err != nil {
		return err
	}
	if !allowed {
		return authErr(403, "VOICE_MESSAGES_FORBIDDEN")
	}
	return nil
}
func (d *Dispatcher) cleanupPreparedDice(st *database.Store, media *resolvedMedia) {
	if media == nil || media.dice == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := st.DeleteUnreferencedDiceMedia(ctx, media.diceID); err != nil {
		d.log.Warn("cleanup dice media", "err", err)
	}
}
