package rpc

import (
	"context"
	"database/sql"
	"errors"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

type resolvedMedia struct {
	kind     string
	photo    *database.Photo
	document *database.Document
	contact  *database.ContactCard
	geo      *database.GeoPoint
	venue    *database.Venue
	diceID   int64
	dice     *tg.MessageMediaDice
	flags    int
}

func (m *resolvedMedia) mediaID() int64 {
	if m == nil {
		return 0
	}
	if m.photo != nil {
		return m.photo.ID
	}
	if m.document != nil {
		return m.document.ID
	}
	if m.contact != nil {
		return m.contact.ID
	}
	if m.geo != nil {
		return m.geo.ID
	}
	if m.venue != nil {
		return m.venue.ID
	}
	if m.dice != nil {
		return m.diceID
	}
	return 0
}

func (m *resolvedMedia) tl() tg.MessageMediaClass {
	if m == nil {
		return nil
	}
	switch {
	case m.photo != nil:
		return photoMessageMedia(m.photo, m.flags)
	case m.document != nil:
		return documentMessageMedia(m.document, m.flags)
	case m.contact != nil:
		return contactMessageMedia(m.contact, m.contact.Phone)
	case m.geo != nil:
		return geoMessageMedia(m.geo)
	case m.venue != nil:
		return venueMessageMedia(m.venue)
	case m.dice != nil:
		return m.dice
	}
	return nil
}

// resolveScheduledInputMedia resolves media for a message that will be stored
// as scheduled: dice are kept as an unrolled placeholder and only rolled when
// the message is delivered.
func (d *Dispatcher) resolveScheduledInputMedia(ctx context.Context, st *database.Store, userID int64, in tg.InputMediaClass) (*resolvedMedia, error) {
	if dice, ok := in.(*tg.InputMediaDice); ok {
		id, media, err := createScheduledDiceMedia(ctx, st, dice.Emoticon)
		if err != nil {
			return nil, err
		}
		return &resolvedMedia{kind: database.MediaKindDice, diceID: id, dice: media}, nil
	}
	return d.resolveInputMedia(ctx, st, userID, in)
}

func (d *Dispatcher) resolveInputMedia(ctx context.Context, st *database.Store, userID int64, in tg.InputMediaClass) (*resolvedMedia, error) {
	if in == nil {
		return nil, authErr(400, "MEDIA_INVALID")
	}
	switch v := in.(type) {
	case *tg.InputMediaEmpty, *tg.InputMediaWebPage:
		return nil, nil
	case *tg.InputMediaDice:
		id, dice, err := createDiceMedia(ctx, st, v.Emoticon)
		if err != nil {
			return nil, err
		}
		return &resolvedMedia{kind: database.MediaKindDice, diceID: id, dice: dice}, nil
	case *tg.InputMediaUploadedPhoto:
		if v.File == nil {
			return nil, authErr(400, "MEDIA_INVALID")
		}
		fileID, parts, err := inputFileRef(v.File)
		if err != nil {
			return nil, err
		}
		photo, err := d.createPhotoFromUpload(ctx, st, userID, fileID, parts)
		if err != nil {
			return nil, err
		}
		flags := 0
		if v.Spoiler {
			flags |= database.MediaFlagSpoiler
		}
		return &resolvedMedia{kind: database.MediaKindPhoto, photo: photo, flags: flags}, nil
	case *tg.InputMediaUploadedDocument:
		if v.File == nil {
			return nil, authErr(400, "MEDIA_INVALID")
		}
		fileID, parts, err := inputFileRef(v.File)
		if err != nil {
			return nil, err
		}
		spec := documentSpec{
			MimeType:     v.MimeType,
			Attributes:   documentAttributesFromTL(v.Attributes),
			ForceFile:    v.ForceFile,
			NosoundVideo: v.NosoundVideo,
		}
		if thumb, ok := v.GetThumb(); ok {
			if thumbID, thumbParts, err := inputFileRef(thumb); err == nil {
				spec.Thumb = &uploadedRef{FileID: thumbID, Parts: thumbParts}
			}
		}
		doc, err := d.createDocumentFromUpload(ctx, st, userID, fileID, parts, spec)
		if err != nil {
			return nil, err
		}
		flags := documentMediaFlags(doc.Attributes, v.ForceFile)
		if v.Spoiler {
			flags |= database.MediaFlagSpoiler
		}
		return &resolvedMedia{kind: database.MediaKindDocument, document: doc, flags: flags}, nil
	case *tg.InputMediaPhoto:
		photo, err := d.resolvePhotoReference(ctx, st, userID, v.ID)
		if err != nil {
			return nil, err
		}
		flags := 0
		if v.Spoiler {
			flags |= database.MediaFlagSpoiler
		}
		return &resolvedMedia{kind: database.MediaKindPhoto, photo: photo, flags: flags}, nil
	case *tg.InputMediaDocument:
		doc, err := d.resolveDocumentReference(ctx, st, userID, v.ID)
		if err != nil {
			return nil, err
		}
		flags := documentMediaFlags(doc.Attributes, false)
		if v.Spoiler {
			flags |= database.MediaFlagSpoiler
		}
		return &resolvedMedia{kind: database.MediaKindDocument, document: doc, flags: flags}, nil
	case *tg.InputMediaContact:
		card, err := d.createContactCard(ctx, st, userID, v)
		if err != nil {
			return nil, err
		}
		return &resolvedMedia{kind: database.MediaKindContact, contact: card}, nil
	case *tg.InputMediaGeoPoint:
		geo, err := d.createGeoPoint(ctx, st, userID, v.GeoPoint)
		if err != nil {
			return nil, err
		}
		return &resolvedMedia{kind: database.MediaKindGeo, geo: geo}, nil
	case *tg.InputMediaVenue:
		venue, err := d.createVenue(ctx, st, userID, v)
		if err != nil {
			return nil, err
		}
		return &resolvedMedia{kind: database.MediaKindVenue, venue: venue}, nil
	default:
		return nil, authErr(400, "MEDIA_INVALID")
	}
}

func (d *Dispatcher) resolvePhotoReference(ctx context.Context, st *database.Store, userID int64, in tg.InputPhotoClass) (*database.Photo, error) {
	photo, err := lookupPhotoReference(ctx, st, in)
	if err != nil {
		return nil, err
	}
	allowed, err := d.canReusePhoto(ctx, st, userID, photo)
	if err != nil {
		return nil, err
	}
	if !allowed {
		return nil, authErr(400, "PHOTO_INVALID")
	}
	return photo, nil
}

func lookupPhotoReference(ctx context.Context, st *database.Store, in tg.InputPhotoClass) (*database.Photo, error) {
	ref, ok := in.(*tg.InputPhoto)
	if !ok || ref == nil || ref.ID == 0 {
		return nil, authErr(400, "PHOTO_INVALID")
	}
	photo, err := st.GetLivePhoto(ctx, ref.ID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, authErr(400, "PHOTO_INVALID")
	}
	if err != nil {
		return nil, err
	}
	if photo.AccessHash != ref.AccessHash {
		return nil, authErr(400, "PHOTO_INVALID")
	}
	if err := checkFileReference(photo.FileReference, ref.FileReference); err != nil {
		return nil, err
	}
	return photo, nil
}

func (d *Dispatcher) resolveDocumentReference(ctx context.Context, st *database.Store, userID int64, in tg.InputDocumentClass) (*database.Document, error) {
	ref, ok := in.(*tg.InputDocument)
	if !ok || ref == nil || ref.ID == 0 {
		return nil, authErr(400, "MEDIA_INVALID")
	}
	doc, err := st.GetDocument(ctx, ref.ID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, authErr(400, "MEDIA_INVALID")
	}
	if err != nil {
		return nil, err
	}
	if doc.AccessHash != ref.AccessHash {
		return nil, authErr(400, "MEDIA_INVALID")
	}
	if err := checkFileReference(doc.FileReference, ref.FileReference); err != nil {
		return nil, err
	}
	allowed, err := d.canReuseDocument(ctx, st, userID, doc)
	if err != nil {
		return nil, err
	}
	if !allowed {
		return nil, authErr(400, "MEDIA_INVALID")
	}
	return doc, nil
}

func inputFileRef(in tg.InputFileClass) (int64, int, error) {
	switch f := in.(type) {
	case *tg.InputFile:
		if f.ID == 0 || f.Parts <= 0 || f.Parts > maxFileParts {
			return 0, 0, authErr(400, "FILE_PARTS_INVALID")
		}
		return f.ID, f.Parts, nil
	case *tg.InputFileBig:
		if f.ID == 0 || f.Parts <= 0 || f.Parts > maxFileParts {
			return 0, 0, authErr(400, "FILE_PARTS_INVALID")
		}
		return f.ID, f.Parts, nil
	default:
		return 0, 0, authErr(400, "MEDIA_INVALID")
	}
}

func documentMediaFlags(attrs []database.DocumentAttribute, forceFile bool) int {
	flags := 0
	for _, attr := range attrs {
		switch attr.Kind {
		case database.DocAttrVideo:
			flags |= database.MediaFlagVideo
			if attr.RoundMessage {
				flags |= database.MediaFlagRound
			}
			if attr.NoSound {
				flags |= database.MediaFlagNoSound
			}
		case database.DocAttrAudio:
			if attr.Voice {
				flags |= database.MediaFlagVoice
			}
		case database.DocAttrAnimated:
			flags |= database.MediaFlagAnimated
		case database.DocAttrSticker, database.DocAttrCustomEmoji:
			flags |= database.MediaFlagNopremium
		}
	}
	if forceFile {
		flags |= database.MediaFlagForceFile
	}
	return flags
}

func documentAttributesFromTL(attrs []tg.DocumentAttributeClass) []database.DocumentAttribute {
	out := make([]database.DocumentAttribute, 0, len(attrs))
	for _, item := range attrs {
		switch v := item.(type) {
		case *tg.DocumentAttributeImageSize:
			out = append(out, database.DocumentAttribute{Kind: database.DocAttrImageSize, W: v.W, H: v.H})
		case *tg.DocumentAttributeAnimated:
			out = append(out, database.DocumentAttribute{Kind: database.DocAttrAnimated})
		case *tg.DocumentAttributeSticker:
			attr := database.DocumentAttribute{Kind: database.DocAttrSticker, Alt: v.Alt, Mask: v.Mask}
			attr.StickerSetID, attr.StickerSetAccessHash = stickerSetIDs(v.Stickerset)
			out = append(out, attr)
		case *tg.DocumentAttributeVideo:
			out = append(out, database.DocumentAttribute{
				Kind: database.DocAttrVideo, W: v.W, H: v.H, Duration: v.Duration,
				RoundMessage: v.RoundMessage, SupportsStreaming: v.SupportsStreaming,
				NoSound: v.Nosound, VideoCodec: v.VideoCodec,
			})
		case *tg.DocumentAttributeAudio:
			out = append(out, database.DocumentAttribute{
				Kind: database.DocAttrAudio, AudioDuration: v.Duration, Voice: v.Voice,
				Title: v.Title, Performer: v.Performer, Waveform: v.Waveform,
			})
		case *tg.DocumentAttributeFilename:
			out = append(out, database.DocumentAttribute{Kind: database.DocAttrFilename, FileName: v.FileName})
		case *tg.DocumentAttributeCustomEmoji:
			attr := database.DocumentAttribute{
				Kind: database.DocAttrCustomEmoji, Alt: v.Alt, Free: v.Free, TextColor: v.TextColor,
			}
			attr.StickerSetID, attr.StickerSetAccessHash = stickerSetIDs(v.Stickerset)
			out = append(out, attr)
		}
	}
	return out
}

func stickerSetIDs(in tg.InputStickerSetClass) (int64, int64) {
	if set, ok := in.(*tg.InputStickerSetID); ok && set != nil {
		return set.ID, set.AccessHash
	}
	return 0, 0
}
