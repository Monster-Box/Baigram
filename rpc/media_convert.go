package rpc

import (
	"context"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func (d *Dispatcher) messageMediaTL(ctx context.Context, st *database.Store, kind string, id int64, flags int, _ int64) tg.MessageMediaClass {
	if id == 0 {
		return nil
	}
	switch kind {
	case database.MediaKindPhoto:
		photo, err := st.GetLivePhoto(ctx, id)
		if err != nil {
			return nil
		}
		return photoMessageMedia(photo, flags)
	case database.MediaKindDocument:
		doc, err := st.GetDocument(ctx, id)
		if err != nil {
			return nil
		}
		return documentMessageMedia(doc, flags)
	case database.MediaKindContact:
		card, err := d.loadContactCard(ctx, st, id)
		if err != nil {
			return nil
		}
		return contactMessageMedia(card, card.Phone)
	case database.MediaKindGeo:
		geo, err := st.GetGeoPoint(ctx, id)
		if err != nil {
			return nil
		}
		return geoMessageMedia(geo)
	case database.MediaKindVenue:
		venue, err := st.GetVenue(ctx, id)
		if err != nil {
			return nil
		}
		return venueMessageMedia(venue)
	case database.MediaKindDice:
		dice, err := loadDiceMedia(ctx, st, id)
		if err != nil {
			return nil
		}
		return dice
	}
	return nil
}

func photoMessageMedia(photo *database.Photo, flags int) tg.MessageMediaClass {
	out := &tg.MessageMediaPhoto{Photo: photoTL(photo)}
	if flags&database.MediaFlagSpoiler != 0 {
		out.SetSpoiler(true)
	}
	return out
}

func documentMessageMedia(doc *database.Document, flags int) tg.MessageMediaClass {
	out := &tg.MessageMediaDocument{Document: documentTL(doc)}
	if flags&database.MediaFlagSpoiler != 0 {
		out.SetSpoiler(true)
	}
	if flags&database.MediaFlagVideo != 0 {
		out.SetVideo(true)
	}
	if flags&database.MediaFlagRound != 0 {
		out.SetRound(true)
	}
	if flags&database.MediaFlagVoice != 0 {
		out.SetVoice(true)
	}
	if flags&database.MediaFlagNopremium != 0 {
		out.SetNopremium(true)
	}
	return out
}

func documentTL(doc *database.Document) tg.DocumentClass {
	if doc == nil || doc.ID == 0 {
		return &tg.DocumentEmpty{}
	}
	return &tg.Document{
		ID:            doc.ID,
		AccessHash:    doc.AccessHash,
		FileReference: currentFileReference(doc.FileReference),
		Date:          doc.Date,
		MimeType:      doc.MimeType,
		Size:          doc.Size,
		Thumbs:        photoSizesTL(doc.Thumbs),
		DCID:          doc.DCID,
		Attributes:    documentAttributesTL(doc.Attributes),
	}
}

func photoSizesTL(thumbs []database.PhotoSize) []tg.PhotoSizeClass {
	if len(thumbs) == 0 {
		return nil
	}
	out := make([]tg.PhotoSizeClass, 0, len(thumbs))
	for _, size := range thumbs {
		switch size.Kind {
		case database.PhotoSizeKindCached:
			out = append(out, &tg.PhotoCachedSize{Type: size.Type, W: size.W, H: size.H, Bytes: size.Bytes})
		case database.PhotoSizeKindStripped:
			out = append(out, &tg.PhotoStrippedSize{Type: size.Type, Bytes: size.Bytes})
		case database.PhotoSizeKindPath:
			out = append(out, &tg.PhotoPathSize{Type: size.Type, Bytes: size.Bytes})
		case database.PhotoSizeKindProgressive:
			out = append(out, &tg.PhotoSizeProgressive{Type: size.Type, W: size.W, H: size.H, Sizes: size.Sizes})
		default:
			out = append(out, &tg.PhotoSize{Type: size.Type, W: size.W, H: size.H, Size: size.Size})
		}
	}
	return out
}

func documentAttributesTL(attrs []database.DocumentAttribute) []tg.DocumentAttributeClass {
	if len(attrs) == 0 {
		return nil
	}
	out := make([]tg.DocumentAttributeClass, 0, len(attrs))
	for _, attr := range attrs {
		switch attr.Kind {
		case database.DocAttrImageSize:
			out = append(out, &tg.DocumentAttributeImageSize{W: attr.W, H: attr.H})
		case database.DocAttrAnimated:
			out = append(out, &tg.DocumentAttributeAnimated{})
		case database.DocAttrSticker:
			out = append(out, &tg.DocumentAttributeSticker{
				Mask:       attr.Mask,
				Alt:        attr.Alt,
				Stickerset: inputStickerSetTL(attr.StickerSetID, attr.StickerSetAccessHash),
			})
		case database.DocAttrVideo:
			out = append(out, &tg.DocumentAttributeVideo{
				RoundMessage:      attr.RoundMessage,
				SupportsStreaming: attr.SupportsStreaming,
				Nosound:           attr.NoSound,
				Duration:          attr.Duration,
				W:                 attr.W,
				H:                 attr.H,
				VideoCodec:        attr.VideoCodec,
			})
		case database.DocAttrAudio:
			out = append(out, &tg.DocumentAttributeAudio{
				Voice:     attr.Voice,
				Duration:  attr.AudioDuration,
				Title:     attr.Title,
				Performer: attr.Performer,
				Waveform:  attr.Waveform,
			})
		case database.DocAttrFilename:
			out = append(out, &tg.DocumentAttributeFilename{FileName: attr.FileName})
		case database.DocAttrCustomEmoji:
			out = append(out, &tg.DocumentAttributeCustomEmoji{
				Free:       attr.Free,
				TextColor:  attr.TextColor,
				Alt:        attr.Alt,
				Stickerset: inputStickerSetTL(attr.StickerSetID, attr.StickerSetAccessHash),
			})
		}
	}
	return out
}

func inputStickerSetTL(id, accessHash int64) tg.InputStickerSetClass {
	if id == 0 {
		return &tg.InputStickerSetEmpty{}
	}
	return &tg.InputStickerSetID{ID: id, AccessHash: accessHash}
}
