package database

import (
	"context"
	"database/sql"
	"errors"
)

const (
	MediaKindPhoto    = "photo"
	MediaKindDocument = "document"
	MediaKindContact  = "contact"
	MediaKindGeo      = "geo"
	MediaKindVenue    = "venue"
)

const (
	MediaFlagSpoiler    = 1 << 0
	MediaFlagVideo      = 1 << 1
	MediaFlagRound      = 1 << 2
	MediaFlagVoice      = 1 << 3
	MediaFlagNopremium  = 1 << 4
	MediaFlagAnimated   = 1 << 5
	MediaFlagForceFile  = 1 << 6
	MediaFlagNoSound    = 1 << 7
	MediaFlagInvert     = 1 << 8
	MediaFlagNoForwards = 1 << 9
	MediaFlagForceLarge = 1 << 10
	MediaFlagForceSmall = 1 << 11
)

// message edit use by url prev
// edit by: @Showurl
type MessageEditFlags struct {
	Set   int
	Clear int
	// SetMedia replaces the message's media (including clearing it when MediaKind is empty).
	SetMedia   bool
	MediaKind  string
	MediaID    int64
	MediaFlags int
	// SetReplyMarkup replaces the message's reply markup (nil clears it).
	SetReplyMarkup bool
	ReplyMarkup    []byte
}

var basicGroupMediaVisibility = basicGroupVisibleFilter("m")

func (s *Store) MessageReferencesMedia(ctx context.Context, userID int64, kind string, mediaID int64) (bool, error) {
	if userID == 0 || kind == "" || mediaID == 0 {
		return false, nil
	}
	var found int
	err := s.DB.QueryRowContext(ctx,
		`SELECT 1 FROM messages m
		 WHERE ((m.media_kind=? AND m.media_id=?) OR (m.reply_media_kind=? AND m.reply_media_id=?))
		   AND ((m.from_id=? OR m.to_id=?) AND m.to_id>-1000000000 OR `+basicGroupMediaVisibility+`) LIMIT 1`,
		kind, mediaID, kind, mediaID, userID, userID, userID).Scan(&found)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (s *Store) MediaUsedInAnyMessage(ctx context.Context, kind string, mediaID int64) (bool, error) {
	if kind == "" || mediaID == 0 {
		return false, nil
	}
	var found int
	err := s.DB.QueryRowContext(ctx,
		`SELECT 1 FROM messages
		 WHERE (media_kind=? AND media_id=?) OR (reply_media_kind=? AND reply_media_id=?) LIMIT 1`,
		kind, mediaID, kind, mediaID).Scan(&found)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (s *Store) MediaReusableByUser(ctx context.Context, userID int64, kind string, mediaID int64) (bool, error) {
	if userID == 0 || kind == "" || mediaID == 0 {
		return false, nil
	}
	var found int
	err := s.DB.QueryRowContext(ctx,
		`SELECT 1 FROM messages m
		 WHERE ((m.media_kind=? AND m.media_id=? AND (m.media_flags & ?)=0)
		     OR (m.reply_media_kind=? AND m.reply_media_id=? AND (m.reply_media_flags & ?)=0))
		   AND ((m.from_id=? OR m.to_id=?) AND m.to_id>-1000000000 OR `+basicGroupMediaVisibility+`) LIMIT 1`,
		kind, mediaID, MediaFlagNoForwards, kind, mediaID, MediaFlagNoForwards,
		userID, userID, userID).Scan(&found)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (s *Store) CreateMessagePhoto(ctx context.Context, p *Photo) error {
	_, err := s.DB.ExecContext(ctx,
		`INSERT INTO photos (id, owner_id, file_id, access_hash, file_reference, date, dc_id, width, height, size, sizes, thumb)
		 VALUES (?,?,?,?,?,?,?,?,?,?,?,?)`,
		p.ID, p.OwnerID, p.FileID, p.AccessHash, p.FileReference, p.Date, p.DCID,
		p.Width, p.Height, p.Size, p.Sizes, p.Thumb)
	return err
}

func (s *Store) SoftDeletePhoto(ctx context.Context, id int64) error {
	_, err := s.DB.ExecContext(ctx, `UPDATE photos SET deleted_at=NOW() WHERE id=?`, id)
	return err
}

func (s *Store) SetMessageMedia(ctx context.Context, messageID int64, kind string, mediaID int64, flags int, groupedID int64) error {
	_, err := s.DB.ExecContext(ctx,
		`UPDATE messages SET media_kind=?, media_id=?, media_flags=?, grouped_id=? WHERE id=?`,
		kind, mediaID, flags, groupedID, messageID)
	return err
}
