package rpc

import (
	"context"
	"crypto/rand"
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func diceSpec(emoticon string) (string, int64) {
	emoji := strings.ReplaceAll(emoticon, "\ufe0f", "")
	switch emoji {
	case "\U0001f3b2", "\U0001f3af", "\U0001f3b3":
		return emoji, 6
	case "\u26bd", "\U0001f3c0":
		return emoji, 5
	case "\U0001f3b0":
		return emoji, 64
	default:
		return "", 0
	}
}

func diceFingerprint(emoticon string) string {
	return fmt.Sprintf("dice:%q", strings.ReplaceAll(emoticon, "\ufe0f", ""))
}

// buildDiceMedia validates emoticon and, when roll is true, picks the final
// value. Scheduled dice are stored with roll=false as a value-0 placeholder
// ("result not known yet") and rolled when they are delivered.
func buildDiceMedia(emoticon string, roll bool) (*tg.MessageMediaDice, error) {
	emoji, max := diceSpec(emoticon)
	if max == 0 {
		return nil, authErr(400, "MEDIA_INVALID")
	}
	value := 0
	if roll {
		v, err := rand.Int(rand.Reader, big.NewInt(max))
		if err != nil {
			return nil, err
		}
		value = int(v.Int64() + 1)
	}
	return &tg.MessageMediaDice{Emoticon: emoji, Value: value}, nil
}

func storeDiceMedia(ctx context.Context, st *database.Store, media *tg.MessageMediaDice) (int64, error) {
	var buf bin.Buffer
	if err := media.Encode(&buf); err != nil {
		return 0, err
	}
	id, err := randomContactCardID()
	if err != nil {
		return 0, err
	}
	if err := st.CreateDiceMedia(ctx, id, buf.Buf); err != nil {
		return 0, err
	}
	return id, nil
}

func createDiceMedia(ctx context.Context, st *database.Store, emoticon string) (int64, *tg.MessageMediaDice, error) {
	media, err := buildDiceMedia(emoticon, true)
	if err != nil {
		return 0, nil, err
	}
	id, err := storeDiceMedia(ctx, st, media)
	if err != nil {
		return 0, nil, err
	}
	return id, media, nil
}

// createScheduledDiceMedia stores an unrolled placeholder for a scheduled
// dice message so its result cannot be known before delivery.
func createScheduledDiceMedia(ctx context.Context, st *database.Store, emoticon string) (int64, *tg.MessageMediaDice, error) {
	media, err := buildDiceMedia(emoticon, false)
	if err != nil {
		return 0, nil, err
	}
	id, err := storeDiceMedia(ctx, st, media)
	if err != nil {
		return 0, nil, err
	}
	return id, media, nil
}

// prepareScheduledDice returns the media id to deliver right before sending a
// scheduled message. A value-0 dice placeholder is never mutated: a fresh
// rolled dice row is created instead, so the placeholder exposed through
// scheduled history can never reveal the result. Already-rolled dice (e.g. a
// scheduled forward) are returned unchanged. If a previous delivery attempt
// already committed the message with this random_id, its rolled row is reused
// so the send dedupe matches instead of rolling a new media id and failing
// with RANDOM_ID_DUPLICATE on every retry. The returned cleanup callback
// removes the freshly created row when it is not referenced by a delivered
// message; it is nil when no new row was created.
func (d *Dispatcher) prepareScheduledDice(ctx context.Context, st *database.Store, ownerID, randomID int64, mediaKind string, mediaID int64) (int64, func(), error) {
	if st == nil || mediaKind != database.MediaKindDice || mediaID == 0 {
		return mediaID, nil, nil
	}
	placeholder, err := loadDiceMedia(ctx, st, mediaID)
	if err != nil {
		return 0, nil, err
	}
	if placeholder.Value != 0 {
		return mediaID, nil, nil
	}
	if randomID != 0 {
		existing, ok, err := st.FindMessageByRandomID(ctx, ownerID, randomID)
		if err != nil {
			return 0, nil, err
		}
		if ok && existing != nil && existing.MediaKind == database.MediaKindDice && existing.MediaID != 0 {
			if committed, err := loadDiceMedia(ctx, st, existing.MediaID); err == nil &&
				committed.Emoticon == placeholder.Emoticon && committed.Value != 0 {
				return existing.MediaID, nil, nil
			}
		}
	}
	rolledID, _, err := createDiceMedia(ctx, st, placeholder.Emoticon)
	if err != nil {
		return 0, nil, err
	}
	cleanup := func() {
		cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := st.DeleteUnreferencedDiceMedia(cctx, rolledID); err != nil {
			d.log.Warn("scheduled: cleanup rolled dice", "media_id", rolledID, "err", err)
		}
	}
	return rolledID, cleanup, nil
}

func loadDiceMedia(ctx context.Context, st *database.Store, id int64) (*tg.MessageMediaDice, error) {
	raw, err := st.GetDiceMedia(ctx, id)
	if err != nil {
		return nil, err
	}
	var media tg.MessageMediaDice
	if err := media.Decode(&bin.Buffer{Buf: raw}); err != nil {
		return nil, err
	}
	return &media, nil
}
