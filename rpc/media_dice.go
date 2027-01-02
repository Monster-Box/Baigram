package rpc

import (
	"context"
	"crypto/rand"
	"fmt"
	"math/big"
	"strings"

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

// Dice results must not be exposed before the sender commits to delivery.
func rejectScheduledDice(scheduleDate int, medias ...tg.InputMediaClass) error {
	if scheduleDate == 0 {
		return nil
	}
	for _, media := range medias {
		if _, dice := media.(*tg.InputMediaDice); dice {
			return authErr(400, tg.ErrScheduleDateInvalid)
		}
	}
	return nil
}

func diceFingerprint(emoticon string) string {
	return fmt.Sprintf("dice:%q", strings.ReplaceAll(emoticon, "\ufe0f", ""))
}

func createDiceMedia(ctx context.Context, st *database.Store, emoticon string) (int64, *tg.MessageMediaDice, error) {
	emoji, max := diceSpec(emoticon)
	if max == 0 {
		return 0, nil, authErr(400, "MEDIA_INVALID")
	}
	value, err := rand.Int(rand.Reader, big.NewInt(max))
	if err != nil {
		return 0, nil, err
	}
	media := &tg.MessageMediaDice{Emoticon: emoji, Value: int(value.Int64() + 1)}
	var buf bin.Buffer
	if err := media.Encode(&buf); err != nil {
		return 0, nil, err
	}
	id, err := randomContactCardID()
	if err != nil {
		return 0, nil, err
	}
	if err := st.CreateDiceMedia(ctx, id, buf.Buf); err != nil {
		return 0, nil, err
	}
	return id, media, nil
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
