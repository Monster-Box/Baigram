package rpc

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/gotd/td/tg"
)

func TestFetchedDiceSetsLoad(t *testing.T) {
	dir := os.Getenv("DICE_TEST_DIR")
	if dir == "" {
		t.Skip("DICE_TEST_DIR not set")
	}
	loadTestEmojiSets(t)
	if err := LoadDiceSets(dir); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		emoji string
		count int
	}{
		{"\U0001f3b2", 7},
		{"\U0001f3af", 7},
		{"\U0001f3b3", 7},
		{"\u26bd", 6},
		{"\U0001f3c0", 6},
		{"\U0001f3b0", 21},
	}
	for _, tc := range cases {
		set := findEmojiSet(&tg.InputStickerSetDice{Emoticon: tc.emoji})
		if set == nil || len(set.docs) != tc.count {
			t.Fatalf("set %s has wrong document count", tc.emoji)
		}
		for i, doc := range set.docs {
			if doc.dcID != 2 {
				t.Errorf("%s document %d has DC %d", tc.emoji, i, doc.dcID)
			}
			if tc.count == 21 || i == 0 { // Index 0 is preview; slots use component stickers.
				continue
			}
			label := "#\u20e3"
			if i > 0 {
				label = fmt.Sprintf("%d\u20e3", i)
			}
			found := false
			for _, pack := range set.packs {
				if strings.ReplaceAll(pack.Emoticon, "\ufe0f", "") != label {
					continue
				}
				for _, id := range pack.Documents {
					if id == doc.id {
						found = true
					}
				}
			}
			if !found {
				t.Errorf("%s document %d does not match pack %s", tc.emoji, i, label)
			}
		}
	}
}
