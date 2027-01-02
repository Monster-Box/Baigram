package rpc

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/gotd/td/tg"
)

func TestLoadDiceSetsPreservesOrder(t *testing.T) {
	loadTestEmojiSets(t)
	dir := writeEmojiTestFixture(t)
	path := filepath.Join(dir, "EmojiGenericAnimations", "set.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var file emojiSetJSON
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	file.Set.ID = 999000
	file.Set.ShortName = "AnimatedPenalty"
	for i, j := 0, len(file.Documents)-1; i < j; i, j = i+1, j-1 {
		file.Documents[i], file.Documents[j] = file.Documents[j], file.Documents[i]
	}
	raw, err = json.Marshal(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0644); err != nil {
		t.Fatal(err)
	}
	raw, err = json.Marshal([]emojiManifestEntry{{Name: "EmojiGenericAnimations"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), raw, 0644); err != nil {
		t.Fatal(err)
	}
	if err := LoadDiceSets(dir); err != nil {
		t.Fatal(err)
	}
	set := findEmojiSet(&tg.InputStickerSetDice{Emoticon: "\u26bd\ufe0f"})
	if set == nil || len(set.docs) != len(file.Documents) {
		t.Fatal("dice set missing or wrong document count")
	}
	for i, doc := range set.docs {
		if doc.id != file.Documents[i].ID {
			t.Fatalf("document %d: got %d, want %d", i, doc.id, file.Documents[i].ID)
		}
	}
	out, wire := callRPCAsWire(t, newEmojiTestDispatcher(), testSession(101), &tg.MessagesGetStickerSetRequest{Stickerset: &tg.InputStickerSetDice{Emoticon: "\u26bd"}})
	got, ok := out.(*tg.MessagesStickerSet)
	if !ok || len(wire) == 0 {
		t.Fatalf("getStickerSet returned %T or empty wire", out)
	}
	if len(got.Documents) != len(file.Documents) {
		t.Fatalf("getStickerSet returned %d documents", len(got.Documents))
	}
	for i, class := range got.Documents {
		doc, ok := class.(*tg.Document)
		if !ok || doc.ID != file.Documents[i].ID {
			t.Fatalf("getStickerSet document %d = %v", i, class)
		}
	}
	if findEmojiSet(&tg.InputStickerSetAnimatedEmoji{}) == nil {
		t.Fatal("loading dice replaced animated emoji")
	}
}
