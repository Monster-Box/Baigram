package rpc

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

func writeEmojiTestFixture(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	sets := []struct {
		name       string
		shortName  string
		id         int64
		accessHash int64
		count      int
		hash       int
	}{
		{"AnimatedEmojies", "AnimatedEmojies", 1258816259751983, 6156437904436995071, 599, 101},
		{"EmojiAnimations", "EmojiAnimations", 1258816259751996, -4127991908967610353, 121, 102},
		{"EmojiGenericAnimations", "EmojiGenericAnimations", 2964141614563343, 7846218038678533022, 6, 103},
	}
	manifest := make([]emojiManifestEntry, 0, len(sets))
	for _, set := range sets {
		manifest = append(manifest, emojiManifestEntry{Name: set.name})
		setDir := filepath.Join(dir, set.name)
		tgsDir := filepath.Join(setDir, "tgs")
		if err := os.MkdirAll(tgsDir, 0o755); err != nil {
			t.Fatalf("create emoji fixture dir: %v", err)
		}
		file := emojiSetJSON{
			Set: emojiSetMetaJSON{
				ID:         set.id,
				AccessHash: set.accessHash,
				Title:      set.shortName,
				ShortName:  set.shortName,
				Count:      set.count,
				Hash:       set.hash,
				Official:   true,
				Emojis:     true,
			},
			Packs:     make([]emojiPackJSON, 0, 1),
			Documents: make([]emojiDocJSON, 0, set.count),
		}
		packDocs := make([]int64, 0, set.count)
		for i := 0; i < set.count; i++ {
			id := set.id + int64(i)
			accessHash := set.accessHash + int64(i) + 1
			body := bytes.Repeat([]byte{byte(i%251 + 1)}, 96+(i%4)*48)
			tgsPath := filepath.Join(tgsDir, fmt.Sprintf("%d.tgs", id))
			if err := os.WriteFile(tgsPath, body, 0o644); err != nil {
				t.Fatalf("write emoji tgs fixture: %v", err)
			}
			// written by @showurl
			ref := fmt.Appendf(nil, "emoji-fixture-%s-%d", set.name, i)
			alt := "🙂"
			if i == 0 {
				alt = "😀"
			}
			file.Documents = append(file.Documents, emojiDocJSON{
				ID:            id,
				AccessHash:    accessHash,
				FileReference: emojiJSONBytes{Base64: base64.StdEncoding.EncodeToString(ref)},
				Date:          1700000000 + i,
				MimeType:      "application/x-tgsticker",
				Size:          int64(len(body)),
				DCID:          serverDC,
				Attributes: []emojiAttrJSON{{
					Kind: "DocumentAttributeSticker",
					Alt:  alt,
					Stickerset: &emojiInputSetJSON{
						Kind:       "InputStickerSetID",
						ID:         set.id,
						AccessHash: set.accessHash,
					},
				}},
			})
			packDocs = append(packDocs, id)
		}
		file.Packs = append(file.Packs, emojiPackJSON{Emoticon: "😀", Documents: packDocs})
		body, err := json.Marshal(file)
		if err != nil {
			t.Fatalf("marshal emoji set fixture: %v", err)
		}
		if err := os.WriteFile(filepath.Join(setDir, "set.json"), body, 0o644); err != nil {
			t.Fatalf("write emoji set fixture: %v", err)
		}
	}
	body, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal emoji manifest fixture: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), body, 0o644); err != nil {
		t.Fatalf("write emoji manifest fixture: %v", err)
	}
	return dir
}

func loadTestEmojiSets(t *testing.T) {
	t.Helper()
	if err := LoadEmojiSets(writeEmojiTestFixture(t)); err != nil {
		t.Fatalf("load emoji sets: %v", err)
	}
}

func newEmojiTestDispatcher() *Dispatcher {
	return NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func TestLoadEmojiSets(t *testing.T) {
	loadTestEmojiSets(t)

	cases := []struct {
		input     tg.InputStickerSetClass
		shortName string
		id        int64
		count     int
	}{
		{&tg.InputStickerSetAnimatedEmoji{}, "AnimatedEmojies", 1258816259751983, 599},
		{&tg.InputStickerSetAnimatedEmojiAnimations{}, "EmojiAnimations", 1258816259751996, 121},
		{&tg.InputStickerSetEmojiGenericAnimations{}, "EmojiGenericAnimations", 2964141614563343, 6},
	}
	for _, tc := range cases {
		set := findEmojiSet(tc.input)
		if set == nil {
			t.Fatalf("%s not loaded", tc.shortName)
		}
		if set.meta.ID != tc.id || set.meta.ShortName != tc.shortName || set.meta.Count != tc.count {
			t.Fatalf("%s meta mismatch: id=%d short=%s count=%d", tc.shortName, set.meta.ID, set.meta.ShortName, set.meta.Count)
		}
		if len(set.docs) != tc.count {
			t.Fatalf("%s docs=%d want %d", tc.shortName, len(set.docs), tc.count)
		}
		if len(set.packs) == 0 {
			t.Fatalf("%s packs empty", tc.shortName)
		}
		if got := findEmojiSet(&tg.InputStickerSetShortName{ShortName: strings.ToLower(tc.shortName)}); got != set {
			t.Fatalf("%s short name lookup failed", tc.shortName)
		}
		if got := findEmojiSet(&tg.InputStickerSetID{ID: tc.id, AccessHash: set.meta.AccessHash}); got != set {
			t.Fatalf("%s id lookup failed", tc.shortName)
		}
		if got := findEmojiSet(&tg.InputStickerSetID{ID: tc.id, AccessHash: set.meta.AccessHash ^ 1}); got != nil {
			t.Fatalf("%s accepted wrong access hash", tc.shortName)
		}
		tl := set.toTL()
		if tl.Set.ID != tc.id || len(tl.Documents) != tc.count || len(tl.Packs) != len(set.packs) {
			t.Fatalf("%s TL set malformed", tc.shortName)
		}
		for _, document := range tl.Documents {
			doc, ok := document.(*tg.Document)
			if !ok {
				t.Fatalf("%s document type %T", tc.shortName, document)
			}
			if doc.DCID != serverDC {
				t.Fatalf("%s document %d dc=%d want %d", tc.shortName, doc.ID, doc.DCID, serverDC)
			}
		}
	}

	animated := findEmojiSet(&tg.InputStickerSetAnimatedEmoji{})
	foundEmoji := false
	for _, doc := range animated.docs {
		tl := doc.toTL()
		if tl.ID != doc.id || tl.AccessHash != doc.accessHash || tl.Size != doc.size {
			t.Fatalf("document %d identity mismatch", doc.id)
		}
		if tl.MimeType != "application/x-tgsticker" {
			t.Fatalf("document %d mime=%s", doc.id, tl.MimeType)
		}
		if !bytes.Equal(tl.FileReference, currentFileReference(doc.fileRef)) {
			t.Fatalf("document %d file reference mismatch", doc.id)
		}
		if len(tl.Attributes) != len(doc.attrs) {
			t.Fatalf("document %d attributes=%d want %d", doc.id, len(tl.Attributes), len(doc.attrs))
		}
		for _, attr := range tl.Attributes {
			sticker, ok := attr.(*tg.DocumentAttributeSticker)
			if !ok {
				continue
			}
			if sticker.Alt == "😀" {
				foundEmoji = true
			}
			input, ok := sticker.Stickerset.(*tg.InputStickerSetID)
			if !ok || input.ID != animated.meta.ID || input.AccessHash != animated.meta.AccessHash {
				t.Fatalf("document %d stickerset=%#v", doc.id, sticker.Stickerset)
			}
		}
	}
	if !foundEmoji {
		t.Fatal("animated emoji set has no 😀 document")
	}
}

func TestGetStickerSetHandler(t *testing.T) {
	loadTestEmojiSets(t)
	d := newEmojiTestDispatcher()

	out, wire := callRPCAsWire(t, d, testSession(101), &tg.MessagesGetStickerSetRequest{
		Stickerset: &tg.InputStickerSetAnimatedEmoji{},
	})
	set, ok := out.(*tg.MessagesStickerSet)
	if !ok {
		t.Fatalf("getStickerSet returned %T", out)
	}
	if len(wire) == 0 {
		t.Fatal("getStickerSet wire result empty")
	}
	if set.Set.ShortName != "AnimatedEmojies" || len(set.Documents) != 599 || len(set.Packs) == 0 {
		t.Fatalf("animated set malformed: short=%s docs=%d packs=%d", set.Set.ShortName, len(set.Documents), len(set.Packs))
	}

	for _, input := range []tg.InputStickerSetClass{
		&tg.InputStickerSetAnimatedEmojiAnimations{},
		&tg.InputStickerSetEmojiGenericAnimations{},
		&tg.InputStickerSetShortName{ShortName: "EmojiAnimations"},
		&tg.InputStickerSetID{ID: 2964141614563343, AccessHash: 7846218038678533022},
	} {
		got, ok := callRPCAs(t, d, testSession(202), &tg.MessagesGetStickerSetRequest{Stickerset: input}).(*tg.MessagesStickerSet)
		if !ok {
			t.Fatalf("getStickerSet(%T) returned wrong type", input)
		}
		if len(got.Documents) == 0 || got.Set.ID == 0 {
			t.Fatalf("getStickerSet(%T) empty response", input)
		}
	}

	animated := findEmojiSet(&tg.InputStickerSetAnimatedEmoji{})
	notModified := callRPCAs(t, d, testSession(101), &tg.MessagesGetStickerSetRequest{
		Stickerset: &tg.InputStickerSetAnimatedEmoji{},
		Hash:       animated.meta.Hash,
	})
	if _, ok := notModified.(*tg.MessagesStickerSetNotModified); !ok {
		t.Fatalf("matching hash returned %T", notModified)
	}

	_, err := callRPCAsErr(t, d, testSession(101), &tg.MessagesGetStickerSetRequest{
		Stickerset: &tg.InputStickerSetID{ID: 42, AccessHash: 7},
	})
	requireRPCError(t, err, "STICKERSET_INVALID")

	_, err = callRPCAsErr(t, d, testSession(101), &tg.MessagesGetStickerSetRequest{
		Stickerset: &tg.InputStickerSetShortName{ShortName: "NoSuchSet"},
	})
	requireRPCError(t, err, "STICKERSET_INVALID")

	_, err = callRPCAsErr(t, d, testSession(0), &tg.MessagesGetStickerSetRequest{
		Stickerset: &tg.InputStickerSetAnimatedEmoji{},
	})
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")
}

func TestEmojiDocumentFile(t *testing.T) {
	loadTestEmojiSets(t)
	animated := findEmojiSet(&tg.InputStickerSetAnimatedEmoji{})
	if animated == nil || len(animated.docs) == 0 {
		t.Fatal("animated emoji docs missing")
	}
	doc := animated.docs[0]
	want, err := os.ReadFile(doc.path)
	if err != nil {
		t.Fatalf("read test tgs: %v", err)
	}

	prevSecret := fileReferenceSecret
	SetFileReferenceSecret(nil)
	t.Cleanup(func() { SetFileReferenceSecret(prevSecret) })

	d := newEmojiTestDispatcher()
	// The built-in emoji branch returns before touching the store.
	d.SetStore(&database.Store{})

	fileRef := currentFileReference(doc.fileRef)
	getFile := func(sess *mtp.Session, offset int64, limit int, id, accessHash int64, ref []byte, thumb string) (layerx.Out, error) {
		return callRPCAsErr(t, d, sess, &tg.UploadGetFileRequest{
			Location: &tg.InputDocumentFileLocation{
				ID:            id,
				AccessHash:    accessHash,
				FileReference: ref,
				ThumbSize:     thumb,
			},
			Offset: offset,
			Limit:  limit,
		})
	}

	out, err := getFile(testSession(7), 0, 64, doc.id, doc.accessHash, fileRef, "")
	if err != nil {
		t.Fatalf("emoji download: %v", err)
	}
	file, ok := out.(*tg.UploadFile)
	if !ok {
		t.Fatalf("emoji download returned %T", out)
	}
	if !bytes.Equal(file.Bytes, want[:64]) {
		t.Fatalf("emoji download prefix mismatch: got %d bytes", len(file.Bytes))
	}
	if file.Mtime != doc.date {
		t.Fatalf("emoji mtime=%d want %d", file.Mtime, doc.date)
	}
	if _, ok := file.Type.(*tg.StorageFileUnknown); !ok {
		t.Fatalf("emoji storage type=%T", file.Type)
	}

	out, err = getFile(testSession(7), 32, 1<<20, doc.id, doc.accessHash, fileRef, "")
	if err != nil {
		t.Fatalf("emoji download tail: %v", err)
	}
	file = out.(*tg.UploadFile)
	if !bytes.Equal(file.Bytes, want[32:]) {
		t.Fatalf("emoji download tail mismatch: got %d want %d bytes", len(file.Bytes), len(want)-32)
	}

	_, err = getFile(testSession(7), int64(len(want))+1, 64, doc.id, doc.accessHash, fileRef, "")
	requireRPCError(t, err, "OFFSET_INVALID")

	_, err = getFile(testSession(7), -1, 64, doc.id, doc.accessHash, fileRef, "")
	requireRPCError(t, err, "OFFSET_INVALID")

	_, err = getFile(testSession(7), 0, -1, doc.id, doc.accessHash, fileRef, "")
	requireRPCError(t, err, "LIMIT_INVALID")

	_, err = getFile(testSession(7), 0, 64, doc.id, doc.accessHash^1, fileRef, "")
	requireRPCError(t, err, "FILE_ID_INVALID")

	_, err = getFile(testSession(7), 0, 64, doc.id, doc.accessHash, []byte("bad-file-reference"), "")
	requireRPCError(t, err, "FILE_REFERENCE_INVALID")

	_, err = getFile(testSession(7), 0, 64, doc.id, doc.accessHash, fileRef, "m")
	requireRPCError(t, err, "LOCATION_INVALID")

	_, err = getFile(testSession(0), 0, 64, doc.id, doc.accessHash, fileRef, "")
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")

	// Rotated references issued for the current window must validate too.
	SetFileReferenceSecret([]byte("emoji-unit-secret"))
	rotated := currentFileReference(doc.fileRef)
	out, err = getFile(testSession(7), 0, 32, doc.id, doc.accessHash, rotated, "")
	if err != nil {
		t.Fatalf("rotated emoji download: %v", err)
	}
	file = out.(*tg.UploadFile)
	if !bytes.Equal(file.Bytes, want[:32]) {
		t.Fatal("rotated emoji download mismatch")
	}
}

func TestSetTypingEmojiInteraction(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "TypeA")
	bob := newTestUser(t, st, "TypeB")
	carol := newTestUser(t, st, "TypeC")

	now := int(time.Now().Unix())
	msg, err := st.SendMessage(ctx, alice.ID, bob.ID, "hi", now)
	if err != nil {
		t.Fatalf("send message: %v", err)
	}
	secretMsg, err := st.SendMessage(ctx, bob.ID, carol.ID, "secret", now)
	if err != nil {
		t.Fatalf("send secret message: %v", err)
	}

	var pushedUser int64
	var pushed bin.Object
	d.SetPusher(func(userID int64, obj bin.Object) int {
		pushedUser, pushed = userID, obj
		return 1
	})
	peer := &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash}

	out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSetTypingRequest{
		Peer: peer,
		Action: &tg.SendMessageEmojiInteraction{
			Emoticon:    "👍",
			MsgID:       int(msg.ID),
			Interaction: tg.DataJSON{Data: `{"v":1}`},
		},
	})
	if err != nil {
		t.Fatalf("setTyping emoji interaction: %v", err)
	}
	if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("setTyping returned %T", out)
	}
	if pushedUser != bob.ID {
		t.Fatalf("push target=%d want %d", pushedUser, bob.ID)
	}
	updates, ok := pushed.(*tg.Updates)
	if !ok || len(updates.Updates) != 1 {
		t.Fatalf("push=%#v", pushed)
	}
	typing, ok := updates.Updates[0].(*tg.UpdateUserTyping)
	if !ok || typing.UserID != alice.ID {
		t.Fatalf("update=%#v", updates.Updates[0])
	}
	action, ok := typing.Action.(*tg.SendMessageEmojiInteraction)
	if !ok || action.Emoticon != "👍" || action.MsgID != int(msg.ID) || action.Interaction.Data != `{"v":1}` {
		t.Fatalf("action=%#v", typing.Action)
	}

	// A message from another conversation must not be addressable.
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSetTypingRequest{
		Peer: peer,
		Action: &tg.SendMessageEmojiInteraction{
			Emoticon:    "👍",
			MsgID:       int(secretMsg.ID),
			Interaction: tg.DataJSON{Data: `{}`},
		},
	})
	requireRPCError(t, err, "MESSAGE_ID_INVALID")

	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSetTypingRequest{
		Peer: peer,
		Action: &tg.SendMessageEmojiInteraction{
			Emoticon:    "👍",
			MsgID:       0,
			Interaction: tg.DataJSON{Data: `{}`},
		},
	})
	requireRPCError(t, err, "MESSAGE_ID_INVALID")

	pushedUser, pushed = 0, nil
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSetTypingRequest{
		Peer:   peer,
		Action: &tg.SendMessageEmojiInteractionSeen{Emoticon: "👍"},
	})
	if err != nil {
		t.Fatalf("setTyping emoji interaction seen: %v", err)
	}
	updates, ok = pushed.(*tg.Updates)
	if !ok || len(updates.Updates) != 1 {
		t.Fatalf("seen push=%#v", pushed)
	}
	typing, ok = updates.Updates[0].(*tg.UpdateUserTyping)
	if !ok || typing.UserID != alice.ID {
		t.Fatalf("seen update=%#v", updates.Updates[0])
	}
	if seen, ok := typing.Action.(*tg.SendMessageEmojiInteractionSeen); !ok || seen.Emoticon != "👍" {
		t.Fatalf("seen action=%#v", typing.Action)
	}

	_, err = callRPCAsErr(t, d, testSession(0), &tg.MessagesSetTypingRequest{
		Peer: peer,
		Action: &tg.SendMessageEmojiInteraction{
			Emoticon:    "👍",
			MsgID:       int(msg.ID),
			Interaction: tg.DataJSON{Data: `{}`},
		},
	})
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")
}

func TestFetchedDiceSets(t *testing.T) {
	dir := filepath.Join("..", "data", "dice-fetch")
	if _, err := os.Stat(filepath.Join(dir, "manifest.json")); os.IsNotExist(err) {
		t.Skip("fetched dice assets not present")
	}
	loadTestEmojiSets(t)
	if err := LoadDiceSets(dir); err != nil {
		t.Fatal(err)
	}
	if findEmojiSet(&tg.InputStickerSetShortName{ShortName: "AnimatedEmojies"}) == nil {
		t.Fatal("ordinary emoji set lost after dice merge")
	}
	cases := []struct {
		emoji   string
		count   int
		indexed bool
	}{
		{"\U0001f3b2", 7, true},
		{"\U0001f3af", 7, true},
		{"\U0001f3b3", 7, true},
		{"\u26bd", 6, true},
		{"\U0001f3c0", 6, true},
		{"\U0001f3b0", 21, false},
	}
	for _, tc := range cases {
		set := findEmojiSet(&tg.InputStickerSetDice{Emoticon: tc.emoji + "\ufe0f"})
		if set == nil {
			t.Fatalf("dice set not found for %q", tc.emoji)
		}
		if len(set.docs) != tc.count {
			t.Fatalf("%q: got %d documents, want %d", tc.emoji, len(set.docs), tc.count)
		}
		for i, doc := range set.docs {
			if doc.dcID != 2 {
				t.Errorf("%q document %d: dc = %d", tc.emoji, i, doc.dcID)
			}
			if !tc.indexed {
				continue
			}
			label := "#\u20e3"
			if i > 0 {
				label = fmt.Sprintf("%d\u20e3", i)
			}
			found := false
			for _, pack := range set.packs {
				if strings.ReplaceAll(pack.Emoticon, "\ufe0f", "") == label && len(pack.Documents) == 1 && pack.Documents[0] == doc.id {
					found = true
					break
				}
			}
			if !found {
				t.Errorf("%q document %d does not match its numbered pack", tc.emoji, i)
			}
		}
		if !tc.indexed && len(set.packs) != 10 {
			t.Errorf("slots: got %d packs, want 10", len(set.packs))
		}

	}
}
