package rpc

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func writeThemeTestFixture(t *testing.T) (string, []byte, []byte, []byte) {
	t.Helper()
	dir := t.TempDir()
	themeDocBytes := append([]byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}, bytes.Repeat([]byte("th"), 48)...)
	wallDocBytes := append([]byte{0xff, 0xd8, 0xff, 0xe0}, bytes.Repeat([]byte("bg"), 80)...)
	thumbBytes := append([]byte{0xff, 0xd8, 0xff, 0xe0}, bytes.Repeat([]byte("tb"), 24)...)

	if err := os.MkdirAll(filepath.Join(dir, "documents"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "thumbs", "m"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "documents", "6001.png"), themeDocBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "documents", "6101.jpg"), wallDocBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "thumbs", "m", "6101.jpg"), thumbBytes, 0o644); err != nil {
		t.Fatal(err)
	}

	bg := 0x112233
	bg2 := 0x445566
	outbox := 0xff00ff00
	installs := 42
	stripped := base64.StdEncoding.EncodeToString([]byte{0x01, 0x08, 0x08})
	wallDoc := &wallPaperDocJSON{
		ID:            6101,
		AccessHash:    7101,
		FileReference: wallPaperJSONBytes{Base64: base64.StdEncoding.EncodeToString([]byte("theme-bg-ref-6101"))},
		Date:          1700000000,
		MimeType:      "image/jpeg",
		Size:          int64(len(wallDocBytes)),
		DCID:          4,
		File:          "documents/6101.jpg",
		Attributes: []wallPaperAttrJSON{
			{Kind: "DocumentAttributeImageSize", W: 1080, H: 1920},
		},
		Thumbs: []wallPaperThumbJSON{
			{Kind: "PhotoStrippedSize", Type: "i", Bytes: &wallPaperJSONBytes{Base64: stripped}},
			{Kind: "PhotoSize", Type: "m", W: 180, H: 320, Size: len(thumbBytes), File: "thumbs/m/6101.jpg"},
		},
	}
	manifest := themeManifestJSON{
		FetchedAt:      time.Now().UTC(),
		Format:         "android",
		ThemesHash:     111222,
		ChatThemesHash: 333444,
		Themes: []themeJSON{
			{
				ID:            3001,
				AccessHash:    8001,
				Slug:          "aurora",
				Title:         "Aurora",
				InstallsCount: &installs,
				Document: &wallPaperDocJSON{
					ID:            6001,
					AccessHash:    7001,
					FileReference: wallPaperJSONBytes{Base64: base64.StdEncoding.EncodeToString([]byte("theme-file-ref"))},
					Date:          1700000001,
					MimeType:      "image/png",
					Size:          int64(len(themeDocBytes)),
					DCID:          4,
					File:          "documents/6001.png",
				},
				Settings: []themeSettingsJSON{
					{
						MessageColorsAnimated: true,
						BaseTheme:             "night",
						AccentColor:           0xff112233,
						OutboxAccentColor:     &outbox,
						MessageColors:         []int{1, 2, 3},
						Wallpaper: &wallPaperJSON{
							ID:         4001,
							Type:       "wallPaper",
							Pattern:    true,
							AccessHash: 9001,
							Slug:       "bg-slug",
							Settings: &wallPaperSettingsJSON{
								BackgroundColor: &bg,
								Blur:            true,
							},
							Document: wallDoc,
						},
					},
				},
			},
			{
				ID:      3002,
				Default: true,
				Slug:    "plain",
				Title:   "Plain",
				Settings: []themeSettingsJSON{
					{
						BaseTheme: "day",
						Wallpaper: &wallPaperJSON{
							ID:      4101,
							Type:    "wallPaperNoFile",
							Default: true,
							Settings: &wallPaperSettingsJSON{
								BackgroundColor:       &bg,
								SecondBackgroundColor: &bg2,
							},
						},
					},
				},
			},
		},
		ChatThemes: []themeJSON{
			{
				ID:         3003,
				AccessHash: 8003,
				Slug:       "chat-cat",
				Title:      "Cat",
				ForChat:    true,
				Emoticon:   "🐱",
				Settings: []themeSettingsJSON{
					{
						BaseTheme: "classic",
						Wallpaper: &wallPaperJSON{
							ID:         4002,
							Type:       "wallPaper",
							AccessHash: 9002,
							Slug:       "cat-bg",
							Document:   wallDoc,
						},
					},
				},
			},
			{
				ID:         3004,
				AccessHash: 8004,
				Slug:       "chat-dog",
				Title:      "Dog",
				ForChat:    true,
				Emoticon:   "🐶",
				Settings: []themeSettingsJSON{
					{BaseTheme: "tinted", AccentColor: 0xffabcdef},
				},
			},
		},
	}
	body, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "themes.json"), body, 0o644); err != nil {
		t.Fatal(err)
	}
	return dir, themeDocBytes, wallDocBytes, thumbBytes
}

func saveAndRestoreThemes(t *testing.T) {
	t.Helper()
	themesMu.RLock()
	prev := themes
	themesMu.RUnlock()
	t.Cleanup(func() {
		themesMu.Lock()
		themes = prev
		themesMu.Unlock()
	})
}

func TestThemesRPC(t *testing.T) {
	saveAndRestoreThemes(t)
	dir, themeDocBytes, wallDocBytes, thumbBytes := writeThemeTestFixture(t)
	if err := LoadThemes(dir); err != nil {
		t.Fatalf("LoadThemes: %v", err)
	}

	prevSecret := fileReferenceSecret
	SetFileReferenceSecret(nil)
	t.Cleanup(func() { SetFileReferenceSecret(prevSecret) })

	d := newWallPaperTestDispatcher()
	d.SetStore(&database.Store{})

	// Unauthenticated requests must be rejected.
	_, err := callRPCAsErr(t, d, testSession(0), &tg.AccountGetThemesRequest{Format: "android"})
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")
	_, err = callRPCAsErr(t, d, testSession(0), &tg.AccountGetThemeRequest{Theme: &tg.InputTheme{ID: 3001, AccessHash: 8001}})
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")
	_, err = callRPCAsErr(t, d, testSession(0), &tg.AccountGetChatThemesRequest{})
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")

	// account.getThemes returns all account themes on wire.
	out, wire := callRPCAsWire(t, d, testSession(101), &tg.AccountGetThemesRequest{Format: "android"})
	if len(wire) == 0 {
		t.Fatal("getThemes wire empty")
	}
	list, ok := out.(*tg.AccountThemes)
	if !ok {
		t.Fatalf("getThemes returned %T", out)
	}
	if list.Hash == 0 || len(list.Themes) != 2 {
		t.Fatalf("getThemes hash=%d len=%d", list.Hash, len(list.Themes))
	}
	if !firstDefault(t, list.Themes[0]) || !firstDefault(t, list.Themes[1]) {
		t.Fatal("non-tdesktop getThemes must mark every theme default")
	}
	first := list.Themes[0]
	if first.ID != 3001 || first.Title != "Aurora" || first.Slug != "aurora" {
		t.Fatalf("theme[0] = %+v", first)
	}
	if doc, ok := first.Document.(*tg.Document); !ok || doc.ID != 6001 || doc.DCID != serverDC {
		t.Fatalf("theme doc=%T, want doc 6001 on serverDC", first.Document)
	}
	if emoticon, ok := first.GetEmoticon(); ok && emoticon != "" {
		t.Fatalf("unexpected emoticon %q", emoticon)
	}
	if n, ok := first.GetInstallsCount(); !ok || n != 42 {
		t.Fatalf("installs_count=%d ok=%v", n, ok)
	}
	settings, ok := first.GetSettings()
	if !ok || len(settings) != 5 {
		t.Fatalf("settings=%v ok=%v", settings, ok)
	}
	wantBases := []string{"classic", "day", "night", "tinted", "arctic"}
	for i, want := range wantBases {
		if got := baseThemeName(settings[i].BaseTheme); got != want {
			t.Fatalf("settings[%d] base theme=%s, want %s", i, got, want)
		}
	}
	s0 := settings[0]
	if s0.AccentColor != 0xff112233 || !s0.MessageColorsAnimated {
		t.Fatalf("settings[0]=%+v", s0)
	}
	if c, ok := s0.GetOutboxAccentColor(); !ok || c != 0xff00ff00 {
		t.Fatalf("outbox_accent_color=%d ok=%v", c, ok)
	}
	if colors, ok := s0.GetMessageColors(); !ok || len(colors) != 3 {
		t.Fatalf("message_colors=%v ok=%v", colors, ok)
	}
	wp, ok := s0.GetWallpaper()
	if !ok {
		t.Fatal("settings[0] missing wallpaper")
	}
	wall, ok := wp.(*tg.WallPaper)
	if !ok || wall.ID != 4001 || wall.Slug != "bg-slug" {
		t.Fatalf("wallpaper=%#v", wp)
	}
	if wdoc, ok := wall.Document.(*tg.Document); !ok || wdoc.ID != 6101 {
		t.Fatalf("wallpaper doc=%T", wall.Document)
	}

	// Matching hash returns AccountThemesNotModified, and the hash is per-format.
	notMod := callRPCAs(t, d, testSession(101), &tg.AccountGetThemesRequest{Format: "android", Hash: list.Hash})
	if _, ok := notMod.(*tg.AccountThemesNotModified); !ok {
		t.Fatalf("matching hash returned %T", notMod)
	}
	tdOut := callRPCAs(t, d, testSession(101), &tg.AccountGetThemesRequest{Format: "tdesktop"})
	tdList, ok := tdOut.(*tg.AccountThemes)
	if !ok {
		t.Fatalf("tdesktop getThemes returned %T", tdOut)
	}
	// TDesktop only receives themes that ship a .tdesktop-theme document.
	if len(tdList.Themes) != 1 || tdList.Themes[0].ID != 3001 {
		t.Fatalf("tdesktop themes=%+v, want only document-backed theme 3001", tdList.Themes)
	}
	if tdList.Themes[0].GetDefault() {
		t.Fatal("tdesktop cloud theme must not be forced default")
	}
	if tdList.Hash == 0 {
		t.Fatal("tdesktop getThemes hash must be non-zero")
	}
	tdNotMod := callRPCAs(t, d, testSession(101), &tg.AccountGetThemesRequest{Format: "tdesktop", Hash: tdList.Hash})
	if _, ok := tdNotMod.(*tg.AccountThemesNotModified); !ok {
		t.Fatalf("matching tdesktop hash returned %T", tdNotMod)
	}

	// account.getTheme resolves by ID+AccessHash and by slug.
	gotByID := callRPCAs(t, d, testSession(101), &tg.AccountGetThemeRequest{
		Format: "android",
		Theme:  &tg.InputTheme{ID: 3001, AccessHash: 8001},
	})
	if g, ok := gotByID.(*tg.Theme); !ok || g.ID != 3001 {
		t.Fatalf("getTheme by id returned %#v", gotByID)
	}
	gotBySlug := callRPCAs(t, d, testSession(101), &tg.AccountGetThemeRequest{
		Format: "android",
		Theme:  &tg.InputThemeSlug{Slug: "chat-cat"},
	})
	if g, ok := gotBySlug.(*tg.Theme); !ok || g.ID != 3003 || !g.ForChat {
		t.Fatalf("getTheme by slug returned %#v, want id=3003 chat theme", gotBySlug)
	} else if emoji, ok := g.GetEmoticon(); !ok || emoji != "🐱" {
		t.Fatalf("chat theme emoticon=%q ok=%v", emoji, ok)
	}
	_, err = callRPCAsErr(t, d, testSession(101), &tg.AccountGetThemeRequest{
		Theme: &tg.InputTheme{ID: 3001, AccessHash: 8001 ^ 1},
	})
	requireRPCError(t, err, "THEME_INVALID")
	_, err = callRPCAsErr(t, d, testSession(101), &tg.AccountGetThemeRequest{
		Theme: &tg.InputThemeSlug{Slug: "missing"},
	})
	requireRPCError(t, err, "THEME_SLUG_INVALID")
	_, err = callRPCAsErr(t, d, testSession(101), &tg.AccountGetThemeRequest{
		Theme: &tg.InputThemeSlug{Slug: "  "},
	})
	requireRPCError(t, err, "THEME_SLUG_INVALID")

	// account.getChatThemes returns chat themes and supports caching.
	chatOut, chatWire := callRPCAsWire(t, d, testSession(101), &tg.AccountGetChatThemesRequest{})
	if len(chatWire) == 0 {
		t.Fatal("getChatThemes wire empty")
	}
	chatList, ok := chatOut.(*tg.AccountThemes)
	if !ok {
		t.Fatalf("getChatThemes returned %T", chatOut)
	}
	if chatList.Hash == 0 || len(chatList.Themes) != 2 {
		t.Fatalf("getChatThemes hash=%d len=%d", chatList.Hash, len(chatList.Themes))
	}
	chatFirst := chatList.Themes[0]
	if chatFirst.ID != 3003 || !chatFirst.ForChat {
		t.Fatalf("chat theme[0]=%+v", chatFirst)
	}
	if !firstDefault(t, chatFirst) {
		t.Fatal("first chat theme must be default")
	}
	if s4, ok := chatList.Themes[1].GetSettings(); !ok || len(s4) != 5 || baseThemeName(s4[0].BaseTheme) != "classic" {
		t.Fatalf("second chat theme settings=%v ok=%v, want 5 expanded bases", s4, ok)
	}
	if emoji, ok := chatFirst.GetEmoticon(); !ok || emoji != "🐱" {
		t.Fatalf("chat theme[0] emoticon=%q ok=%v", emoji, ok)
	}
	chatSettings, ok := chatFirst.GetSettings()
	if !ok || len(chatSettings) != 5 {
		t.Fatalf("chat theme settings=%v ok=%v", chatSettings, ok)
	}
	if cwp, ok := chatSettings[0].GetWallpaper(); !ok {
		t.Fatal("chat theme settings missing wallpaper")
	} else if cw, ok := cwp.(*tg.WallPaper); !ok || cw.ID != 4002 {
		t.Fatalf("chat theme wallpaper=%#v", cwp)
	}
	chatNotMod := callRPCAs(t, d, testSession(101), &tg.AccountGetChatThemesRequest{Hash: chatList.Hash})
	if _, ok := chatNotMod.(*tg.AccountThemesNotModified); !ok {
		t.Fatalf("matching chat hash returned %T", chatNotMod)
	}

	// Theme-embedded wallpapers (and their slugs/theme-slug aliases) resolve
	// through account.getWallPaper.
	wpByID := callRPCAs(t, d, testSession(101), &tg.AccountGetWallPaperRequest{
		Wallpaper: &tg.InputWallPaper{ID: 4001, AccessHash: 9001},
	})
	if tw, ok := wpByID.(*tg.WallPaper); !ok || tw.ID != 4001 || tw.Slug != "bg-slug" || !tw.Pattern {
		t.Fatalf("theme wallpaper by id=%#v", wpByID)
	} else if wdoc, ok := tw.Document.(*tg.Document); !ok || wdoc.ID != 6101 {
		t.Fatalf("theme wallpaper doc=%T", tw.Document)
	}
	for slug, wantID := range map[string]int64{"bg-slug": 4001, "aurora": 4001, "cat-bg": 4002, "chat-cat": 4002} {
		got := callRPCAs(t, d, testSession(101), &tg.AccountGetWallPaperRequest{
			Wallpaper: &tg.InputWallPaperSlug{Slug: slug},
		})
		tw, ok := got.(*tg.WallPaper)
		if !ok || tw.ID != wantID {
			t.Fatalf("theme wallpaper slug %q returned %#v, want wallpaper %d", slug, got, wantID)
		}
	}
	noFileOut := callRPCAs(t, d, testSession(101), &tg.AccountGetWallPaperRequest{
		Wallpaper: &tg.InputWallPaperNoFile{ID: 4101},
	})
	nf, ok := noFileOut.(*tg.WallPaperNoFile)
	if !ok || nf.ID != 4101 {
		t.Fatalf("theme nofile wallpaper=%#v", noFileOut)
	}
	if s, ok := nf.GetSettings(); !ok || s.BackgroundColor != 0x112233 {
		t.Fatalf("theme nofile settings=%v ok=%v", s, ok)
	}
	// A slugless nested wallpaper must not gain a theme-slug alias.
	_, err = callRPCAsErr(t, d, testSession(101), &tg.AccountGetWallPaperRequest{
		Wallpaper: &tg.InputWallPaperSlug{Slug: "plain"},
	})
	requireRPCError(t, err, "WALLPAPER_INVALID")
	_, err = callRPCAsErr(t, d, testSession(101), &tg.AccountGetWallPaperRequest{
		Wallpaper: &tg.InputWallPaper{ID: 4001, AccessHash: 9001 ^ 1},
	})
	requireRPCError(t, err, "WALLPAPER_INVALID")
	_, err = callRPCAsErr(t, d, testSession(101), &tg.AccountGetWallPaperRequest{
		Wallpaper: &tg.InputWallPaperSlug{Slug: "no-such-wallpaper"},
	})
	requireRPCError(t, err, "WALLPAPER_INVALID")

	// upload.getFile serves theme document, wallpaper document and thumbnail.
	themeDoc := first.Document.(*tg.Document)
	themeFileOut, err := callRPCAsErr(t, d, testSession(7), &tg.UploadGetFileRequest{
		Location: &tg.InputDocumentFileLocation{
			ID:            themeDoc.ID,
			AccessHash:    themeDoc.AccessHash,
			FileReference: themeDoc.FileReference,
		},
		Offset: 0,
		Limit:  32,
	})
	if err != nil {
		t.Fatalf("theme doc prefix: %v", err)
	}
	if !bytes.Equal(themeFileOut.(*tg.UploadFile).Bytes, themeDocBytes[:32]) {
		t.Fatal("theme doc prefix mismatch")
	}
	if _, ok := themeFileOut.(*tg.UploadFile).Type.(*tg.StorageFilePng); !ok {
		t.Fatalf("theme doc storage type=%T, want StorageFilePng", themeFileOut.(*tg.UploadFile).Type)
	}

	wallDoc := wall.Document.(*tg.Document)
	wallFileOut, err := callRPCAsErr(t, d, testSession(7), &tg.UploadGetFileRequest{
		Location: &tg.InputDocumentFileLocation{
			ID:            wallDoc.ID,
			AccessHash:    wallDoc.AccessHash,
			FileReference: wallDoc.FileReference,
		},
		Offset: 32,
		Limit:  1 << 20,
	})
	if err != nil {
		t.Fatalf("theme wallpaper doc tail: %v", err)
	}
	if !bytes.Equal(wallFileOut.(*tg.UploadFile).Bytes, wallDocBytes[32:]) {
		t.Fatal("theme wallpaper doc tail mismatch")
	}
	if _, ok := wallFileOut.(*tg.UploadFile).Type.(*tg.StorageFileJpeg); !ok {
		t.Fatalf("wallpaper doc storage type=%T, want StorageFileJpeg", wallFileOut.(*tg.UploadFile).Type)
	}
	thumbOut, err := callRPCAsErr(t, d, testSession(7), &tg.UploadGetFileRequest{
		Location: &tg.InputDocumentFileLocation{
			ID:            wallDoc.ID,
			AccessHash:    wallDoc.AccessHash,
			FileReference: wallDoc.FileReference,
			ThumbSize:     "m",
		},
		Offset: 0,
		Limit:  1 << 20,
	})
	if err != nil {
		t.Fatalf("theme wallpaper thumb: %v", err)
	}
	if !bytes.Equal(thumbOut.(*tg.UploadFile).Bytes, thumbBytes) {
		t.Fatal("theme wallpaper thumb mismatch")
	}

	_, err = callRPCAsErr(t, d, testSession(7), &tg.UploadGetFileRequest{
		Location: &tg.InputDocumentFileLocation{
			ID:         themeDoc.ID,
			AccessHash: themeDoc.AccessHash ^ 1,
		},
		Offset: 0,
		Limit:  32,
	})
	requireRPCError(t, err, "FILE_ID_INVALID")
	_, err = callRPCAsErr(t, d, testSession(7), &tg.UploadGetFileRequest{
		Location: &tg.InputDocumentFileLocation{
			ID:            themeDoc.ID,
			AccessHash:    themeDoc.AccessHash,
			FileReference: []byte("bad-ref"),
		},
		Offset: 0,
		Limit:  32,
	})
	requireRPCError(t, err, "FILE_REFERENCE_INVALID")
	_, err = callRPCAsErr(t, d, testSession(0), &tg.UploadGetFileRequest{
		Location: &tg.InputDocumentFileLocation{
			ID:            themeDoc.ID,
			AccessHash:    themeDoc.AccessHash,
			FileReference: themeDoc.FileReference,
		},
		Offset: 0,
		Limit:  32,
	})
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")
}

func TestLoadThemesRejectsTraversal(t *testing.T) {
	saveAndRestoreThemes(t)
	dir := t.TempDir()
	manifest := `{"themes_hash":1,"chat_themes_hash":1,"themes":[{"id":1,"access_hash":2,"settings":[{"wallpaper":{"id":3,"type":"wallPaper","access_hash":4,"document":{"id":5,"access_hash":6,"file_reference":{"__bytes__":""},"date":1,"mime_type":"image/jpeg","size":1,"file":"../secret.jpg"}}}]}]}`
	if err := os.WriteFile(filepath.Join(dir, "themes.json"), []byte(manifest), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := LoadThemes(dir); err == nil {
		t.Fatal("expected traversal path error")
	}
	manifest = `{"themes_hash":1,"chat_themes_hash":1,"themes":[{"id":1,"access_hash":2,"document":{"id":5,"access_hash":6,"file_reference":{"__bytes__":""},"date":1,"mime_type":"image/jpeg","size":1,"file":"../secret.jpg"}}]}`
	if err := os.WriteFile(filepath.Join(dir, "themes.json"), []byte(manifest), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := LoadThemes(dir); err == nil {
		t.Fatal("expected theme document traversal path error")
	}
}

func TestThemesFallbackToChatThemes(t *testing.T) {
	saveAndRestoreThemes(t)
	dir, _, _, _ := writeThemeTestFixture(t)
	// Rewrite the manifest with an empty account theme list.
	raw, err := os.ReadFile(filepath.Join(dir, "themes.json"))
	if err != nil {
		t.Fatal(err)
	}
	var manifest themeManifestJSON
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatal(err)
	}
	manifest.Themes = nil
	manifest.ThemesHash = 0
	body, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "themes.json"), body, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := LoadThemes(dir); err != nil {
		t.Fatalf("LoadThemes: %v", err)
	}
	d := newWallPaperTestDispatcher()
	d.SetStore(&database.Store{})
	// TDesktop filters out document-less chat themes even when the account
	// theme list is empty; Android falls back to chat themes.
	tdOut := callRPCAs(t, d, testSession(101), &tg.AccountGetThemesRequest{Format: "tdesktop"})
	tdList, ok := tdOut.(*tg.AccountThemes)
	if !ok {
		t.Fatalf("tdesktop getThemes returned %T", tdOut)
	}
	if len(tdList.Themes) != 0 {
		t.Fatalf("tdesktop fallback returned %d themes, want 0", len(tdList.Themes))
	}
	out := callRPCAs(t, d, testSession(101), &tg.AccountGetThemesRequest{Format: "android"})
	list, ok := out.(*tg.AccountThemes)
	if !ok {
		t.Fatalf("getThemes returned %T", out)
	}
	if list.Hash == 0 || len(list.Themes) != 2 {
		t.Fatalf("getThemes fallback hash=%d len=%d, want 2 themes", list.Hash, len(list.Themes))
	}
	if list.Themes[0].ID != 3003 {
		t.Fatalf("fallback theme[0].id=%d, want 3003", list.Themes[0].ID)
	}
	if !firstDefault(t, list.Themes[1]) {
		t.Fatal("fallback getThemes must mark themes default")
	}
	notMod := callRPCAs(t, d, testSession(101), &tg.AccountGetThemesRequest{Format: "android", Hash: list.Hash})
	if _, ok := notMod.(*tg.AccountThemesNotModified); !ok {
		t.Fatalf("matching fallback hash returned %T", notMod)
	}
}

func TestLoadRealThemes(t *testing.T) {
	saveAndRestoreThemes(t)
	const realDir = "../data/tms"
	if _, err := os.Stat(filepath.Join(realDir, "themes.json")); err != nil {
		t.Skip("data/tms not present")
	}
	if err := LoadThemes(realDir); err != nil {
		t.Fatalf("LoadThemes(%s): %v", realDir, err)
	}
	col := snapshotThemes()
	if len(col.themes) == 0 && len(col.chatThemes) == 0 {
		t.Fatal("loaded empty theme catalog")
	}
	if len(col.chatThemes) == 0 || len(col.chatByEmoji) == 0 {
		t.Fatalf("loaded catalog missing chat themes: chat_themes=%d emojis=%d", len(col.chatThemes), len(col.chatByEmoji))
	}
	if len(col.themeWallPapers) == 0 {
		t.Fatal("real theme catalog did not register embedded wallpapers")
	}
	for _, e := range append(append([]*themeEntry{}, col.themes...), col.chatThemes...) {
		if len(e.settings) > 0 && len(e.settings) != 5 {
			t.Fatalf("theme %d expanded to %d settings, want 5", e.id, len(e.settings))
		}
	}
	t.Logf("loaded real themes: themes=%d chat_themes=%d docs=%d theme_wallpapers=%d",
		len(col.themes), len(col.chatThemes), len(col.docs), len(col.themeWallPapers))
}

func firstDefault(t *testing.T, theme tg.Theme) bool {
	t.Helper()
	return theme.GetDefault()
}

func TestThemeUserStateAndChatThemeIsolation(t *testing.T) {
	saveAndRestoreThemes(t)
	dir, _, _, _ := writeThemeTestFixture(t)
	if err := LoadThemes(dir); err != nil {
		t.Fatalf("LoadThemes: %v", err)
	}
	st := openTestStore(t)
	d := newWallPaperTestDispatcher()
	d.SetStore(st)

	alice := newTestUser(t, st, "ThemeAlice")
	bob := newTestUser(t, st, "ThemeBob")
	carol := newTestUser(t, st, "ThemeCarol")
	cleanupThemeRows := func(id int64) {
		t.Cleanup(func() {
			_, _ = st.DB.ExecContext(context.Background(), `DELETE FROM user_themes WHERE owner_id=?`, id)
			_, _ = st.DB.ExecContext(context.Background(), `DELETE FROM user_saved_themes WHERE owner_id=?`, id)
			_, _ = st.DB.ExecContext(context.Background(), `DELETE FROM chat_themes WHERE owner_id=? OR peer_id=?`, id, id)
		})
	}
	for _, u := range []*database.User{alice, bob, carol} {
		cleanupThemeRows(u.ID)
	}
	ctx := context.Background()
	if _, err := st.SendMessage(ctx, alice.ID, bob.ID, "theme dialog", int(time.Now().Unix())); err != nil {
		t.Fatalf("send message: %v", err)
	}

	bobPeer := func() *tg.InputPeerUser {
		return &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash}
	}
	fullUserTheme := func(viewer, target *database.User) *tg.ChatTheme {
		res := callRPCAs(t, d, testSession(viewer.ID), &tg.UsersGetFullUserRequest{
			ID: &tg.InputUser{UserID: target.ID, AccessHash: target.AccessHash},
		})
		full := res.(*tg.UsersUserFull)
		theme, ok := full.FullUser.GetTheme()
		if !ok || theme == nil {
			return nil
		}
		ct, _ := theme.(*tg.ChatTheme)
		return ct
	}

	// Cross-user denial: carol cannot address bob with a forged access hash.
	_, err := callRPCAsErr(t, d, testSession(carol.ID), &tg.MessagesSetChatThemeRequest{
		Peer:  &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash ^ 1},
		Theme: &tg.InputChatTheme{Emoticon: "🐱"},
	})
	requireRPCError(t, err, "PEER_ID_INVALID")
	// A brand-new chat without message history and the self chat can both set
	// a theme; an empty InputChatTheme clears it like InputChatThemeEmpty.
	if out, err := callRPCAsErr(t, d, testSession(carol.ID), &tg.MessagesSetChatThemeRequest{
		Peer:  bobPeer(),
		Theme: &tg.InputChatTheme{Emoticon: "🐱"},
	}); err != nil {
		t.Fatalf("new chat set theme: %v", err)
	} else if _, ok := out.(*tg.Updates); !ok {
		t.Fatalf("new chat set theme returned %T", out)
	}
	if _, err := callRPCAsErr(t, d, testSession(carol.ID), &tg.MessagesSetChatThemeRequest{
		Peer:  bobPeer(),
		Theme: &tg.InputChatTheme{Emoticon: ""},
	}); err != nil {
		t.Fatalf("empty emoticon should clear theme: %v", err)
	}
	if out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSetChatThemeRequest{
		Peer:  &tg.InputPeerSelf{},
		Theme: &tg.InputChatTheme{Emoticon: "🐱"},
	}); err != nil {
		t.Fatalf("self chat set theme: %v", err)
	} else if _, ok := out.(*tg.Updates); !ok {
		t.Fatalf("self chat set theme returned %T", out)
	}

	// Unknown emoji is rejected with the official EMOJI_INVALID error.
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSetChatThemeRequest{
		Peer:  bobPeer(),
		Theme: &tg.InputChatTheme{Emoticon: "🦄"},
	})
	requireRPCError(t, err, "EMOJI_INVALID")

	type pushRecord struct {
		userID int64
		obj    bin.Object
	}
	var pushes []pushRecord
	d.SetPusher(func(userID int64, obj bin.Object) int {
		pushes = append(pushes, pushRecord{userID: userID, obj: obj})
		return 1
	})
	chatThemeActions := func(userID int64) []string {
		out := make([]string, 0)
		for _, p := range pushes {
			if p.userID != userID {
				continue
			}
			updates, ok := p.obj.(*tg.Updates)
			if !ok {
				continue
			}
			for _, u := range updates.Updates {
				nm, ok := u.(*tg.UpdateNewMessage)
				if !ok {
					continue
				}
				svc, ok := nm.Message.(*tg.MessageService)
				if !ok {
					continue
				}
				if act, ok := svc.Action.(*tg.MessageActionSetChatTheme); ok {
					if ct, ok := act.Theme.(*tg.ChatTheme); ok {
						out = append(out, ct.Emoticon)
					}
				}
			}
		}
		return out
	}
	serviceAction := func(msg tg.MessageClass) (*tg.MessageService, *tg.MessageActionSetChatTheme) {
		svc, ok := msg.(*tg.MessageService)
		if !ok {
			return nil, nil
		}
		act, ok := svc.Action.(*tg.MessageActionSetChatTheme)
		if !ok {
			return svc, nil
		}
		return svc, act
	}

	// Alice sets a chat theme with bob: it applies to both sides and emits a service message.
	out, wire := callRPCAsWire(t, d, testSession(alice.ID), &tg.MessagesSetChatThemeRequest{
		Peer:  bobPeer(),
		Theme: &tg.InputChatTheme{Emoticon: "🐱"},
	})
	if len(wire) == 0 {
		t.Fatal("setChatTheme wire empty")
	}
	updates, ok := out.(*tg.Updates)
	if !ok || len(updates.Updates) != 1 {
		t.Fatalf("setChatTheme returned %#v, want 1 service update", out)
	}
	nm, ok := updates.Updates[0].(*tg.UpdateNewMessage)
	if !ok || nm.Pts <= 0 {
		t.Fatalf("setChatTheme update=%#v, want UpdateNewMessage with pts", updates.Updates[0])
	}
	svc, act := serviceAction(nm.Message)
	if svc == nil || act == nil || !svc.Out {
		t.Fatalf("setChatTheme service message=%#v action=%#v", nm.Message, act)
	}
	if ct, ok := act.Theme.(*tg.ChatTheme); !ok || ct.Emoticon != "🐱" {
		t.Fatalf("service action theme=%#v, want 🐱", act.Theme)
	}
	if ct := fullUserTheme(alice, bob); ct == nil || ct.Emoticon != "🐱" {
		t.Fatalf("alice fullUser(bob).theme=%#v, want 🐱", ct)
	}
	if ct := fullUserTheme(bob, alice); ct == nil || ct.Emoticon != "🐱" {
		t.Fatalf("bob fullUser(alice).theme=%#v, want shared 🐱 from alice", ct)
	}
	if ct := fullUserTheme(carol, bob); ct != nil {
		t.Fatalf("carol must not see alice and bob's chat theme: %#v", ct)
	}
	if got := chatThemeActions(alice.ID); len(got) != 1 || got[0] != "🐱" {
		t.Fatalf("alice pushes=%v, want [🐱]", got)
	}
	if got := chatThemeActions(bob.ID); len(got) != 1 || got[0] != "🐱" {
		t.Fatalf("bob pushes=%v, want [🐱]", got)
	}
	// The service message is persisted in both history views.
	if hist, err := st.GetHistoryPage(ctx, bob.ID, alice.ID, 0, 0, 0, 1); err != nil || len(hist) != 1 {
		t.Fatalf("bob history=%v err=%v, want service message", hist, err)
	} else if _, act := serviceAction(d.messageTL(ctx, st, &hist[0], bob.ID)); act == nil {
		t.Fatalf("bob history top message action=%#v, want setChatTheme", hist[0])
	}

	// Setting the same theme again returns EMOJI_NOT_MODIFIED.
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSetChatThemeRequest{
		Peer:  bobPeer(),
		Theme: &tg.InputChatTheme{Emoticon: "🐱"},
	})
	requireRPCError(t, err, "EMOJI_NOT_MODIFIED")

	// Empty input clears the chat theme for both sides with a reset service message.
	cleared := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesSetChatThemeRequest{
		Peer:  bobPeer(),
		Theme: &tg.InputChatThemeEmpty{},
	})
	clearedUpdates, ok := cleared.(*tg.Updates)
	if !ok || len(clearedUpdates.Updates) != 1 {
		t.Fatalf("clearChatTheme returned %#v", cleared)
	}
	if nm, ok := clearedUpdates.Updates[0].(*tg.UpdateNewMessage); !ok {
		t.Fatalf("clearChatTheme update=%#v", clearedUpdates.Updates[0])
	} else if _, act := serviceAction(nm.Message); act == nil {
		t.Fatalf("clearChatTheme message=%#v, want setChatTheme action", nm.Message)
	} else if ct, _ := act.Theme.(*tg.ChatTheme); ct == nil || ct.Emoticon != "" {
		t.Fatalf("clearChatTheme action theme=%#v, want empty emoticon", act.Theme)
	}
	if ct := fullUserTheme(alice, bob); ct != nil {
		t.Fatalf("alice chat theme not cleared: %#v", ct)
	}
	if ct := fullUserTheme(bob, alice); ct != nil {
		t.Fatalf("bob chat theme not cleared: %#v", ct)
	}
	if got := chatThemeActions(bob.ID); len(got) != 2 || got[1] != "" {
		t.Fatalf("bob pushes=%v, want [🐱 \"\"]", got)
	}

	// Bob changes the same dialog theme; it applies to alice as well.
	bobSet := callRPCAs(t, d, testSession(bob.ID), &tg.MessagesSetChatThemeRequest{
		Peer:  &tg.InputPeerUser{UserID: alice.ID, AccessHash: alice.AccessHash},
		Theme: &tg.InputChatTheme{Emoticon: "🐶"},
	})
	if updates, ok := bobSet.(*tg.Updates); !ok || len(updates.Updates) != 1 {
		t.Fatalf("bob setChatTheme returned %#v", bobSet)
	}
	if ct := fullUserTheme(bob, alice); ct == nil || ct.Emoticon != "🐶" {
		t.Fatalf("bob fullUser(alice).theme=%#v, want 🐶", ct)
	}
	if ct := fullUserTheme(alice, bob); ct == nil || ct.Emoticon != "🐶" {
		t.Fatalf("alice fullUser(bob).theme=%#v, want shared 🐶 from bob", ct)
	}
	if got := chatThemeActions(alice.ID); len(got) != 3 || got[2] != "🐶" {
		t.Fatalf("alice pushes=%v, want third push 🐶", got)
	}

	// account.installTheme persists per user only.
	installed := callRPCAs(t, d, testSession(alice.ID), &tg.AccountInstallThemeRequest{
		Format: "android",
		Theme:  &tg.InputTheme{ID: 3001, AccessHash: 8001},
		Dark:   true,
	})
	if _, ok := installed.(*tg.BoolTrue); !ok {
		t.Fatalf("installTheme returned %T", installed)
	}
	got, err := st.InstalledTheme(ctx, alice.ID)
	if err != nil {
		t.Fatalf("InstalledTheme: %v", err)
	}
	if got.ThemeID != 3001 || got.ThemeSlug != "aurora" || got.Format != "android" || !got.Dark {
		t.Fatalf("alice installed theme=%+v", got)
	}
	bobGot, err := st.InstalledTheme(ctx, bob.ID)
	if err != nil {
		t.Fatalf("InstalledTheme bob: %v", err)
	}
	if bobGot.ThemeID != 0 || bobGot.ThemeSlug != "" {
		t.Fatalf("bob must not inherit alice's installed theme: %+v", bobGot)
	}

	// Base theme installation updates only the caller.
	baseReq := &tg.AccountInstallThemeRequest{Format: "android"}
	baseReq.SetBaseTheme(&tg.BaseThemeNight{})
	if out := callRPCAs(t, d, testSession(bob.ID), baseReq); out == nil {
		t.Fatal("installTheme base returned nil")
	}
	bobGot, _ = st.InstalledTheme(ctx, bob.ID)
	if bobGot.BaseTheme != "night" {
		t.Fatalf("bob base theme=%q, want night", bobGot.BaseTheme)
	}
	aliceGot, _ := st.InstalledTheme(ctx, alice.ID)
	if aliceGot.ThemeID != 3001 || aliceGot.BaseTheme != "" {
		t.Fatalf("alice installed theme changed after bob install: %+v", aliceGot)
	}
	// installTheme without theme/base_theme is a successful no-op.
	if out, err := callRPCAsErr(t, d, testSession(carol.ID), &tg.AccountInstallThemeRequest{Format: "android"}); err != nil {
		t.Fatalf("installTheme no-op: %v", err)
	} else if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("installTheme no-op returned %T", out)
	}
	if got, _ := st.InstalledTheme(ctx, carol.ID); got.ThemeID != 0 || got.BaseTheme != "" {
		t.Fatalf("installTheme no-op mutated state: %+v", got)
	}

	// account.saveTheme stores and removes saved themes per user.
	saved := callRPCAs(t, d, testSession(alice.ID), &tg.AccountSaveThemeRequest{
		Theme: &tg.InputTheme{ID: 3001, AccessHash: 8001},
	})
	if _, ok := saved.(*tg.BoolTrue); !ok {
		t.Fatalf("saveTheme returned %T", saved)
	}
	if ok, err := st.ThemeSaved(ctx, alice.ID, 3001); err != nil || !ok {
		t.Fatalf("ThemeSaved(alice)=%v err=%v, want true", ok, err)
	}
	if ok, _ := st.ThemeSaved(ctx, bob.ID, 3001); ok {
		t.Fatal("bob must not see alice's saved theme")
	}
	unsaved := callRPCAs(t, d, testSession(alice.ID), &tg.AccountSaveThemeRequest{
		Theme:  &tg.InputTheme{ID: 3001, AccessHash: 8001},
		Unsave: true,
	})
	if _, ok := unsaved.(*tg.BoolTrue); !ok {
		t.Fatalf("unsaveTheme returned %T", unsaved)
	}
	if ok, _ := st.ThemeSaved(ctx, alice.ID, 3001); ok {
		t.Fatal("theme should be unsaved")
	}
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.AccountSaveThemeRequest{
		Theme: &tg.InputTheme{ID: 9999, AccessHash: 1},
	})
	requireRPCError(t, err, "THEME_INVALID")
}

func TestCloudThemeLifecycle(t *testing.T) {
	saveAndRestoreThemes(t)
	dir, _, _, _ := writeThemeTestFixture(t)
	if err := LoadThemes(dir); err != nil {
		t.Fatalf("LoadThemes: %v", err)
	}
	saveAndRestoreWallPapers(t)
	wallDir, _, _ := writeWallPaperTestFixture(t)
	if err := LoadWallPapers(wallDir); err != nil {
		t.Fatalf("LoadWallPapers: %v", err)
	}
	prevSecret := fileReferenceSecret
	SetFileReferenceSecret(nil)
	t.Cleanup(func() { SetFileReferenceSecret(prevSecret) })

	st := openTestStore(t)
	alice := newTestUser(t, st, "CtA")
	bob := newTestUser(t, st, "CtB")
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM cloud_themes WHERE creator_user_id IN (?,?)`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_saved_themes WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_themes WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
	})
	d := newMediaDispatcher(t, st)

	// Upload a .attheme document.
	ms, err := d.mediaStore()
	if err != nil {
		t.Fatalf("media store: %v", err)
	}
	payload := []byte("android-theme-payload")
	fileID := time.Now().UnixNano() & 0x3fffffffffffffff
	parts := seedUploadParts(t, ms, alice.ID, fileID, payload, 1<<20)
	var up tg.AccountUploadThemeRequest
	up.File = &tg.InputFile{ID: fileID, Parts: parts, Name: "mine.attheme"}
	up.FileName = "mine.attheme"
	up.MimeType = "application/x-tgtheme-android"
	upOut := callRPCAs(t, d, testSession(alice.ID), &up)
	themeDoc, ok := upOut.(*tg.Document)
	if !ok || themeDoc.ID == 0 || themeDoc.MimeType != "application/x-tgtheme-android" {
		t.Fatalf("uploadTheme = %#v", upOut)
	}
	badUp := up
	badUp.MimeType = "image/png"
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &badUp)
	requireRPCError(t, err, "THEME_MIME_INVALID")

	// Bob cannot attach alice's private document to his own cloud theme.
	bobCreate := &tg.AccountCreateThemeRequest{Slug: "bob-steal", Title: "Bob"}
	bobCreate.SetDocument(&tg.InputDocument{ID: themeDoc.ID, AccessHash: themeDoc.AccessHash})
	_, err = callRPCAsErr(t, d, testSession(bob.ID), bobCreate)
	requireRPCError(t, err, "DOCUMENT_INVALID")

	// Uploaded theme documents are downloadable by the uploader.
	gotFile, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.UploadGetFileRequest{
		Location: &tg.InputDocumentFileLocation{
			ID: themeDoc.ID, AccessHash: themeDoc.AccessHash, FileReference: themeDoc.FileReference,
		},
		Offset: 0, Limit: 1024,
	})
	if err != nil || !bytes.Equal(gotFile.(*tg.UploadFile).Bytes, payload) {
		t.Fatalf("theme doc download err=%v out=%#v", err, gotFile)
	}

	// createTheme with a wrong document access hash is rejected.
	var s tg.InputThemeSettings
	s.BaseTheme = &tg.BaseThemeDay{}
	s.AccentColor = 0x123456
	s.SetOutboxAccentColor(0x654321)
	s.SetMessageColors([]int{0x112233, 0x445566})
	badCreate := &tg.AccountCreateThemeRequest{Slug: "bad-doc", Title: "Bad"}
	badCreate.SetDocument(&tg.InputDocument{ID: themeDoc.ID, AccessHash: themeDoc.AccessHash ^ 1})
	badCreate.SetSettings([]tg.InputThemeSettings{s})
	_, err = callRPCAsErr(t, d, testSession(alice.ID), badCreate)
	requireRPCError(t, err, "DOCUMENT_INVALID")

	var s2 tg.InputThemeSettings
	s2.BaseTheme = &tg.BaseThemeNight{}
	s2.AccentColor = 0xabcdef
	s2.SetWallpaper(&tg.InputWallPaperSlug{Slug: "test-slug"})
	ws := testSettings(true, 0x010203)
	s2.SetWallpaperSettings(ws)

	// Upload a custom wallpaper for the cloud-theme resolution test.
	customFileID := (time.Now().UnixNano() + 12345) & 0x3fffffffffffffff
	customParts := seedUploadParts(t, ms, alice.ID, customFileID, testPNG(t, 32, 32), 1<<20)
	var customUp tg.AccountUploadWallPaperRequest
	customUp.File = &tg.InputFile{ID: customFileID, Parts: customParts, Name: "custom.png"}
	customUp.MimeType = "image/png"
	customUp.Settings = testSettings(false, 0x112233)
	customWP, ok := callRPCAs(t, d, testSession(alice.ID), &customUp).(*tg.WallPaper)
	if !ok || customWP.ID == 0 || customWP.AccessHash == 0 {
		t.Fatalf("upload custom wallpaper for cloud theme = %#v", customWP)
	}
	var s3 tg.InputThemeSettings
	s3.BaseTheme = &tg.BaseThemeArctic{}
	s3.SetWallpaper(&tg.InputWallPaper{ID: 4001, AccessHash: 9001})
	var s4 tg.InputThemeSettings
	s4.BaseTheme = &tg.BaseThemeTinted{}
	s4.SetWallpaper(&tg.InputWallPaper{ID: customWP.ID, AccessHash: customWP.AccessHash})

	create := &tg.AccountCreateThemeRequest{Slug: "my-cloud", Title: "My Cloud"}
	create.SetDocument(&tg.InputDocument{ID: themeDoc.ID, AccessHash: themeDoc.AccessHash})
	create.SetSettings([]tg.InputThemeSettings{s, s2, s3, s4})
	createdOut := callRPCAs(t, d, testSession(alice.ID), create)
	created, ok := createdOut.(*tg.Theme)
	if !ok || created.ID == 0 || created.Slug != "my-cloud" || created.Title != "My Cloud" || !created.Creator {
		t.Fatalf("createTheme = %#v", createdOut)
	}
	if doc, ok := created.Document.(*tg.Document); !ok || doc.ID != themeDoc.ID {
		t.Fatalf("created document = %T", created.Document)
	}
	if settings, ok := created.GetSettings(); !ok || len(settings) != 4 ||
		baseThemeName(settings[0].BaseTheme) != "day" || settings[0].AccentColor != 0x123456 {
		t.Fatalf("created settings = %+v", settings)
	} else if w, ok := settings[1].GetWallpaper(); !ok {
		t.Fatal("created settings[1] missing wallpaper")
	} else if wp, ok := w.(*tg.WallPaper); !ok || wp.ID != 2001 || wp.Slug != "test-slug" {
		t.Fatalf("created settings[1] wallpaper = %#v, want catalog 2001 by slug", w)
	} else if doc, ok := wp.Document.(*tg.Document); !ok || doc.ID == 0 {
		t.Fatalf("created settings[1] wallpaper document = %T", wp.Document)
	}
	createdSettings, _ := created.GetSettings()
	if w, ok := createdSettings[2].GetWallpaper(); !ok {
		t.Fatal("created settings[2] missing theme wallpaper")
	} else if wp, ok := w.(*tg.WallPaper); !ok || wp.ID != 4001 || wp.Slug != "bg-slug" {
		t.Fatalf("created settings[2] theme wallpaper = %#v", w)
	} else if doc, ok := wp.Document.(*tg.Document); !ok || doc.ID != 6101 {
		t.Fatalf("created settings[2] theme wallpaper document = %T, want 6101", wp.Document)
	}
	if w, ok := createdSettings[3].GetWallpaper(); !ok {
		t.Fatal("created settings[3] missing custom wallpaper")
	} else if wp, ok := w.(*tg.WallPaper); !ok || wp.ID != customWP.ID {
		t.Fatalf("created settings[3] custom wallpaper = %#v", w)
	} else if doc, ok := wp.Document.(*tg.Document); !ok || doc.ID == 0 {
		t.Fatalf("created settings[3] custom wallpaper document = %T", wp.Document)
	}
	if list, _ := created.GetSettings(); len(list) == 0 {
		t.Fatal("created settings empty")
	} else if c, ok := list[0].GetOutboxAccentColor(); !ok || c != 0x654321 {
		t.Fatalf("outbox accent = %d ok=%v", c, ok)
	}

	// Once attached to a cloud theme, other users can download its document.
	gotFileBob, err := callRPCAsErr(t, d, testSession(bob.ID), &tg.UploadGetFileRequest{
		Location: &tg.InputDocumentFileLocation{
			ID: themeDoc.ID, AccessHash: themeDoc.AccessHash, FileReference: themeDoc.FileReference,
		},
		Offset: 0, Limit: 1024,
	})
	if err != nil || !bytes.Equal(gotFileBob.(*tg.UploadFile).Bytes, payload) {
		t.Fatalf("theme doc download by bob err=%v out=%#v", err, gotFileBob)
	}

	// Invalid titles are rejected with the official THEME_TITLE_INVALID error.
	emptyTitle := &tg.AccountCreateThemeRequest{Title: ""}
	_, err = callRPCAsErr(t, d, testSession(alice.ID), emptyTitle)
	requireRPCError(t, err, "THEME_TITLE_INVALID")
	longTitle := &tg.AccountCreateThemeRequest{Title: strings.Repeat("x", 129)}
	_, err = callRPCAsErr(t, d, testSession(alice.ID), longTitle)
	requireRPCError(t, err, "THEME_TITLE_INVALID")

	// Duplicate explicit slug is rejected; empty slug is auto-generated.
	dup := &tg.AccountCreateThemeRequest{Slug: "my-cloud", Title: "Dup"}
	_, err = callRPCAsErr(t, d, testSession(alice.ID), dup)
	requireRPCError(t, err, "THEME_SLUG_INVALID")
	autoOut := callRPCAs(t, d, testSession(alice.ID), &tg.AccountCreateThemeRequest{Title: "Auto"})
	autoTheme, ok := autoOut.(*tg.Theme)
	if !ok || autoTheme.ID == 0 || !strings.HasPrefix(autoTheme.Slug, "t-") {
		t.Fatalf("auto theme = %#v", autoOut)
	}

	// Cloud slugs must not shadow bundled theme/wallpaper slugs.
	bundledSlug := &tg.AccountCreateThemeRequest{Slug: "aurora", Title: "Shadow"}
	_, err = callRPCAsErr(t, d, testSession(alice.ID), bundledSlug)
	requireRPCError(t, err, "THEME_SLUG_INVALID")
	bundledWallSlug := &tg.AccountCreateThemeRequest{Slug: "test-slug", Title: "ShadowWall"}
	_, err = callRPCAsErr(t, d, testSession(alice.ID), bundledWallSlug)
	requireRPCError(t, err, "THEME_SLUG_INVALID")
	// Oversized settings are rejected instead of overflowing the TEXT column.
	var huge tg.InputThemeSettings
	huge.BaseTheme = &tg.BaseThemeClassic{}
	colors := make([]int, 20000)
	for i := range colors {
		colors[i] = 0x123456 + i
	}
	huge.SetMessageColors(colors)
	hugeCreate := &tg.AccountCreateThemeRequest{Slug: "huge-settings", Title: "Huge"}
	hugeCreate.SetSettings([]tg.InputThemeSettings{huge})
	_, err = callRPCAsErr(t, d, testSession(alice.ID), hugeCreate)
	requireRPCError(t, err, "THEME_PARAMS_INVALID")
	// The per-user creation cap is enforced under the owner lock.
	var capCount int
	if err := st.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM cloud_themes WHERE creator_user_id=?`, alice.ID).Scan(&capCount); err != nil {
		t.Fatalf("count cloud themes: %v", err)
	}
	overCap := database.CloudTheme{ID: time.Now().UnixNano() & 0x7fffffffffffffff, CreatorUserID: alice.ID, AccessHash: 1, Slug: "over-cap", Title: "Cap"}
	if err := st.CreateCloudThemeCapped(ctx, overCap, capCount); !errors.Is(err, database.ErrCloudThemeLimit) {
		t.Fatalf("CreateCloudThemeCapped at cap err = %v, want ErrCloudThemeLimit", err)
	}
	// Cloud theme settings referencing a default wallpaper keep it in use.
	if inUse, err := st.WallPaperReferenced(ctx, 2001, "test-slug"); err != nil || !inUse {
		t.Fatalf("WallPaperReferenced(2001,test-slug) = %v err=%v, want true", inUse, err)
	}

	// getThemes lists the creator's cloud themes on top of the catalog; another
	// user does not see them until saving/installing.
	aliceOut := callRPCAs(t, d, testSession(alice.ID), &tg.AccountGetThemesRequest{Format: "android"})
	aliceList := aliceOut.(*tg.AccountThemes)
	foundCloud := false
	for _, th := range aliceList.Themes {
		if th.ID == created.ID && th.Creator && th.Slug == "my-cloud" {
			foundCloud = true
		}
	}
	if !foundCloud {
		t.Fatalf("alice getThemes missing cloud theme %d", created.ID)
	}
	bobOut := callRPCAs(t, d, testSession(bob.ID), &tg.AccountGetThemesRequest{Format: "android"})
	if bobList, ok := bobOut.(*tg.AccountThemes); !ok {
		t.Fatalf("bob getThemes returned %T", bobOut)
	} else {
		for _, th := range bobList.Themes {
			if th.ID == created.ID {
				t.Fatal("bob must not see alice's unsaved cloud theme")
			}
		}
	}

	// getTheme resolves cloud themes by ID+AccessHash and slug.
	gotCloud := callRPCAs(t, d, testSession(bob.ID), &tg.AccountGetThemeRequest{
		Theme: &tg.InputTheme{ID: created.ID, AccessHash: created.AccessHash},
	})
	if g, ok := gotCloud.(*tg.Theme); !ok || g.ID != created.ID || g.Creator {
		t.Fatalf("bob getTheme cloud = %#v", gotCloud)
	}
	gotBySlug := callRPCAs(t, d, testSession(bob.ID), &tg.AccountGetThemeRequest{
		Theme: &tg.InputThemeSlug{Slug: "my-cloud"},
	})
	if g, ok := gotBySlug.(*tg.Theme); !ok || g.ID != created.ID {
		t.Fatalf("getTheme cloud by slug = %#v", gotBySlug)
	}

	// Only the creator may update; partial update preserves untouched fields.
	updateDenied := &tg.AccountUpdateThemeRequest{Theme: &tg.InputTheme{ID: created.ID, AccessHash: created.AccessHash}}
	updateDenied.SetTitle("Hacked")
	_, err = callRPCAsErr(t, d, testSession(bob.ID), updateDenied)
	requireRPCError(t, err, "THEME_INVALID")

	update := &tg.AccountUpdateThemeRequest{Theme: &tg.InputTheme{ID: created.ID, AccessHash: created.AccessHash}}
	update.SetTitle("Renamed")
	updatedOut := callRPCAs(t, d, testSession(alice.ID), update)
	updated, ok := updatedOut.(*tg.Theme)
	if !ok || updated.Title != "Renamed" || updated.Slug != "my-cloud" || !updated.Creator {
		t.Fatalf("updateTheme = %#v", updatedOut)
	}
	if doc, ok := updated.Document.(*tg.Document); !ok || doc.ID != themeDoc.ID {
		t.Fatalf("updateTheme dropped document: %T", updated.Document)
	}
	if settings, ok := updated.GetSettings(); !ok || len(settings) != 4 {
		t.Fatalf("updateTheme dropped settings: %+v", settings)
	}
	// An unchanged updateTheme must succeed rather than report THEME_INVALID
	// (MySQL reports 0 affected rows when values do not change).
	noop := &tg.AccountUpdateThemeRequest{Theme: &tg.InputTheme{ID: created.ID, AccessHash: created.AccessHash}}
	if out, err := callRPCAsErr(t, d, testSession(alice.ID), noop); err != nil {
		t.Fatalf("no-op updateTheme: %v", err)
	} else if g, ok := out.(*tg.Theme); !ok || g.ID != created.ID || g.Title != "Renamed" {
		t.Fatalf("no-op updateTheme returned %#v", out)
	}
	badTitle := &tg.AccountUpdateThemeRequest{Theme: &tg.InputTheme{ID: created.ID, AccessHash: created.AccessHash}}
	badTitle.SetTitle("")
	_, err = callRPCAsErr(t, d, testSession(alice.ID), badTitle)
	requireRPCError(t, err, "THEME_TITLE_INVALID")
	badSlugUpdate := &tg.AccountUpdateThemeRequest{Theme: &tg.InputTheme{ID: created.ID, AccessHash: created.AccessHash}}
	badSlugUpdate.SetSlug("aurora")
	_, err = callRPCAsErr(t, d, testSession(alice.ID), badSlugUpdate)
	requireRPCError(t, err, "THEME_SLUG_INVALID")
	badUpdateDoc := &tg.AccountUpdateThemeRequest{Theme: &tg.InputTheme{ID: created.ID, AccessHash: created.AccessHash}}
	badUpdateDoc.SetDocument(&tg.InputDocument{ID: themeDoc.ID, AccessHash: themeDoc.AccessHash ^ 1})
	_, err = callRPCAsErr(t, d, testSession(alice.ID), badUpdateDoc)
	requireRPCError(t, err, "DOCUMENT_INVALID")

	// Bob saving/installing the cloud theme surfaces it in his getThemes.
	if out := callRPCAs(t, d, testSession(bob.ID), &tg.AccountSaveThemeRequest{
		Theme: &tg.InputTheme{ID: created.ID, AccessHash: created.AccessHash},
	}); out == nil {
		t.Fatal("saveTheme cloud returned nil")
	}
	bobAfter := callRPCAs(t, d, testSession(bob.ID), &tg.AccountGetThemesRequest{Format: "android"}).(*tg.AccountThemes)
	seenByBob := false
	for _, th := range bobAfter.Themes {
		if th.ID == created.ID {
			seenByBob = true
		}
	}
	if !seenByBob {
		t.Fatal("saved cloud theme missing from bob getThemes")
	}
	var install tg.AccountInstallThemeRequest
	install.Format = "android"
	install.Theme = &tg.InputTheme{ID: created.ID, AccessHash: created.AccessHash}
	if out := callRPCAs(t, d, testSession(bob.ID), &install); out == nil {
		t.Fatal("installTheme cloud returned nil")
	}
	if inst, _ := st.InstalledTheme(ctx, bob.ID); inst.ThemeID != created.ID || inst.ThemeSlug != "my-cloud" {
		t.Fatalf("bob installed cloud theme = %+v", inst)
	}
}

func TestThemeHashIgnoresRotatingFileReferences(t *testing.T) {
	saveAndRestoreThemes(t)
	dir, _, _, _ := writeThemeTestFixture(t)
	if err := LoadThemes(dir); err != nil {
		t.Fatalf("LoadThemes: %v", err)
	}
	prevSecret := fileReferenceSecret
	t.Cleanup(func() { SetFileReferenceSecret(prevSecret) })
	d := newWallPaperTestDispatcher()
	d.SetStore(&database.Store{})
	SetFileReferenceSecret(nil)
	plain := callRPCAs(t, d, testSession(101), &tg.AccountGetThemesRequest{Format: "android"}).(*tg.AccountThemes)
	SetFileReferenceSecret([]byte("rotating-secret"))
	secret := callRPCAs(t, d, testSession(101), &tg.AccountGetThemesRequest{Format: "android"}).(*tg.AccountThemes)
	if plain.Hash != secret.Hash {
		t.Fatalf("theme hash depends on rotating file reference: plain=%d secret=%d", plain.Hash, secret.Hash)
	}
}

func TestSharedCatalogDocumentAlternativeReferences(t *testing.T) {
	saveAndRestoreWallPapers(t)
	saveAndRestoreThemes(t)
	if _, err := os.Stat("../data/wallps/wallpapers.json"); err != nil {
		t.Skip("data/wallps not present")
	}
	if _, err := os.Stat("../data/tms/themes.json"); err != nil {
		t.Skip("data/tms not present")
	}
	if err := LoadWallPapers("../data/wallps"); err != nil {
		t.Fatalf("LoadWallPapers: %v", err)
	}
	if err := LoadThemes("../data/tms"); err != nil {
		t.Fatalf("LoadThemes: %v", err)
	}
	prevSecret := fileReferenceSecret
	SetFileReferenceSecret(nil)
	t.Cleanup(func() { SetFileReferenceSecret(prevSecret) })

	wallCol := snapshotWallPapers()
	themeCol := snapshotThemes()
	var sharedID int64
	var themeDoc *wallPaperDoc
	for id, td := range themeCol.docs {
		if wd := wallCol.docs[id]; wd != nil && !bytes.Equal(wd.fileRef, td.fileRef) {
			sharedID, themeDoc = id, td
			break
		}
	}
	if themeDoc == nil {
		t.Skip("real catalogs have no shared document ID with differing references")
	}
	d := newWallPaperTestDispatcher()
	out, err := d.serveDocumentFile(context.Background(), &database.Store{}, 0, &tg.InputDocumentFileLocation{
		ID:            sharedID,
		AccessHash:    themeDoc.accessHash,
		FileReference: currentFileReference(themeDoc.fileRef),
	}, 0, 16)
	if err != nil {
		t.Fatalf("theme file reference for shared doc %d rejected: %v", sharedID, err)
	}
	if f, ok := out.(*tg.UploadFile); !ok || len(f.Bytes) == 0 {
		t.Fatalf("shared doc download returned %#v", out)
	}
}

func TestThemeSlugAliasRejectsAmbiguousSettings(t *testing.T) {
	saveAndRestoreThemes(t)
	dir, _, _, _ := writeThemeTestFixture(t)
	raw, err := os.ReadFile(filepath.Join(dir, "themes.json"))
	if err != nil {
		t.Fatal(err)
	}
	var manifest themeManifestJSON
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatal(err)
	}
	manifest.ChatThemes = append(manifest.ChatThemes, themeJSON{
		ID: 3999, AccessHash: 8099, Slug: "ambig", Title: "Ambig", ForChat: true, Emoticon: "🦊",
		Settings: []themeSettingsJSON{
			{
				BaseTheme: "classic",
				Wallpaper: &wallPaperJSON{
					ID: 4200, Type: "wallPaper", AccessHash: 9200, Slug: "ambig-bg",
					Document: &wallPaperDocJSON{
						ID: 6101, AccessHash: 7101, FileReference: wallPaperJSONBytes{Base64: base64.StdEncoding.EncodeToString([]byte("ref"))},
						Date: 1700000000, MimeType: "image/jpeg", Size: 1, DCID: 4, File: "documents/6101.jpg",
					},
				},
			},
			{BaseTheme: "tinted"},
		},
	})
	body, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "themes.json"), body, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := LoadThemes(dir); err != nil {
		t.Fatalf("LoadThemes: %v", err)
	}
	col := snapshotThemes()
	if col.themeSlugWallPaper["ambig"] != nil {
		t.Fatal("ambiguous theme slug must not alias a wallpaper")
	}
	if tw, _, ok := findThemeWallPaper(col, &tg.InputWallPaperSlug{Slug: "ambig-bg"}); !ok || tw.raw.ID != 4200 {
		t.Fatalf("nested wallpaper slug lookup failed: ok=%v", ok)
	}
	if _, _, ok := findThemeWallPaper(col, &tg.InputWallPaperSlug{Slug: "ambig"}); ok {
		t.Fatal("ambiguous theme slug resolved as wallpaper alias")
	}
}
