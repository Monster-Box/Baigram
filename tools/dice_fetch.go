//go:build ignore

// Run from the project root: go run ./tools/dice_fetch.go [out_dir]
// Reads tools/account.session (Telethon SQLite) via sqlite3; requires an authorized session.
// Default output: data/dice-fetch. Downloads use the original DC; local metadata uses DC 2.
// Keep the session private; do not commit it or the fetched data.

package main

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gotd/td/crypto"
	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/dcs"
	"github.com/gotd/td/tg"
	"golang.org/x/net/proxy"
)

const (
	appID   = 2040
	appHash = "b18441a1ff607e10a989891a5462e627" //desktop
)

type emojiJSONBytes struct {
	Base64 string `json:"__bytes__"`
}

type emojiManifestEntry struct {
	Name string `json:"name"`
}

type emojiSetMetaJSON struct {
	ID                 int64  `json:"id"`
	AccessHash         int64  `json:"access_hash"`
	Title              string `json:"title"`
	ShortName          string `json:"short_name"`
	Count              int    `json:"count"`
	Hash               int    `json:"hash"`
	Archived           bool   `json:"archived"`
	Official           bool   `json:"official"`
	Masks              bool   `json:"masks"`
	Emojis             bool   `json:"emojis"`
	TextColor          bool   `json:"text_color"`
	ChannelEmojiStatus bool   `json:"channel_emoji_status"`
	Creator            bool   `json:"creator"`
	InstalledDate      *int   `json:"installed_date"`
}

type emojiPackJSON struct {
	Emoticon  string  `json:"emoticon"`
	Documents []int64 `json:"documents"`
}

type emojiInputSetJSON struct {
	Kind       string `json:"_"`
	ID         int64  `json:"id"`
	AccessHash int64  `json:"access_hash"`
	ShortName  string `json:"short_name"`
}

type emojiAttrJSON struct {
	Kind       string             `json:"_"`
	W          int                `json:"w"`
	H          int                `json:"h"`
	Alt        string             `json:"alt"`
	Mask       bool               `json:"mask"`
	FileName   string             `json:"file_name"`
	Stickerset *emojiInputSetJSON `json:"stickerset"`
}

type emojiDocJSON struct {
	ID            int64           `json:"id"`
	AccessHash    int64           `json:"access_hash"`
	FileReference emojiJSONBytes  `json:"file_reference"`
	Date          int             `json:"date"`
	MimeType      string          `json:"mime_type"`
	Size          int64           `json:"size"`
	DCID          int             `json:"dc_id"`
	OriginalDCID  int             `json:"telegram_dc_id"`
	Attributes    []emojiAttrJSON `json:"attributes"`
}

type emojiSetJSON struct {
	Set       emojiSetMetaJSON `json:"set"`
	Packs     []emojiPackJSON  `json:"packs"`
	Documents []emojiDocJSON   `json:"documents"`
}

func convertInputSet(in tg.InputStickerSetClass) *emojiInputSetJSON {
	switch v := in.(type) {
	case *tg.InputStickerSetID:
		return &emojiInputSetJSON{Kind: "InputStickerSetID", ID: v.ID, AccessHash: v.AccessHash}
	case *tg.InputStickerSetShortName:
		return &emojiInputSetJSON{Kind: "InputStickerSetShortName", ShortName: v.ShortName}
	case *tg.InputStickerSetEmpty:
		return &emojiInputSetJSON{Kind: "InputStickerSetEmpty"}
	}
	return nil
}

func convertAttrs(attrs []tg.DocumentAttributeClass) []emojiAttrJSON {
	out := make([]emojiAttrJSON, 0, len(attrs))
	for _, a := range attrs {
		switch v := a.(type) {
		case *tg.DocumentAttributeImageSize:
			out = append(out, emojiAttrJSON{Kind: "DocumentAttributeImageSize", W: v.W, H: v.H})
		case *tg.DocumentAttributeSticker:
			out = append(out, emojiAttrJSON{Kind: "DocumentAttributeSticker", Alt: v.Alt, Mask: v.Mask, Stickerset: convertInputSet(v.Stickerset)})
		case *tg.DocumentAttributeFilename:
			out = append(out, emojiAttrJSON{Kind: "DocumentAttributeFilename", FileName: v.FileName})
		case *tg.DocumentAttributeAnimated:
			out = append(out, emojiAttrJSON{Kind: "DocumentAttributeAnimated"})
		}
	}
	return out
}

func loadSession(path string) (*session.Data, error) {
	raw, err := exec.Command("sqlite3", "-readonly", path, "SELECT dc_id, server_address, port, hex(auth_key) FROM sessions LIMIT 1;").Output()
	if err != nil {
		return nil, err
	}
	parts := strings.Split(strings.TrimSpace(string(raw)), "|")
	if len(parts) != 4 {
		return nil, errors.New("invalid or empty Telethon session")
	}
	dc, err := strconv.Atoi(parts[0])
	if err != nil {
		return nil, err
	}
	keyBytes, err := hex.DecodeString(parts[3])
	if err != nil {
		return nil, err
	}
	var key crypto.Key
	if len(keyBytes) != len(key) {
		return nil, fmt.Errorf("auth key length %d", len(keyBytes))
	}
	copy(key[:], keyBytes)
	id := key.WithID().ID
	return &session.Data{
		DC:        dc,
		Addr:      net.JoinHostPort(parts[1], parts[2]),
		AuthKey:   key[:],
		AuthKeyID: id[:],
	}, nil
}

func main() {
	outDir := "data/dice-fetch"
	if len(os.Args) > 1 {
		outDir = os.Args[1]
	}
	data, err := loadSession("tools/account.session")
	if err != nil {
		log.Fatalf("load session: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	mem := &session.StorageMemory{}
	if err := (&session.Loader{Storage: mem}).Save(ctx, data); err != nil {
		log.Fatalf("save session: %v", err)
	}
	var dialer proxy.ContextDialer = proxy.Direct
	if conn, err := net.DialTimeout("tcp", "127.0.0.1:7890", time.Second); err == nil {
		_ = conn.Close()
		socks, err := proxy.SOCKS5("tcp", "127.0.0.1:7890", nil, proxy.Direct)
		if err != nil {
			log.Fatalf("proxy: %v", err)
		}
		dialer = socks.(proxy.ContextDialer)
	} else {
		log.Printf("socks5 127.0.0.1:7890 unavailable, dialing direct")
	}
	sets := []struct {
		name  string
		input tg.InputStickerSetClass
	}{
		{"dice", &tg.InputStickerSetDice{Emoticon: "\U0001F3B2"}},
		{"darts", &tg.InputStickerSetDice{Emoticon: "\U0001F3AF"}},
		{"bowling", &tg.InputStickerSetDice{Emoticon: "\U0001F3B3"}},
		{"football", &tg.InputStickerSetDice{Emoticon: "\u26BD"}},
		{"basketball", &tg.InputStickerSetDice{Emoticon: "\U0001F3C0"}},
		{"slots", &tg.InputStickerSetDice{Emoticon: "\U0001F3B0"}},
	}
	client := telegram.NewClient(appID, appHash, telegram.Options{
		SessionStorage: mem,
		Resolver:       dcs.Plain(dcs.PlainOptions{Dial: dialer.DialContext}),
	})
	err = client.Run(ctx, func(ctx context.Context) error {
		api := tg.NewClient(client)
		manifest := make([]emojiManifestEntry, 0, len(sets))
		for _, s := range sets {
			raw, err := api.MessagesGetStickerSet(ctx, &tg.MessagesGetStickerSetRequest{Stickerset: s.input})
			if err != nil {
				return fmt.Errorf("get %s: %w", s.name, err)
			}
			ms, ok := raw.(*tg.MessagesStickerSet)
			if !ok {
				return fmt.Errorf("get %s: unexpected %T", s.name, raw)
			}
			setDir := filepath.Join(outDir, s.name)
			tgsDir := filepath.Join(setDir, "tgs")
			if err := os.MkdirAll(tgsDir, 0o755); err != nil {
				return err
			}
			meta := emojiSetMetaJSON{
				ID:                 ms.Set.ID,
				AccessHash:         ms.Set.AccessHash,
				Title:              ms.Set.Title,
				ShortName:          ms.Set.ShortName,
				Count:              ms.Set.Count,
				Hash:               ms.Set.Hash,
				Archived:           ms.Set.Archived,
				Official:           ms.Set.Official,
				Masks:              ms.Set.Masks,
				Emojis:             ms.Set.Emojis,
				TextColor:          ms.Set.TextColor,
				ChannelEmojiStatus: ms.Set.ChannelEmojiStatus,
				Creator:            ms.Set.Creator,
			}
			if d, ok := ms.Set.GetInstalledDate(); ok {
				v := d
				meta.InstalledDate = &v
			}
			file := emojiSetJSON{Set: meta}
			for _, p := range ms.Packs {
				file.Packs = append(file.Packs, emojiPackJSON{Emoticon: p.Emoticon, Documents: p.Documents})
			}
			file.Documents = make([]emojiDocJSON, len(ms.Documents))
			var docMu sync.Mutex
			var wg sync.WaitGroup
			sem := make(chan struct{}, 6)
			var firstErr error
			var errOnce sync.Once
			doneCount := 0
			for i, dc := range ms.Documents {
				i := i

				doc, ok := dc.(*tg.Document)
				if !ok {
					continue
				}
				wg.Add(1)
				go func() {
					defer wg.Done()
					select {
					case sem <- struct{}{}:
					case <-ctx.Done():
						errOnce.Do(func() { firstErr = ctx.Err() })
						return
					}
					defer func() { <-sem }()
					tgsPath := filepath.Join(tgsDir, fmt.Sprintf("%d.tgs", doc.ID))
					if st, err := os.Stat(tgsPath); err != nil || st.Size() != doc.Size {
						if _, err := client.Download(&tg.InputDocumentFileLocation{
							ID: doc.ID, AccessHash: doc.AccessHash, FileReference: doc.FileReference,
						}).WithSize(doc.Size).ToPath(ctx, tgsPath); err != nil {
							errOnce.Do(func() { firstErr = fmt.Errorf("download %s doc %d: %w", s.name, doc.ID, err) })
							return
						}
					}
					docMu.Lock()
					file.Documents[i] = emojiDocJSON{
						ID:            doc.ID,
						AccessHash:    doc.AccessHash,
						FileReference: emojiJSONBytes{Base64: base64.StdEncoding.EncodeToString(doc.FileReference)},
						Date:          doc.Date,
						MimeType:      doc.MimeType,
						Size:          doc.Size,
						DCID:          2, // Local server DC; download uses the original document.
						OriginalDCID:  doc.DCID,
						Attributes:    convertAttrs(doc.Attributes),
					}
					doneCount++
					if doneCount%25 == 0 || doneCount == len(ms.Documents) {
						fmt.Printf("[%s] %d/%d last doc=%d\n", s.name, doneCount, len(ms.Documents), doc.ID)
					}
					docMu.Unlock()
				}()
			}
			wg.Wait()
			if firstErr != nil {
				return firstErr
			}
			body, err := json.MarshalIndent(file, "", "  ")
			if err != nil {
				return err
			}
			if err := os.WriteFile(filepath.Join(setDir, "set.json"), append(body, '\n'), 0o644); err != nil {
				return err
			}
			manifest = append(manifest, emojiManifestEntry{Name: s.name})
			fmt.Printf("set %s done: id=%d docs=%d packs=%d\n", s.name, meta.ID, len(file.Documents), len(file.Packs))
		}
		body, err := json.MarshalIndent(manifest, "", "  ")
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(outDir, "manifest.json"), append(body, '\n'), 0o644); err != nil {
			return err
		}
		return nil
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Fatalf("client: %v", err)
	}
}
