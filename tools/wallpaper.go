//go:build ignore

// Run:
//   go run ./tools/wallpaper.go [out_dir]
//   go run ./tools/wallpaper.go -session tools/worker.session -out data/wallps
//
// tools/worker.session
// ^ 放置登录后的 session（格式：dc|ip|port|auth_key_hex）
// ！重要告知！ 在此之前请检查 tools/wallpaper.go 中的 appID / appHash，
// 尽量与该 session 登录时的客户端保持一致，以尽可能减少风控！

package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gotd/td/crypto"
	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/dcs"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"golang.org/x/net/proxy"
)

const (
	appID   = 2040
	appHash = "b18441a1ff607e10a989891a5462e627" // desktop
)

type jsonBytes struct {
	Base64 string `json:"__bytes__"`
}

type wallPaperAttrJSON struct {
	Kind     string `json:"_"`
	W        int    `json:"w,omitempty"`
	H        int    `json:"h,omitempty"`
	FileName string `json:"file_name,omitempty"`
}

type wallPaperThumbJSON struct {
	Kind   string     `json:"_"`
	Type   string     `json:"type"`
	W      int        `json:"w,omitempty"`
	H      int        `json:"h,omitempty"`
	Size   int        `json:"size,omitempty"`
	Sizes  []int      `json:"sizes,omitempty"`
	Bytes  *jsonBytes `json:"bytes,omitempty"`
	File   string     `json:"file,omitempty"`
	SHA256 string     `json:"sha256,omitempty"`
}

type wallPaperDocJSON struct {
	ID            int64                `json:"id"`
	AccessHash    int64                `json:"access_hash"`
	FileReference jsonBytes            `json:"file_reference"`
	Date          int                  `json:"date"`
	MimeType      string               `json:"mime_type"`
	Size          int64                `json:"size"`
	DCID          int                  `json:"dc_id"`
	File          string               `json:"file"`
	SHA256        string               `json:"sha256"`
	Attributes    []wallPaperAttrJSON  `json:"attributes,omitempty"`
	Thumbs        []wallPaperThumbJSON `json:"thumbs,omitempty"`
}

type wallPaperSettingsJSON struct {
	Blur                  bool   `json:"blur,omitempty"`
	Motion                bool   `json:"motion,omitempty"`
	BackgroundColor       *int   `json:"background_color,omitempty"`
	SecondBackgroundColor *int   `json:"second_background_color,omitempty"`
	ThirdBackgroundColor  *int   `json:"third_background_color,omitempty"`
	FourthBackgroundColor *int   `json:"fourth_background_color,omitempty"`
	Intensity             *int   `json:"intensity,omitempty"`
	Rotation              *int   `json:"rotation,omitempty"`
	Emoticon              string `json:"emoticon,omitempty"`
}

type wallPaperJSON struct {
	ID         int64                  `json:"id"`
	Type       string                 `json:"type"` // "wallPaper" | "wallPaperNoFile"
	Creator    bool                   `json:"creator,omitempty"`
	Default    bool                   `json:"default,omitempty"`
	Pattern    bool                   `json:"pattern,omitempty"`
	Dark       bool                   `json:"dark,omitempty"`
	AccessHash int64                  `json:"access_hash,omitempty"`
	Slug       string                 `json:"slug,omitempty"`
	Settings   *wallPaperSettingsJSON `json:"settings,omitempty"`
	Document   *wallPaperDocJSON      `json:"document,omitempty"`
}

type wallPaperManifestJSON struct {
	FetchedAt  time.Time       `json:"fetched_at"`
	Hash       int64           `json:"hash"`
	Count      int             `json:"count"`
	Wallpapers []wallPaperJSON `json:"wallpapers"`
}

func loadSession(sessionPath string) (*session.Data, error) {
	raw, err := os.ReadFile(sessionPath)
	if err != nil {
		return nil, err
	}
	trimmed := strings.TrimSpace(string(raw))
	parts := strings.Split(trimmed, "|")
	if len(parts) != 4 {
		return nil, fmt.Errorf("bad session format in %s: expected dc|ip|port|auth_key_hex (4 pipe-separated fields, got %d; SQLite .session files are not supported directly)", sessionPath, len(parts))
	}
	dc, err := strconv.Atoi(parts[0])
	if err != nil {
		return nil, fmt.Errorf("bad dc id %q: %w", parts[0], err)
	}
	keyBytes, err := hex.DecodeString(parts[3])
	if err != nil {
		return nil, fmt.Errorf("bad auth key hex: %w", err)
	}
	var key crypto.Key
	if len(keyBytes) != len(key) {
		return nil, fmt.Errorf("auth key length %d, want %d", len(keyBytes), len(key))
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

func convertSettings(s tg.WallPaperSettings) *wallPaperSettingsJSON {
	out := &wallPaperSettingsJSON{
		Blur:   s.Blur,
		Motion: s.Motion,
	}
	hasAny := s.Blur || s.Motion
	if v, ok := s.GetBackgroundColor(); ok {
		out.BackgroundColor = &v
		hasAny = true
	}
	if v, ok := s.GetSecondBackgroundColor(); ok {
		out.SecondBackgroundColor = &v
		hasAny = true
	}
	if v, ok := s.GetThirdBackgroundColor(); ok {
		out.ThirdBackgroundColor = &v
		hasAny = true
	}
	if v, ok := s.GetFourthBackgroundColor(); ok {
		out.FourthBackgroundColor = &v
		hasAny = true
	}
	if v, ok := s.GetIntensity(); ok {
		out.Intensity = &v
		hasAny = true
	}
	if v, ok := s.GetRotation(); ok {
		out.Rotation = &v
		hasAny = true
	}
	if v, ok := s.GetEmoticon(); ok && v != "" {
		out.Emoticon = v
		hasAny = true
	}
	if !hasAny {
		return nil
	}
	return out
}

func convertAttrs(attrs []tg.DocumentAttributeClass) []wallPaperAttrJSON {
	out := make([]wallPaperAttrJSON, 0, len(attrs))
	for _, a := range attrs {
		switch v := a.(type) {
		case *tg.DocumentAttributeImageSize:
			out = append(out, wallPaperAttrJSON{Kind: "DocumentAttributeImageSize", W: v.W, H: v.H})
		case *tg.DocumentAttributeFilename:
			out = append(out, wallPaperAttrJSON{Kind: "DocumentAttributeFilename", FileName: v.FileName})
		case *tg.DocumentAttributeAnimated:
			out = append(out, wallPaperAttrJSON{Kind: "DocumentAttributeAnimated"})
		}
	}
	return out
}

func docFileExt(doc *tg.Document) string {
	for _, a := range doc.Attributes {
		if fn, ok := a.(*tg.DocumentAttributeFilename); ok {
			if ext := strings.ToLower(filepath.Ext(fn.FileName)); ext != "" && len(ext) <= 8 {
				return ext
			}
		}
	}
	switch strings.ToLower(doc.MimeType) {
	case "image/jpeg":
		return ".jpg"
	case "image/png":
		return ".png"
	case "image/webp":
		return ".webp"
	case "image/svg+xml":
		return ".svg"
	case "application/x-tgwallpattern":
		return ".tgv"
	case "application/x-gzip":
		return ".gz"
	default:
		return ".dat"
	}
}

func fileSHA256(p string) (string, error) {
	f, err := os.Open(p)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func withFlood(ctx context.Context, retries int, fn func() error) error {
	for attempt := 0; ; attempt++ {
		err := fn()
		if err == nil {
			return nil
		}
		if wait, ok := tgerr.AsFloodWait(err); ok && attempt < retries {
			log.Printf("FLOOD_WAIT %s, retrying (%d/%d)...", wait, attempt+1, retries)
			timer := time.NewTimer(wait + time.Second)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
			continue
		}
		return err
	}
}

func downloadWithResume(ctx context.Context, client *telegram.Client, loc *tg.InputDocumentFileLocation, destPath string, expectedSize int64, retries int) (string, error) {
	if expectedSize > 0 {
		if st, err := os.Stat(destPath); err == nil && st.Size() == expectedSize {
			return fileSHA256(destPath)
		}
	}
	if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
		return "", err
	}
	tmpPath := destPath + ".part"
	err := withFlood(ctx, retries, func() error {
		_ = os.Remove(tmpPath)
		b := client.Download(loc)
		if expectedSize > 0 {
			b = b.WithSize(expectedSize)
		}
		if _, err := b.ToPath(ctx, tmpPath); err != nil {
			_ = os.Remove(tmpPath)
			return err
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	if err := os.Rename(tmpPath, destPath); err != nil {
		_ = os.Remove(tmpPath)
		return "", err
	}
	return fileSHA256(destPath)
}

func main() {
	sessionPath := flag.String("session", "tools/worker.session", "path to session file (dc|ip|port|auth_key_hex)")
	outDirFlag := flag.String("out", "data/wallps", "output directory")
	proxyAddr := flag.String("proxy", "127.0.0.1:7890", "optional SOCKS5 proxy address (empty to disable)")
	workers := flag.Int("workers", 4, "parallel downloads")
	retries := flag.Int("retries", 3, "retries on FLOOD_WAIT")
	timeout := flag.Duration("timeout", 20*time.Minute, "overall timeout")
	flag.Parse()

	outDir := *outDirFlag
	if flag.NArg() > 0 {
		outDir = flag.Arg(0)
	}
	if *workers < 1 {
		*workers = 1
	}

	data, err := loadSession(*sessionPath)
	if err != nil {
		log.Fatalf("load session: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	mem := &session.StorageMemory{}
	if err := (&session.Loader{Storage: mem}).Save(ctx, data); err != nil {
		log.Fatalf("save session: %v", err)
	}

	var dialer proxy.ContextDialer = proxy.Direct
	if *proxyAddr != "" {
		if conn, err := net.DialTimeout("tcp", *proxyAddr, time.Second); err == nil {
			_ = conn.Close()
			socks, err := proxy.SOCKS5("tcp", *proxyAddr, nil, proxy.Direct)
			if err != nil {
				log.Fatalf("proxy: %v", err)
			}
			dialer = socks.(proxy.ContextDialer)
			log.Printf("using socks5 proxy %s", *proxyAddr)
		} else {
			log.Printf("socks5 %s unavailable, dialing direct", *proxyAddr)
		}
	}

	client := telegram.NewClient(appID, appHash, telegram.Options{
		SessionStorage: mem,
		Resolver:       dcs.Plain(dcs.PlainOptions{Dial: dialer.DialContext}),
	})

	err = client.Run(ctx, func(ctx context.Context) error {
		api := tg.NewClient(client)
		raw, err := api.AccountGetWallPapers(ctx, 0)
		if err != nil {
			return fmt.Errorf("account.getWallPapers: %w", err)
		}
		res, ok := raw.(*tg.AccountWallPapers)
		if !ok {
			return fmt.Errorf("account.getWallPapers: unexpected %T", raw)
		}

		docsDir := filepath.Join(outDir, "documents")
		if err := os.MkdirAll(docsDir, 0o755); err != nil {
			return err
		}

		entries := make([]wallPaperJSON, len(res.Wallpapers))
		var (
			wg       sync.WaitGroup
			sem      = make(chan struct{}, *workers)
			errOnce  sync.Once
			firstErr error
			mu       sync.Mutex
			done     int
		)

		total := len(res.Wallpapers)
		log.Printf("fetched %d wallpapers (hash=%d), downloading to %s ...", total, res.Hash, outDir)

		for idx, wc := range res.Wallpapers {
			switch wp := wc.(type) {
			case *tg.WallPaperNoFile:
				entry := wallPaperJSON{
					ID:      wp.ID,
					Type:    "wallPaperNoFile",
					Default: wp.Default,
					Dark:    wp.Dark,
				}
				if s, ok := wp.GetSettings(); ok {
					entry.Settings = convertSettings(s)
				}
				entries[idx] = entry
				mu.Lock()
				done++
				fmt.Printf("[%d/%d] nofile id=%d\n", done, total, wp.ID)
				mu.Unlock()

			case *tg.WallPaper:
				entry := wallPaperJSON{
					ID:         wp.ID,
					Type:       "wallPaper",
					Creator:    wp.Creator,
					Default:    wp.Default,
					Pattern:    wp.Pattern,
					Dark:       wp.Dark,
					AccessHash: wp.AccessHash,
					Slug:       wp.Slug,
				}
				if s, ok := wp.GetSettings(); ok {
					entry.Settings = convertSettings(s)
				}
				doc, ok := wp.Document.(*tg.Document)
				if !ok || doc.ID == 0 {
					entries[idx] = entry
					mu.Lock()
					done++
					fmt.Printf("[%d/%d] wallPaper id=%d slug=%s (no document)\n", done, total, wp.ID, wp.Slug)
					mu.Unlock()
					continue
				}

				wg.Add(1)
				go func(i int, e wallPaperJSON, d *tg.Document) {
					defer wg.Done()
					select {
					case sem <- struct{}{}:
					case <-ctx.Done():
						errOnce.Do(func() { firstErr = ctx.Err() })
						return
					}
					defer func() { <-sem }()

					ext := docFileExt(d)
					docName := fmt.Sprintf("%d%s", d.ID, ext)
					docRel := path.Join("documents", docName)
					docPath := filepath.Join(outDir, "documents", docName)

					docLoc := &tg.InputDocumentFileLocation{
						ID:            d.ID,
						AccessHash:    d.AccessHash,
						FileReference: d.FileReference,
					}
					docSHA, err := downloadWithResume(ctx, client, docLoc, docPath, d.Size, *retries)
					if err != nil {
						errOnce.Do(func() { firstErr = fmt.Errorf("download wallpaper %d doc %d: %w", e.ID, d.ID, err) })
						return
					}

					var thumbs []wallPaperThumbJSON
					for _, tc := range d.Thumbs {
						switch t := tc.(type) {
						case *tg.PhotoSize:
							if t.Type == "" {
								continue
							}
							thumbName := fmt.Sprintf("%d.jpg", d.ID)
							thumbRel := path.Join("thumbs", t.Type, thumbName)
							thumbPath := filepath.Join(outDir, "thumbs", t.Type, thumbName)
							thumbLoc := &tg.InputDocumentFileLocation{
								ID:            d.ID,
								AccessHash:    d.AccessHash,
								FileReference: d.FileReference,
								ThumbSize:     t.Type,
							}
							thumbSHA, err := downloadWithResume(ctx, client, thumbLoc, thumbPath, int64(t.Size), *retries)
							if err != nil {
								errOnce.Do(func() { firstErr = fmt.Errorf("download wallpaper %d doc %d thumb %s: %w", e.ID, d.ID, t.Type, err) })
								return
							}
							thumbs = append(thumbs, wallPaperThumbJSON{
								Kind:   "PhotoSize",
								Type:   t.Type,
								W:      t.W,
								H:      t.H,
								Size:   t.Size,
								File:   thumbRel,
								SHA256: thumbSHA,
							})
						case *tg.PhotoStrippedSize:
							thumbs = append(thumbs, wallPaperThumbJSON{
								Kind:  "PhotoStrippedSize",
								Type:  t.Type,
								Bytes: &jsonBytes{Base64: base64.StdEncoding.EncodeToString(t.Bytes)},
							})
						case *tg.PhotoCachedSize:
							thumbs = append(thumbs, wallPaperThumbJSON{
								Kind:  "PhotoCachedSize",
								Type:  t.Type,
								W:     t.W,
								H:     t.H,
								Bytes: &jsonBytes{Base64: base64.StdEncoding.EncodeToString(t.Bytes)},
							})
						case *tg.PhotoPathSize:
							thumbs = append(thumbs, wallPaperThumbJSON{
								Kind:  "PhotoPathSize",
								Type:  t.Type,
								Bytes: &jsonBytes{Base64: base64.StdEncoding.EncodeToString(t.Bytes)},
							})
						}
					}

					e.Document = &wallPaperDocJSON{
						ID:            d.ID,
						AccessHash:    d.AccessHash,
						FileReference: jsonBytes{Base64: base64.StdEncoding.EncodeToString(d.FileReference)},
						Date:          d.Date,
						MimeType:      d.MimeType,
						Size:          d.Size,
						DCID:          d.DCID,
						File:          docRel,
						SHA256:        docSHA,
						Attributes:    convertAttrs(d.Attributes),
						Thumbs:        thumbs,
					}
					entries[i] = e

					mu.Lock()
					done++
					fmt.Printf("[%d/%d] wallPaper id=%d slug=%s doc=%d (%s, %d bytes, thumbs=%d)\n",
						done, total, e.ID, e.Slug, d.ID, d.MimeType, d.Size, len(thumbs))
					mu.Unlock()
				}(idx, entry, doc)
			}
		}

		wg.Wait()
		if firstErr != nil {
			return firstErr
		}

		// Filter out any unknown constructors that left zero ID.
		filtered := make([]wallPaperJSON, 0, len(entries))
		for _, e := range entries {
			if e.Type != "" {
				filtered = append(filtered, e)
			}
		}

		manifest := wallPaperManifestJSON{
			FetchedAt:  time.Now().UTC(),
			Hash:       res.Hash,
			Count:      len(filtered),
			Wallpapers: filtered,
		}
		body, err := json.MarshalIndent(manifest, "", "  ")
		if err != nil {
			return err
		}
		manifestPath := filepath.Join(outDir, "wallpapers.json")
		if err := os.WriteFile(manifestPath, append(body, '\n'), 0o644); err != nil {
			return err
		}
		log.Printf("done: %d wallpapers saved to %s (%s)", len(filtered), outDir, manifestPath)
		return nil
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Fatalf("client: %v", err)
	}
}
