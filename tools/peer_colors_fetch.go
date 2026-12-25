//go:build ignore

// Run:
//
//	go run ./tools/peer_colors_fetch.go -session tools/worker.session
//
// Fetches help.getPeerColors and help.getPeerProfileColors from Telegram and
// prints the raw TL payloads as JSON for embedding into rpc/peer_colors.go.
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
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
	appHash = "b18441a1ff607e10a989891a5462e627" // desktop
)

func loadSession(sessionPath string) (*session.Data, error) {
	raw, err := os.ReadFile(sessionPath)
	if err != nil {
		return nil, err
	}
	trimmed := strings.TrimSpace(string(raw))
	if strings.HasPrefix(trimmed, "SQLite format 3") {
		out, err := exec.Command("sqlite3", sessionPath,
			"select dc_id||'|'||server_address||'|'||port||'|'||hex(auth_key) from sessions limit 1;").Output()
		if err != nil {
			return nil, fmt.Errorf("read sqlite session: %w", err)
		}
		trimmed = strings.TrimSpace(string(out))
	}
	parts := strings.Split(trimmed, "|")
	if len(parts) != 4 {
		return nil, fmt.Errorf("bad session format in %s: expected dc|ip|port|auth_key_hex", sessionPath)
	}
	dc, err := strconv.Atoi(parts[0])
	if err != nil {
		return nil, fmt.Errorf("bad dc id: %w", err)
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

type colorOptionJSON struct {
	Hidden          bool           `json:"hidden,omitempty"`
	ColorID         int            `json:"color_id"`
	Colors          any            `json:"colors,omitempty"`
	DarkColors      any            `json:"dark_colors,omitempty"`
	ChannelMinLevel int            `json:"channel_min_level,omitempty"`
	GroupMinLevel   int            `json:"group_min_level,omitempty"`
	ColorSetKind    string         `json:"color_set_kind,omitempty"`
	ColorsRaw       map[string]any `json:"colors_raw,omitempty"`
}

func setToAny(set tg.HelpPeerColorSetClass) any {
	if set == nil {
		return nil
	}
	switch s := set.(type) {
	case *tg.HelpPeerColorSet:
		return map[string]any{"colors": s.Colors}
	case *tg.HelpPeerColorProfileSet:
		return map[string]any{
			"palette_colors": s.PaletteColors,
			"bg_colors":      s.BgColors,
			"story_colors":   s.StoryColors,
		}
	default:
		return fmt.Sprintf("%T", set)
	}
}

func dump(name string, raw tg.HelpPeerColorsClass) {
	colors, ok := raw.(*tg.HelpPeerColors)
	if !ok {
		log.Printf("%s: notModified or unexpected %T", name, raw)
		return
	}
	out := make([]colorOptionJSON, 0, len(colors.Colors))
	for _, opt := range colors.Colors {
		row := colorOptionJSON{
			Hidden:  opt.Hidden,
			ColorID: opt.ColorID,
		}
		if v, ok := opt.GetChannelMinLevel(); ok {
			row.ChannelMinLevel = v
		}
		if v, ok := opt.GetGroupMinLevel(); ok {
			row.GroupMinLevel = v
		}
		if opt.Colors != nil {
			row.Colors = setToAny(opt.Colors)
		}
		if opt.DarkColors != nil {
			row.DarkColors = setToAny(opt.DarkColors)
		}
		out = append(out, row)
	}
	payload := map[string]any{
		"hash":   colors.Hash,
		"colors": out,
	}
	pretty, err := json.MarshalIndent(payload, "", " ")
	if err != nil {
		log.Fatalf("marshal %s: %v", name, err)
	}
	fmt.Printf("=== %s (%d options) ===\n%s\n", name, len(out), pretty)
}

func main() {
	sessionPath := flag.String("session", "tools/worker.session", "path to session file (dc|ip|port|auth_key_hex)")
	proxyAddr := flag.String("proxy", "127.0.0.1:7890", "optional SOCKS5 proxy address (empty to disable)")
	timeout := flag.Duration("timeout", 2*time.Minute, "overall timeout")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	mem := &session.StorageMemory{}
	if *sessionPath != "" {
		data, err := loadSession(*sessionPath)
		if err != nil {
			log.Fatalf("load session: %v", err)
		}
		if err := (&session.Loader{Storage: mem}).Save(ctx, data); err != nil {
			log.Fatalf("save session: %v", err)
		}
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
		NoUpdates:      true,
		Resolver:       dcs.Plain(dcs.PlainOptions{Dial: dialer.DialContext}),
	})

	err := client.Run(ctx, func(ctx context.Context) error {
		api := tg.NewClient(client)
		if cfg, err := api.HelpGetConfig(ctx); err != nil {
			log.Printf("probe help.getConfig: %v", err)
		} else {
			log.Printf("probe help.getConfig ok: thisDc=%d", cfg.ThisDC)
		}
		if ttl, err := api.AccountGetAccountTTL(ctx); err != nil {
			log.Printf("probe account.getAccountTTL: %v", err)
		} else {
			log.Printf("probe account.getAccountTTL ok: days=%d", ttl.Days)
		}
		raw, err := api.HelpGetPeerColors(ctx, 0)
		if err != nil {
			return fmt.Errorf("help.getPeerColors: %w", err)
		}
		dump("help.getPeerColors", raw)

		rawProfile, err := api.HelpGetPeerProfileColors(ctx, 0)
		if err != nil {
			return fmt.Errorf("help.getPeerProfileColors: %w", err)
		}
		dump("help.getPeerProfileColors", rawProfile)
		return nil
	})
	if err != nil {
		log.Fatalf("run: %v", err)
	}
}
