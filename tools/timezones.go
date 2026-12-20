//go:build ignore

// Run:go run ./tools/timezones.go
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
)

// timezone is one row
type timezone struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	UTCOffset int    `json:"utc_offset"`
}

type timezonesFile struct {
	Hash      int        `json:"hash"`
	Timezones []timezone `json:"timezones"`
}

// 官方test app info
const (
	appID   = 17349
	appHash = "344583e45741c457fe1862106095a5eb"
	outFile = "data/timezones.json"//out put file
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	opts, err := telegram.OptionsFromEnvironment(telegram.Options{
		SessionStorage: new(session.StorageMemory),
	})
	if err != nil {
		log.Fatalf("options: %v", err)
	}
	client := telegram.NewClient(appID, appHash, opts)
	var result *timezonesFile

	err = client.Run(ctx, func(ctx context.Context) error {
		log.Println("fetching help.getTimezonesList...")
		api := tg.NewClient(client)
		res, err := api.HelpGetTimezonesList(ctx, 0)
		if err != nil {
			return fmt.Errorf("get timezones: %w", err)
		}
		list, ok := res.(*tg.HelpTimezonesList)
		if !ok {
			return fmt.Errorf("unexpected response type %T", res)
		}

		result = &timezonesFile{
			Hash:      list.Hash,
			Timezones: make([]timezone, 0, len(list.Timezones)),
		}
		for _, tz := range list.Timezones {
			result.Timezones = append(result.Timezones, timezone{
				ID:        tz.ID,
				Name:      tz.Name,
				UTCOffset: tz.UtcOffset,
			})
		}
		log.Printf("got %d timezones, hash=%d", len(result.Timezones), result.Hash)
		return nil
	})
	if err != nil {
		log.Fatalf("oops!出现错误: %v", err)
	}

	dir := filepath.Dir(outFile)
	if err := os.MkdirAll(dir, 0755); err != nil {
		log.Fatalf("mkdir %s: %v", dir, err)
	}
	data, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		log.Fatalf("marshal: %v", err)
	}
	if err := os.WriteFile(outFile, append(data, '\n'), 0644); err != nil {
		log.Fatalf("write %s: %v", outFile, err)
	}
	log.Printf("saved %s (%d bytes)", outFile, len(data))
}
