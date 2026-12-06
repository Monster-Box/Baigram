//go:build ignore

// Run: go run ./tools/countries.go
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
)

//country is one row in countries.json
type country struct {
	ISO2         string       `json:"iso2"`
	DefaultName  string       `json:"default_name"`
	Name         string       `json:"name,omitempty"`
	Hidden       bool         `json:"hidden,omitempty"`
	CountryCodes []countryCode `json:"country_codes"`
}

type countryCode struct {
	Code     string   `json:"code"`
	Prefixes []string `json:"prefixes,omitempty"`
	Patterns []string `json:"patterns,omitempty"`
}

type countriesFile struct {
	Hash      int       `json:"hash"`
	Countries []country `json:"countries"`
}
//官方test app info
const (
	appID   = 17349
	appHash = "344583e45741c457fe1862106095a5eb"
	outFile = "data/countries.json"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	client := telegram.NewClient(appID, appHash, telegram.Options{})
	var result *countriesFile

	err := client.Run(ctx, func(ctx context.Context) error {
		log.Println("fetching help.getCountriesList...")
		api := tg.NewClient(client)
		res, err := api.HelpGetCountriesList(ctx, &tg.HelpGetCountriesListRequest{})
		if err != nil {
			return fmt.Errorf("get countries: %w", err)
		}
		list, ok := res.(*tg.HelpCountriesList)
		if !ok {
			return fmt.Errorf("unexpected response type %T", res)
		}

		result = &countriesFile{Hash: list.Hash, Countries: make([]country, 0, len(list.Countries))}
		for _, c := range list.Countries {
			row := country{
				ISO2:        c.ISO2,
				DefaultName: c.DefaultName,
				Name:        c.Name,
				Hidden:      c.Hidden,
				CountryCodes: make([]countryCode, 0, len(c.CountryCodes)),
			}
			for _, cc := range c.CountryCodes {
				row.CountryCodes = append(row.CountryCodes, countryCode{
					Code:     cc.CountryCode,
					Prefixes: cc.Prefixes,
					Patterns: cc.Patterns,
				})
			}
			result.Countries = append(result.Countries, row)
		}
		log.Printf("got %d countries, hash=%d", len(result.Countries), result.Hash)
		return nil
	})
	if err != nil {
		log.Fatalf("fetch failed: %v", err)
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
