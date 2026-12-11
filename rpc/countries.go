package rpc

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
)

// country的type
type Country struct {
	ISO2         string        `json:"iso2"`
	DefaultName  string        `json:"default_name"`
	Name         string        `json:"name,omitempty"`
	Hidden       bool          `json:"hidden,omitempty"`
	CountryCodes []CountryCode `json:"country_codes"`
}

type CountryCode struct {
	Code     string   `json:"code"`
	Prefixes []string `json:"prefixes,omitempty"`
	Patterns []string `json:"patterns,omitempty"`
}

type countriesFile struct {
	Hash      int       `json:"hash"`
	Countries []Country `json:"countries"`
}

var (
	countriesMu       sync.RWMutex
	countriesList     []Country
	countriesHash     int
	countriesLoadedAt bool
)

// 加载func
func LoadCountries(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open countries: %w", err)
	}
	defer f.Close()

	var data countriesFile
	if err := json.NewDecoder(f).Decode(&data); err != nil {
		return fmt.Errorf("decode countries: %w", err)
	}
	if len(data.Countries) == 0 {
		return fmt.Errorf("countries file has no entries")
	}

	countriesMu.Lock()
	countriesList = data.Countries
	countriesHash = data.Hash
	countriesLoadedAt = true
	countriesMu.Unlock()
	return nil
}

// 返回列表
func CountriesSnapshot() ([]Country, int, bool) {
	countriesMu.RLock()
	defer countriesMu.RUnlock()
	return countriesList, countriesHash, countriesLoadedAt
}

// help.getCountriesList.
func registerCountriesHandler(d *Dispatcher) {
	if err := d.table.Add(layerx.SymHelpGetCountriesList, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		list, hash, ok := CountriesSnapshot()
		if !ok {
			return &tg.HelpCountriesListNotModified{}, nil
		}
		out := &tg.HelpCountriesList{
			Hash:      hash,
			Countries: make([]tg.HelpCountry, 0, len(list)),
		}
		for _, c := range list {
			row := tg.HelpCountry{
				Hidden:       c.Hidden,
				ISO2:         c.ISO2,
				DefaultName:  c.DefaultName,
				Name:         c.Name,
				CountryCodes: make([]tg.HelpCountryCode, 0, len(c.CountryCodes)),
			}
			for _, cc := range c.CountryCodes {
				code := tg.HelpCountryCode{CountryCode: cc.Code}
				if len(cc.Prefixes) > 0 {
					code.SetPrefixes(cc.Prefixes)
				}
				if len(cc.Patterns) > 0 {
					code.SetPatterns(cc.Patterns)
				}
				row.CountryCodes = append(row.CountryCodes, code)
			}
			out.Countries = append(out.Countries, row)
		}
		return out, nil
	}); err != nil {
		d.log.Warn("rpc: register getCountriesList", "err", err)
	}
}
