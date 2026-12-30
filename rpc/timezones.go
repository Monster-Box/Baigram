package rpc

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"os"
	"sync"

	"github.com/gotd/td/tg"
)

// Timezone is one row in data/timezones.json.
type Timezone struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	UTCOffset int    `json:"utc_offset"`
}

type timezonesFile struct {
	Hash      int        `json:"hash"`
	Timezones []Timezone `json:"timezones"`
}

var (
	timezonesMu     sync.RWMutex
	timezonesList   []Timezone
	timezonesHash   int
	timezonesLoaded bool
)

var fallbackTimezones = []Timezone{
	{ID: "Etc/UTC", Name: "UTC", UTCOffset: 0},
	{ID: "America/New_York", Name: "Eastern Time", UTCOffset: -5 * 60 * 60},
	{ID: "America/Chicago", Name: "Central Time", UTCOffset: -6 * 60 * 60},
	{ID: "America/Denver", Name: "Mountain Time", UTCOffset: -7 * 60 * 60},
	{ID: "America/Los_Angeles", Name: "Pacific Time", UTCOffset: -8 * 60 * 60},
	{ID: "Asia/Shanghai", Name: "China Standard Time", UTCOffset: 8 * 60 * 60},
}

const fallbackTimezonesHash = 1

func timezonesContentHash(list []Timezone) int {
	data, err := json.Marshal(list)
	if err != nil {
		return fallbackTimezonesHash
	}
	h := fnv.New32a()
	_, _ = h.Write(data)
	hash := int(h.Sum32() & 0x7fffffff)
	if hash == 0 {
		return fallbackTimezonesHash
	}
	return hash
}

// LoadTimezones loads the official timezone catalog served by help.getTimezonesList.
func LoadTimezones(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open timezones: %w", err)
	}
	defer f.Close()

	var data timezonesFile
	if err := json.NewDecoder(f).Decode(&data); err != nil {
		return fmt.Errorf("decode timezones: %w", err)
	}
	if len(data.Timezones) == 0 {
		return fmt.Errorf("timezones file has no entries")
	}
	hash := data.Hash
	if hash == 0 {
		hash = timezonesContentHash(data.Timezones)
	}

	timezonesMu.Lock()
	timezonesList = data.Timezones
	timezonesHash = hash
	timezonesLoaded = true
	timezonesMu.Unlock()
	return nil
}

// returns the loaded timezone catalog and its cache hash
func TimezonesSnapshot() ([]Timezone, int, bool) {
	timezonesMu.RLock()
	defer timezonesMu.RUnlock()
	return timezonesList, timezonesHash, timezonesLoaded
}

func timezonesResponse(hash int) tg.HelpTimezonesListClass {
	timezonesMu.RLock()
	list := timezonesList
	serverHash := timezonesHash
	loaded := timezonesLoaded
	timezonesMu.RUnlock()

	if !loaded {
		list = fallbackTimezones
		serverHash = fallbackTimezonesHash
	}
	if hash != 0 && hash == serverHash {
		return &tg.HelpTimezonesListNotModified{}
	}
	out := &tg.HelpTimezonesList{
		Hash:      serverHash,
		Timezones: make([]tg.Timezone, 0, len(list)),
	}
	for _, tz := range list {
		out.Timezones = append(out.Timezones, tg.Timezone{
			ID:        tz.ID,
			Name:      tz.Name,
			UtcOffset: tz.UTCOffset,
		})
	}
	return out
}
