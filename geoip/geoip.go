package geoip

import (
	"errors"
	"net"
	"strings"
	"sync"

	"github.com/oschwald/maxminddb-golang"
	"golang.org/x/text/language"
	"golang.org/x/text/language/display"
)

type Resolver interface {
	Lookup(ip string) (country, region string)
}

type record struct {
	Country struct {
		Names map[string]string `maxminddb:"names"`
		ISO   string            `maxminddb:"iso_code"`
	} `maxminddb:"country"`
	CountryCode  string `maxminddb:"country_code"`
	Subdivisions []struct {
		Names map[string]string `maxminddb:"names"`
		ISO   string            `maxminddb:"iso_code"`
	} `maxminddb:"subdivisions"`
	State1 string `maxminddb:"state1"`
}

type MMDB struct {
	db    *maxminddb.Reader
	mu    sync.Mutex
	cache map[string][2]string
	order []string
}

const cacheLimit = 4096

func Open(path string) (*MMDB, error) {
	db, err := maxminddb.Open(path)
	if err != nil {
		return nil, err
	}
	return &MMDB{db: db, cache: make(map[string][2]string)}, nil
}

func countryName(iso string) string {
	iso = strings.ToUpper(strings.TrimSpace(iso))
	if iso == "" {
		return ""
	}
	region, err := language.ParseRegion(iso)
	if err != nil {
		return iso
	}
	name := display.English.Regions().Name(region)
	if name == "" {
		return iso
	}
	return name
}

func (m *MMDB) Lookup(raw string) (string, string) {
	ip := net.ParseIP(strings.TrimSpace(raw))
	if ip == nil || ip.IsLoopback() || ip.IsPrivate() || ip.IsUnspecified() {
		return "", ""
	}
	key := ip.String()

	m.mu.Lock()
	if v, ok := m.cache[key]; ok {
		m.mu.Unlock()
		return v[0], v[1]
	}
	m.mu.Unlock()

	var rec record
	if err := m.db.Lookup(ip, &rec); err != nil {
		return "", ""
	}
	country := rec.Country.Names["en"]
	if country == "" {
		country = countryName(rec.CountryCode)
	}
	if country == "" {
		country = countryName(rec.Country.ISO)
	}
	region := ""
	if len(rec.Subdivisions) > 0 {
		region = rec.Subdivisions[0].Names["en"]
	}
	if region == "" {
		region = rec.State1
	}

	m.mu.Lock()
	if len(m.order) >= cacheLimit {
		delete(m.cache, m.order[0])
		m.order = m.order[1:]
	}
	m.cache[key] = [2]string{country, region}
	m.order = append(m.order, key)
	m.mu.Unlock()

	return country, region
}

func (m *MMDB) Close() error {
	if m.db == nil {
		return nil
	}
	return m.db.Close()
}

type Multi struct {
	dbs []*MMDB
}

func OpenAll(paths []string) (*Multi, error) {
	m := &Multi{}
	for _, p := range paths {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		db, err := Open(p)
		if err != nil {
			_ = m.Close()
			return nil, err
		}
		m.dbs = append(m.dbs, db)
	}
	if len(m.dbs) == 0 {
		return nil, errors.New("geoip: no database configured")
	}
	return m, nil
}

func (m *Multi) Lookup(ip string) (string, string) {
	for _, db := range m.dbs {
		country, region := db.Lookup(ip)
		if country != "" {
			return country, region
		}
	}
	return "", ""
}

func (m *Multi) Close() error {
	var err error
	for _, db := range m.dbs {
		if cerr := db.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}
	return err
}
