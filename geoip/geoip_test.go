package geoip

import (
	"os"
	"testing"
)

func TestLookupSapicsDB(t *testing.T) {
	paths := []string{"../data/geoip/dbip-city-ipv4.mmdb", "../data/geoip/dbip-city-ipv6.mmdb"}
	for _, p := range paths {
		if _, err := os.Stat(p); err != nil {
			t.Skipf("mmdb not available: %v", err)
		}
	}
	db, err := OpenAll(paths)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	cases := []struct {
		ip      string
		country string
		region  string
	}{
		{"8.8.8.8", "United States", "California"},
		{"1.1.1.1", "Australia", ""},
	}
	for _, tc := range cases {
		country, region := db.Lookup(tc.ip)
		if country != tc.country {
			t.Fatalf("%s country = %q, want %q", tc.ip, country, tc.country)
		}
		if tc.region != "" && region != tc.region {
			t.Fatalf("%s region = %q, want %q", tc.ip, region, tc.region)
		}
	}
	if country, region := db.Lookup("192.168.1.1"); country != "" || region != "" {
		t.Fatalf("private ip returned %q %q", country, region)
	}
	ipv6 := "2001:4860:4860::8888"
	if country, _ := db.Lookup(ipv6); country == "" {
		t.Fatalf("%s returned an empty country", ipv6)
	}
}
