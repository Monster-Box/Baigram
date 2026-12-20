package rpc

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/mtp"
)

func TestHelpNearestDC(t *testing.T) {
	t.Cleanup(func() { SetDefaultCountryCode("US") })
	if !SetDefaultCountryCode("us") {
		t.Fatal("valid lowercase country code rejected")
	}
	if SetDefaultCountryCode("USA") {
		t.Fatal("three-letter country code accepted")
	}
	if SetDefaultCountryCode("") {
		t.Fatal("empty country code accepted")
	}

	d := NewDispatcher(nil)
	out, err := callRPCAtCanon(t, d, &mtp.Session{}, &tg.HelpGetNearestDCRequest{})
	if err != nil {
		t.Fatalf("getNearestDC: %v", err)
	}
	dc, ok := out.(*tg.NearestDC)
	if !ok {
		t.Fatalf("getNearestDC out = %T", out)
	}
	if dc.Country != "US" || dc.ThisDC != serverDC || dc.NearestDC != serverDC {
		t.Fatalf("nearestDc = %#v, want US DC %d", dc, serverDC)
	}
}

func TestHelpTermsOfServiceUpdate(t *testing.T) {
	d := NewDispatcher(nil)
	before := time.Now().Add(24 * time.Hour).Unix()
	out, err := callRPCAtCanon(t, d, &mtp.Session{}, &tg.HelpGetTermsOfServiceUpdateRequest{})
	if err != nil {
		t.Fatalf("getTermsOfServiceUpdate: %v", err)
	}
	after := time.Now().Add(24 * time.Hour).Unix()
	update, ok := out.(*tg.HelpTermsOfServiceUpdateEmpty)
	if !ok {
		t.Fatalf("getTermsOfServiceUpdate out = %T", out)
	}
	if int64(update.Expires) < before || int64(update.Expires) > after {
		t.Fatalf("expires = %d, want between %d and %d", update.Expires, before, after)
	}
}

func TestTimezonesLoadAndServe(t *testing.T) {
	const catalogSize = 400
	fixture := timezonesFile{Timezones: make([]Timezone, 0, catalogSize)}
	for i := 0; i < catalogSize; i++ {
		fixture.Timezones = append(fixture.Timezones, Timezone{
			ID:        fmt.Sprintf("Test/Zone_%03d", i),
			Name:      fmt.Sprintf("Zone %03d", i),
			UTCOffset: (i % 24) * 3600,
		})
	}
	raw, err := json.Marshal(fixture)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "timezones.json")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := LoadTimezones(path); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		timezonesMu.Lock()
		timezonesList = nil
		timezonesHash = 0
		timezonesLoaded = false
		timezonesMu.Unlock()
	})
	list, hash, ok := TimezonesSnapshot()
	if !ok || len(list) < 400 {
		t.Fatalf("timezones loaded=%v len=%d, want full catalog", ok, len(list))
	}
	if hash == 0 {
		t.Fatal("timezone hash must be non-zero")
	}

	d := NewDispatcher(nil)
	out, err := callRPCAtCanon(t, d, &mtp.Session{}, &tg.HelpGetTimezonesListRequest{Hash: 0})
	if err != nil {
		t.Fatalf("getTimezonesList(0): %v", err)
	}
	full, ok := out.(*tg.HelpTimezonesList)
	if !ok {
		t.Fatalf("getTimezonesList(0) out = %T", out)
	}
	if full.Hash != hash || len(full.Timezones) != len(list) {
		t.Fatalf("timezones list hash=%d len=%d, want hash=%d len=%d", full.Hash, len(full.Timezones), hash, len(list))
	}

	out, err = callRPCAtCanon(t, d, &mtp.Session{}, &tg.HelpGetTimezonesListRequest{Hash: hash})
	if err != nil {
		t.Fatalf("getTimezonesList(hash): %v", err)
	}
	if _, ok := out.(*tg.HelpTimezonesListNotModified); !ok {
		t.Fatalf("getTimezonesList(hash) out = %T, want NotModified", out)
	}
}

func TestHelpPreLoginGate(t *testing.T) {
	d := NewDispatcher(nil)
	cases := []struct {
		sym layerx.Sym
		req bin.Object
	}{
		{layerx.SymHelpGetNearestDC, &tg.HelpGetNearestDCRequest{}},
		{layerx.SymHelpGetTimezonesList, &tg.HelpGetTimezonesListRequest{}},
		{layerx.SymHelpGetTermsOfServiceUpdate, &tg.HelpGetTermsOfServiceUpdateRequest{}},
	}
	for _, tc := range cases {
		if !isPreLogin(tc.sym) {
			t.Fatalf("%s must be allowed before login", layerx.SymName(tc.sym))
		}
		out := callHandle(t, d, &mtp.Session{}, tc.sym, tc.req)
		if len(out) == 0 {
			t.Fatalf("%s returned empty response (missing handler)", layerx.SymName(tc.sym))
		}
		if code := rpcErrorCode(out); code != 0 {
			t.Fatalf("%s returned rpc error %d %q", layerx.SymName(tc.sym), code, rpcErrorMessage(out))
		}
	}
}
