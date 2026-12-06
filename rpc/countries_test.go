// THIS TEST FILE IS WRITE BY hy4-Flash
// WorkBuddy Free Model

package rpc

import (
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
)

func TestCountriesLoadAndServe(t *testing.T) {
	if err := LoadCountries("../data/countries.json"); err != nil {
		t.Fatal(err)
	}
	list, hash, ok := CountriesSnapshot()
	if !ok || len(list) == 0 {
		t.Fatalf("countries not loaded")
	}
	t.Logf("loaded %d countries hash=%d", len(list), hash)

	d := NewDispatcher(nil)
	req := &tg.HelpGetCountriesListRequest{}
	var b bin.Buffer
	if err := layerx.Put(&b, layerx.L228, req); err != nil {
		t.Fatal(err)
	}
	taken, err := d.table.TakeOpt(layerx.L228, &b, layerx.Opts{})
	if err != nil {
		t.Fatalf("take: %v", err)
	}
	if taken.Mark().Sym() != layerx.SymHelpGetCountriesList {
		t.Fatalf("wrong sym: %s", layerx.SymName(taken.Mark().Sym()))
	}
	t.Log("layerx dispatch OK")
}
