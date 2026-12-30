package rpc

import (
	"os"
	"testing"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/mtp"
)

func yansetestSkip(t *testing.T) {
	t.Helper()
	if _, err := os.Stat("../data/peer_colors.json"); os.IsNotExist(err) { // if not
		t.Skip("not found file! peer color test skip!") // skip test
	}
	if err := LoadPeerColors("../data/peer_colors.json"); err != nil { //if have but error
		t.Fatalf("LoadPeerColors: %v", err) // output fail
	}
}

func TestHelpPeerColors(t *testing.T) {
	//if err := LoadPeerColors("../data/peer_colors.json"); err != nil {
	//	t.Fatalf("LoadPeerColors: %v", err)
	//}
	yansetestSkip(t) //use yansetestSkip to try skip test at githubci

	d := NewDispatcher(nil)
	out, err := callRPCAtCanon(t, d, &mtp.Session{}, &tg.HelpGetPeerColorsRequest{})
	if err != nil {
		t.Fatalf("getPeerColors: %v", err)
	}
	colors, ok := out.(*tg.HelpPeerColors)
	if !ok {
		t.Fatalf("getPeerColors out = %T", out)
	}
	if len(colors.Colors) != 21 {
		t.Fatalf("len(colors) = %d, want 21", len(colors.Colors))
	}
	wantHash, err := tlObjectHash(&tg.HelpPeerColors{Colors: colors.Colors})
	if err != nil {
		t.Fatalf("tlObjectHash: %v", err)
	}
	if colors.Hash == 0 || colors.Hash != wantHash {
		t.Fatalf("hash = %#x, want TL hash %#x", colors.Hash, wantHash)
	}
	for _, opt := range colors.Colors {
		if opt.ColorID <= 6 {
			if opt.Colors != nil || opt.DarkColors != nil {
				t.Fatalf("color %d should use built-in fallback palette, got %+v", opt.ColorID, opt)
			}
			continue
		}
		set, ok := opt.Colors.(*tg.HelpPeerColorSet)
		if !ok || len(set.Colors) == 0 {
			t.Fatalf("color %d missing colors: %T %+v", opt.ColorID, opt.Colors, opt.Colors)
		}
		dark, ok := opt.DarkColors.(*tg.HelpPeerColorSet)
		if !ok || len(dark.Colors) == 0 {
			t.Fatalf("color %d missing dark colors: %T", opt.ColorID, opt.DarkColors)
		}
	}

	cached, err := callRPCAtCanon(t, d, &mtp.Session{}, &tg.HelpGetPeerColorsRequest{Hash: colors.Hash})
	if err != nil {
		t.Fatalf("getPeerColors cached: %v", err)
	}
	if _, ok := cached.(*tg.HelpPeerColorsNotModified); !ok {
		t.Fatalf("getPeerColors with matching hash = %T, want notModified", cached)
	}
}

func TestHelpPeerProfileColors(t *testing.T) {
	//if err := LoadPeerColors("../data/peer_colors.json"); err != nil {
	//	t.Fatalf("LoadPeerColors: %v", err)
	//}
	yansetestSkip(t) //use yansetestSkip to try skip test at githubci

	d := NewDispatcher(nil)
	out, err := callRPCAtCanon(t, d, &mtp.Session{}, &tg.HelpGetPeerProfileColorsRequest{})
	if err != nil {
		t.Fatalf("getPeerProfileColors: %v", err)
	}
	colors, ok := out.(*tg.HelpPeerColors)
	if !ok {
		t.Fatalf("getPeerProfileColors out = %T", out)
	}
	if len(colors.Colors) != 16 {
		t.Fatalf("len(colors) = %d, want 16", len(colors.Colors))
	}
	wantHash, err := tlObjectHash(&tg.HelpPeerColors{Colors: colors.Colors})
	if err != nil {
		t.Fatalf("tlObjectHash: %v", err)
	}
	if colors.Hash == 0 || colors.Hash != wantHash {
		t.Fatalf("hash = %#x, want TL hash %#x", colors.Hash, wantHash)
	}
	for i, opt := range colors.Colors {
		light, ok := opt.Colors.(*tg.HelpPeerColorProfileSet)
		if !ok {
			t.Fatalf("colors[%d].Colors = %T, want profile set", i, opt.Colors)
		}
		if len(light.PaletteColors) == 0 || len(light.BgColors) == 0 || len(light.StoryColors) != 2 {
			t.Fatalf("colors[%d] light profile set incomplete: %+v", i, light)
		}
		dark, ok := opt.DarkColors.(*tg.HelpPeerColorProfileSet)
		if !ok {
			t.Fatalf("colors[%d].DarkColors = %T, want profile set", i, opt.DarkColors)
		}
		if len(dark.PaletteColors) == 0 || len(dark.BgColors) == 0 || len(dark.StoryColors) != 2 {
			t.Fatalf("colors[%d] dark profile set incomplete: %+v", i, dark)
		}
	}

	cached, err := callRPCAtCanon(t, d, &mtp.Session{}, &tg.HelpGetPeerProfileColorsRequest{Hash: colors.Hash})
	if err != nil {
		t.Fatalf("getPeerProfileColors cached: %v", err)
	}
	if _, ok := cached.(*tg.HelpPeerColorsNotModified); !ok {
		t.Fatalf("getPeerProfileColors with matching hash = %T, want notModified", cached)
	}
}

func TestTLObjectHashDependsOnPayload(t *testing.T) {
	a, err := tlObjectHash(&tg.HelpPeerColors{Colors: []tg.HelpPeerColorOption{{ColorID: 0}}})
	if err != nil {
		t.Fatal(err)
	}
	b, err := tlObjectHash(&tg.HelpPeerColors{Colors: []tg.HelpPeerColorOption{{ColorID: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	if a == b || a == 0 || b == 0 {
		t.Fatalf("hash did not change with payload: %#x vs %#x", a, b)
	}
}
