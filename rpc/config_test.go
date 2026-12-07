package rpc

import "testing"

func TestConfigDC2(t *testing.T) {
	SetConfigOverride("127.0.0.1", 9442, true)
	c := buildConfig()
	if c.ThisDC != serverDC {
		t.Fatalf("ThisDC = %d, want %d", c.ThisDC, serverDC)
	}
	if c.WebfileDCID != serverDC {
		t.Fatalf("WebfileDCID = %d, want %d", c.WebfileDCID, serverDC)
	}
	if len(c.DCOptions) != 1 || c.DCOptions[0].ID != serverDC {
		t.Fatalf("DCOptions = %#v, want single DC %d", c.DCOptions, serverDC)
	}
	if photoDC != serverDC {
		t.Fatalf("photoDC = %d, want %d", photoDC, serverDC)
	}
}
