package rpc

import (
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
)

func TestConfigRevokeFlagsAtLayer228(t *testing.T) {
	c := buildConfig()
	var b bin.Buffer
	if err := layerx.Put(&b, layerx.L228, c); err != nil {
		t.Fatalf("put: %v", err)
	}
	raw := append([]byte(nil), b.Buf...)
	var got tg.Config
	if err := got.Decode(&bin.Buffer{Buf: raw}); err != nil {
		t.Fatalf("decode: %v body=%x", err, raw)
	}
	if !got.RevokePmInbox {
		t.Fatalf("revoke_pm_inbox lost at L228, flags=%b body=%x", got.Flags, raw)
	}
	if got.RevokePmTimeLimit != 2147483647 {
		t.Fatalf("revoke_pm_time_limit=%d", got.RevokePmTimeLimit)
	}
	if got.TestMode {
		t.Fatal("test_mode must be false for a production client")
	}
}
