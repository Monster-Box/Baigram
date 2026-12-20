package mtp

import (
	"encoding/binary"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/mt"
	"github.com/gotd/td/tg"
)

func TestUnwrapInitConnectionProxy(t *testing.T) {
	req := &tg.InitConnectionRequest{
		APIID:          4,
		DeviceModel:    "Pixel",
		SystemVersion:  "15",
		AppVersion:     "12.9",
		SystemLangCode: "en",
		LangPack:       "android",
		LangCode:       "en",
		Query:          &mt.PingRequest{PingID: 7},
	}
	req.SetProxy(tg.InputClientProxy{Address: "1.2.3.4", Port: 443})

	var b bin.Buffer
	if err := req.Encode(&b); err != nil {
		t.Fatal(err)
	}
	ctor, _, body, info, ok, err := UnwrapWithBudgetLayerInit(b.Buf, nil)
	if err != nil {
		t.Fatalf("UnwrapWithBudgetLayerInit: %v", err)
	}
	if !ok {
		t.Fatal("initConnection metadata not reported")
	}
	if ctor != mt.PingRequestTypeID {
		t.Fatalf("inner ctor = 0x%08x, want ping 0x%08x", ctor, mt.PingRequestTypeID)
	}
	if len(body) < 4 || binary.LittleEndian.Uint32(body) != mt.PingRequestTypeID {
		t.Fatalf("inner body ctor = %x", body)
	}
	if info.APID != 4 || info.DeviceModel != "Pixel" || info.LangPack != "android" {
		t.Fatalf("device info = %#v", info)
	}

	inner := StripInit(b.Buf)
	if len(inner) < 4 || binary.LittleEndian.Uint32(inner) != mt.PingRequestTypeID {
		t.Fatalf("StripInit inner = %x", inner)
	}
}
