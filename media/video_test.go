package media

import (
	"bytes"
	"context"
	"encoding/binary"
	"testing"
)

func makeBox(typ string, payload ...[]byte) []byte {
	body := bytes.Join(payload, nil)
	out := make([]byte, 8+len(body))
	binary.BigEndian.PutUint32(out[0:4], uint32(len(out)))
	copy(out[4:8], typ)
	copy(out[8:], body)
	return out
}

func hdlrBox(handler string) []byte {
	payload := make([]byte, 12)
	copy(payload[8:12], handler)
	return makeBox("hdlr", payload)
}

func stcoBox(offset uint32) []byte {
	payload := make([]byte, 12)
	binary.BigEndian.PutUint32(payload[4:8], 1)
	binary.BigEndian.PutUint32(payload[8:12], offset)
	return makeBox("stco", payload)
}

func testMoov(offset uint32, withAudio bool) []byte {
	stbl := makeBox("stbl", stcoBox(offset))
	minf := makeBox("minf", stbl)
	mdia := makeBox("mdia", hdlrBox("vide"), minf)
	children := [][]byte{makeBox("trak", mdia)}
	if withAudio {
		children = append(children, makeBox("trak", makeBox("mdia", hdlrBox("soun"))))
	}
	return makeBox("moov", children...)
}

func testMP4(moovLast bool, withAudio bool) []byte {
	ftyp := makeBox("ftyp", []byte("isom\x00\x00\x02\x00isom"))
	mdat := makeBox("mdat", []byte("0123456789abcdef"))
	moov := testMoov(uint32(len(ftyp)+8), withAudio)
	if moovLast {
		return bytes.Join([][]byte{ftyp, mdat, moov}, nil)
	}
	return bytes.Join([][]byte{ftyp, moov, mdat}, nil)
}

func stcoFirstOffset(t *testing.T, data []byte) uint32 {
	t.Helper()
	idx := bytes.Index(data, []byte("stco"))
	if idx < 0 || idx+16 > len(data) {
		t.Fatal("stco box not found")
	}
	return binary.BigEndian.Uint32(data[idx+12 : idx+16])
}

func TestFaststartMP4(t *testing.T) {
	data := testMP4(true, false)
	moovSize := uint32(len(testMoov(0, false)))
	before := stcoFirstOffset(t, data)

	out, changed := FaststartMP4(data)
	if !changed {
		t.Fatal("expected faststart to change the file")
	}
	if len(out) != len(data) {
		t.Fatalf("length changed: %d -> %d", len(data), len(out))
	}
	boxes, ok := parseBoxes(out)
	if !ok || len(boxes) < 3 {
		t.Fatalf("reassembled boxes invalid: %#v", boxes)
	}
	if boxes[0].typ != "ftyp" || boxes[1].typ != "moov" || boxes[2].typ != "mdat" {
		t.Fatalf("box order: %s %s %s", boxes[0].typ, boxes[1].typ, boxes[2].typ)
	}
	if got, want := stcoFirstOffset(t, out), before+moovSize; got != want {
		t.Fatalf("stco offset: got %d want %d", got, want)
	}

	if _, changed := FaststartMP4(testMP4(false, false)); changed {
		t.Fatal("already-faststart file must not change")
	}
	if _, changed := FaststartMP4([]byte("not an mp4")); changed {
		t.Fatal("garbage must not change")
	}
}

func TestTrackKinds(t *testing.T) {
	hasVideo, hasAudio, ok := TrackKinds(testMoov(0, false))
	if !ok || !hasVideo || hasAudio {
		t.Fatalf("video-only: video=%v audio=%v ok=%v", hasVideo, hasAudio, ok)
	}
	hasVideo, hasAudio, ok = TrackKinds(testMoov(0, true))
	if !ok || !hasVideo || !hasAudio {
		t.Fatalf("video+audio: video=%v audio=%v ok=%v", hasVideo, hasAudio, ok)
	}
	if _, _, ok := TrackKinds([]byte("junk")); ok {
		t.Fatal("garbage must not parse")
	}
}

func TestFaststartBlobAndTrackProbe(t *testing.T) {
	ctx := context.Background()
	ms, err := New(Config{MediaDir: t.TempDir(), UploadDir: t.TempDir(), Driver: "local"})
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	t.Cleanup(func() { _ = ms.Close() })
	data := testMP4(true, false)
	key := "doc:424242"
	if err := ms.WriteBlob(ctx, key, bytes.NewReader(data), int64(len(data))); err != nil {
		t.Fatalf("write blob: %v", err)
	}
	newKey, changed, err := ms.FaststartBlob(ctx, key, int64(len(data)), "video/mp4")
	if err != nil || !changed || newKey == key {
		t.Fatalf("faststart blob: key=%s changed=%v err=%v", newKey, changed, err)
	}
	if got, ok := ms.StatBlob(ctx, newKey); !ok || got != int64(len(data)) {
		t.Fatalf("faststarted size: %d ok=%v", got, ok)
	}
	if hasVideo, hasAudio, ok := ms.MP4TrackKinds(ctx, newKey, int64(len(data))); !ok || !hasVideo || hasAudio {
		t.Fatalf("track probe: video=%v audio=%v ok=%v", hasVideo, hasAudio, ok)
	}
	if _, changed, err := ms.FaststartBlob(ctx, newKey, int64(len(data)), "video/mp4"); err != nil || changed {
		t.Fatalf("second faststart must be a no-op: changed=%v err=%v", changed, err)
	}
	if _, _, err := ms.FaststartBlob(ctx, key, int64(len(data)), "image/jpeg"); err != nil {
		t.Fatalf("non-video mime: %v", err)
	}
}
