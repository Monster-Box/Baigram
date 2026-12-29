package rpc

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func TestSendMediaGeoPoint(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "GeoA")
	bob := newTestUser(t, st, "GeoB")
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM geo_points WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
	})

	point := &tg.InputGeoPoint{Lat: 37.7749, Long: -122.4194}
	point.SetAccuracyRadius(15)
	out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer:     inputPeerOf(bob),
		Media:    &tg.InputMediaGeoPoint{GeoPoint: point},
		Message:  "location",
		RandomID: time.Now().UnixNano() & 0x3fffffffffffffff,
	})
	if err != nil {
		t.Fatalf("sendMedia geo: %v", err)
	}
	msgs := updatesMessages(t, out)
	if len(msgs) != 1 {
		t.Fatalf("expected one message, got %d", len(msgs))
	}
	media, ok := msgs[0].Media.(*tg.MessageMediaGeo)
	if !ok {
		t.Fatalf("media type %T", msgs[0].Media)
	}
	geo, ok := media.Geo.(*tg.GeoPoint)
	if !ok {
		t.Fatalf("geo type %T", media.Geo)
	}
	if geo.Lat != point.Lat || geo.Long != point.Long {
		t.Fatalf("geo coords lat=%v long=%v", geo.Lat, geo.Long)
	}
	if acc, ok := geo.GetAccuracyRadius(); !ok || acc != 15 {
		t.Fatalf("accuracy=%d ok=%v, want 15", acc, ok)
	}
	if geo.AccessHash == 0 {
		t.Fatal("geo access hash is zero")
	}

	kind, id, _, _ := messageMediaRow(t, st, alice.ID, bob.ID)
	if kind != database.MediaKindGeo || id == 0 {
		t.Fatalf("stored media kind=%s id=%d", kind, id)
	}
	stored, err := st.GetGeoPoint(ctx, id)
	if err != nil {
		t.Fatalf("reload geo: %v", err)
	}
	if stored.Lat != point.Lat || stored.Lng != point.Long || stored.AccuracyRadius != 15 {
		t.Fatalf("stored geo %#v", stored)
	}

	hist, err := callRPCAsErr(t, d, testSession(bob.ID), &tg.MessagesGetHistoryRequest{
		Peer: inputPeerOf(alice), Limit: 10,
	})
	if err != nil {
		t.Fatalf("getHistory: %v", err)
	}
	history := searchMessages(t, hist)
	if len(history) != 1 {
		t.Fatalf("history len %d", len(history))
	}
	received, ok := history[0].(*tg.Message)
	if !ok {
		t.Fatalf("history message %T", history[0])
	}
	got, ok := received.Media.(*tg.MessageMediaGeo)
	if !ok {
		t.Fatalf("history media %T", received.Media)
	}
	gotGeo, ok := got.Geo.(*tg.GeoPoint)
	if !ok {
		t.Fatalf("history geo %T", got.Geo)
	}
	if gotGeo.Lat != point.Lat || gotGeo.Long != point.Long || gotGeo.AccessHash != geo.AccessHash {
		t.Fatalf("history geo %#v", gotGeo)
	}
}

func TestSendMediaGeoPointReplay(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "GeoR")
	bob := newTestUser(t, st, "GeoS")
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM geo_points WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
	})

	req := func() *tg.MessagesSendMediaRequest {
		return &tg.MessagesSendMediaRequest{
			Peer: inputPeerOf(bob),
			Media: &tg.InputMediaGeoPoint{
				GeoPoint: &tg.InputGeoPoint{Lat: 51.5074, Long: -0.1278},
			},
			Message:  "london",
			RandomID: 4242424242,
		}
	}
	first, err := callRPCAsErr(t, d, testSession(alice.ID), req())
	if err != nil {
		t.Fatalf("first send: %v", err)
	}
	second, err := callRPCAsErr(t, d, testSession(alice.ID), req())
	if err != nil {
		t.Fatalf("replay send: %v", err)
	}
	firstMsgs := updatesMessages(t, first)
	secondMsgs := updatesMessages(t, second)
	if len(firstMsgs) != 1 || len(secondMsgs) != 1 || firstMsgs[0].ID != secondMsgs[0].ID {
		t.Fatalf("replay mismatch: %d/%d", firstMsgs[0].ID, secondMsgs[0].ID)
	}
}

func TestSendMediaGeoPointValidation(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "GeoX")
	bob := newTestUser(t, st, "GeoY")

	negativeAccuracy := &tg.InputGeoPoint{Lat: 1, Long: 2}
	negativeAccuracy.SetAccuracyRadius(-1)
	tooFarAccuracy := &tg.InputGeoPoint{Lat: 1, Long: 2}
	tooFarAccuracy.SetAccuracyRadius(maxGeoAccuracyRadius + 1)

	cases := []struct {
		name  string
		media tg.InputMediaClass
	}{
		{"empty point", &tg.InputMediaGeoPoint{GeoPoint: &tg.InputGeoPointEmpty{}}},
		{"lat too high", &tg.InputMediaGeoPoint{GeoPoint: &tg.InputGeoPoint{Lat: 90.1, Long: 0}}},
		{"lat too low", &tg.InputMediaGeoPoint{GeoPoint: &tg.InputGeoPoint{Lat: -90.1, Long: 0}}},
		{"long too high", &tg.InputMediaGeoPoint{GeoPoint: &tg.InputGeoPoint{Lat: 0, Long: 180.1}}},
		{"long too low", &tg.InputMediaGeoPoint{GeoPoint: &tg.InputGeoPoint{Lat: 0, Long: -180.1}}},
		{"nan lat", &tg.InputMediaGeoPoint{GeoPoint: &tg.InputGeoPoint{Lat: math.NaN(), Long: 0}}},
		{"inf long", &tg.InputMediaGeoPoint{GeoPoint: &tg.InputGeoPoint{Lat: 0, Long: math.Inf(1)}}},
		{"negative accuracy", &tg.InputMediaGeoPoint{GeoPoint: negativeAccuracy}},
		{"accuracy too large", &tg.InputMediaGeoPoint{GeoPoint: tooFarAccuracy}},
	}
	for _, tc := range cases {
		_, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
			Peer:     inputPeerOf(bob),
			Media:    tc.media,
			RandomID: time.Now().UnixNano() & 0x3fffffffffffffff,
		})
		if err == nil {
			t.Fatalf("%s: expected MEDIA_INVALID, got nil", tc.name)
		}
		requireRPCError(t, err, "MEDIA_INVALID")
	}
}

func TestSendMediaGeoPointReplayRejectsDifferentCoordinates(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "GeoRepeatA")
	bob := newTestUser(t, st, "GeoRepeatB")
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM geo_points WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
	})

	send := func(lat float64) error {
		_, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
			Peer:     inputPeerOf(bob),
			Media:    &tg.InputMediaGeoPoint{GeoPoint: &tg.InputGeoPoint{Lat: lat, Long: 2.5}},
			Message:  "loc",
			RandomID: 4242424243,
		})
		return err
	}
	if err := send(10.5); err != nil {
		t.Fatalf("first send: %v", err)
	}
	// 同 random_id 但坐标不同必须拒绝（内容指纹参与 replay 比对）。
	err := send(11.5)
	if err == nil {
		t.Fatal("different coordinates with same random_id must fail")
	}
	requireRPCError(t, err, "RANDOM_ID_DUPLICATE")
	// 同 random_id 同坐标仍可重放。
	if err := send(10.5); err != nil {
		t.Fatalf("same coordinates replay: %v", err)
	}
}
