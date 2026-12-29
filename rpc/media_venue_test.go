package rpc

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func TestSendMediaVenue(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "VenA")
	bob := newTestUser(t, st, "VenB")
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM venues WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
	})

	out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(bob),
		Media: &tg.InputMediaVenue{
			GeoPoint:  &tg.InputGeoPoint{Lat: 37.7897, Long: -122.3942},
			Title:     "Blue Bottle Coffee",
			Address:   "66 Mint St, San Francisco",
			Provider:  "osm",
			VenueID:   "osm-node-1",
			VenueType: "food/default",
		},
		Message:  "let's meet here",
		RandomID: time.Now().UnixNano() & 0x3fffffffffffffff,
	})
	if err != nil {
		t.Fatalf("sendMedia venue: %v", err)
	}
	msgs := updatesMessages(t, out)
	if len(msgs) != 1 {
		t.Fatalf("expected one message, got %d", len(msgs))
	}
	media, ok := msgs[0].Media.(*tg.MessageMediaVenue)
	if !ok {
		t.Fatalf("media type %T", msgs[0].Media)
	}
	if media.Title != "Blue Bottle Coffee" || media.Address != "66 Mint St, San Francisco" ||
		media.Provider != "osm" || media.VenueID != "osm-node-1" || media.VenueType != "food/default" {
		t.Fatalf("venue fields %#v", media)
	}
	geo, ok := media.Geo.(*tg.GeoPoint)
	if !ok {
		t.Fatalf("geo type %T", media.Geo)
	}
	if geo.Lat != 37.7897 || geo.Long != -122.3942 || geo.AccessHash == 0 {
		t.Fatalf("venue geo %#v", geo)
	}

	kind, id, _, _ := messageMediaRow(t, st, alice.ID, bob.ID)
	if kind != database.MediaKindVenue || id == 0 {
		t.Fatalf("stored media kind=%s id=%d", kind, id)
	}
	stored, err := st.GetVenue(ctx, id)
	if err != nil {
		t.Fatalf("reload venue: %v", err)
	}
	if stored.Title != "Blue Bottle Coffee" || stored.VenueType != "food/default" {
		t.Fatalf("stored venue %#v", stored)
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
	got, ok := received.Media.(*tg.MessageMediaVenue)
	if !ok {
		t.Fatalf("history media %T", received.Media)
	}
	if got.Title != "Blue Bottle Coffee" || got.VenueID != "osm-node-1" {
		t.Fatalf("history venue %#v", got)
	}
}

func TestSendMediaVenueValidation(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "VenX")
	bob := newTestUser(t, st, "VenY")

	base := func() *tg.InputMediaVenue {
		return &tg.InputMediaVenue{
			GeoPoint:  &tg.InputGeoPoint{Lat: 1, Long: 2},
			Title:     "Place",
			Address:   "Addr",
			Provider:  "osm",
			VenueID:   "1",
			VenueType: "food/default",
		}
	}

	emptyTitle := base()
	emptyTitle.Title = "   "
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(bob), Media: emptyTitle, RandomID: time.Now().UnixNano() & 0x3fffffffffffffff,
	}); err == nil {
		t.Fatal("empty title must fail")
	} else {
		requireRPCError(t, err, "MEDIA_EMPTY")
	}

	emptyGeo := base()
	emptyGeo.GeoPoint = &tg.InputGeoPointEmpty{}
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(bob), Media: emptyGeo, RandomID: time.Now().UnixNano() & 0x3fffffffffffffff,
	}); err == nil {
		t.Fatal("empty geo point must fail")
	} else {
		requireRPCError(t, err, "MEDIA_EMPTY")
	}

	badLat := base()
	badLat.GeoPoint = &tg.InputGeoPoint{Lat: 91, Long: 0}
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(bob), Media: badLat, RandomID: time.Now().UnixNano() & 0x3fffffffffffffff,
	}); err == nil {
		t.Fatal("out-of-range geo point must fail")
	} else {
		requireRPCError(t, err, "MEDIA_INVALID")
	}

	longTitle := base()
	longTitle.Title = strings.Repeat("n", maxVenueTitleLength+1)
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(bob), Media: longTitle, RandomID: time.Now().UnixNano() & 0x3fffffffffffffff,
	}); err == nil {
		t.Fatal("overlong title must fail")
	} else {
		requireRPCError(t, err, "MEDIA_INVALID")
	}
}

func TestSendMediaVenueRejectsBidiAndInvalidText(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "VenBidi")
	bob := newTestUser(t, st, "VenBidiB")
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM venues WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
	})
	cases := []struct {
		name  string
		title string
	}{
		{"bidi override", "Cafe\u202Eevil"},
		{"invalid utf8", "Cafe\xff"},
	}
	for _, tc := range cases {
		_, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
			Peer: inputPeerOf(bob),
			Media: &tg.InputMediaVenue{
				GeoPoint:  &tg.InputGeoPoint{Lat: 1.5, Long: 2.5},
				Title:     tc.title,
				Address:   "addr",
				Provider:  "osm",
				VenueID:   "v1",
				VenueType: "food/default",
			},
			RandomID: time.Now().UnixNano() & 0x3fffffffffffffff,
		})
		if err == nil {
			t.Fatalf("%s: expected MEDIA_INVALID, got nil", tc.name)
		}
		requireRPCError(t, err, "MEDIA_INVALID")
	}
}
