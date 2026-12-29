package rpc

import (
	"context"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

const (
	maxVenueTitleLength    = 256
	maxVenueAddressLength  = 512
	maxVenueProviderLength = 64
	maxVenueIDLength       = 256
)

// isBidiControl 判断 Unicode 双向文本控制字符（可用来做视觉伪装/同形欺骗）。
func isBidiControl(r rune) bool {
	switch {
	case r >= 0x202A && r <= 0x202E, // LRE/RLE/PDF/LRO/RLO
		r >= 0x2066 && r <= 0x2069, // LRI/RLI/FSI/PDI
		r == 0x200E || r == 0x200F || r == 0x061C:
		return true
	}
	return false
}

// venueTextOK 校验场馆文本字段：合法 UTF-8、无控制字符、无 bidi 控制符。
func venueTextOK(s string) bool {
	if !utf8.ValidString(s) || !contactTextOK(s) {
		return false
	}
	for _, r := range s {
		if isBidiControl(r) || (r >= 0x80 && r <= 0x9f) { // bidi 控制符 / C1 控制字符
			return false
		}
	}
	return true
}

func (d *Dispatcher) createVenue(ctx context.Context, st *database.Store, viewerID int64, in *tg.InputMediaVenue) (*database.Venue, error) {
	point, ok := in.GeoPoint.(*tg.InputGeoPoint)
	if !ok || point == nil {
		return nil, authErr(400, "MEDIA_EMPTY")
	}
	if !validGeoCoord(point.Lat, 90) || !validGeoCoord(point.Long, 180) {
		return nil, authErr(400, "MEDIA_INVALID")
	}
	title := strings.TrimSpace(in.Title)
	address := strings.TrimSpace(in.Address)
	provider := strings.TrimSpace(in.Provider)
	venueID := strings.TrimSpace(in.VenueID)
	venueType := strings.TrimSpace(in.VenueType)
	if title == "" {
		return nil, authErr(400, "MEDIA_EMPTY")
	}
	if utf16Len(title) > maxVenueTitleLength || utf16Len(address) > maxVenueAddressLength ||
		utf16Len(provider) > maxVenueProviderLength || utf16Len(venueID) > maxVenueIDLength ||
		utf16Len(venueType) > maxVenueIDLength {
		return nil, authErr(400, "MEDIA_INVALID")
	}
	if !venueTextOK(title) || !venueTextOK(address) || !venueTextOK(provider) ||
		!venueTextOK(venueID) || !venueTextOK(venueType) {
		return nil, authErr(400, "MEDIA_INVALID")
	}
	id, err := randomGeoPointInt64()
	if err != nil {
		return nil, err
	}
	accessHash, err := randomGeoPointInt64()
	if err != nil {
		return nil, err
	}
	venue := &database.Venue{
		ID: id, OwnerID: viewerID, AccessHash: accessHash,
		Lat: point.Lat, Lng: point.Long,
		Title: title, Address: address, Provider: provider, VenueID: venueID, VenueType: venueType,
	}
	if err := st.CreateVenue(ctx, venue); err != nil {
		return nil, err
	}
	return venue, nil
}

func venueMessageMedia(v *database.Venue) tg.MessageMediaClass {
	if v == nil {
		return nil
	}
	return &tg.MessageMediaVenue{
		Geo:       &tg.GeoPoint{Long: v.Lng, Lat: v.Lat, AccessHash: v.AccessHash},
		Title:     v.Title,
		Address:   v.Address,
		Provider:  v.Provider,
		VenueID:   v.VenueID,
		VenueType: v.VenueType,
	}
}

// venueFingerprint 是场馆字段的规范指纹（字段先 TrimSpace，与 createVenue 的存储值一致，
// 这样重试时输入里的多余空白不会导致误判）。
func venueFingerprint(lat, lng float64, title, address, provider, venueID, venueType string) string {
	return fmt.Sprintf("venue:%v:%v:%s:%s:%s:%s:%s", lat, lng,
		strings.TrimSpace(title), strings.TrimSpace(address), strings.TrimSpace(provider),
		strings.TrimSpace(venueID), strings.TrimSpace(venueType))
}

func venueInputFingerprint(in *tg.InputMediaVenue) string {
	point, ok := in.GeoPoint.(*tg.InputGeoPoint)
	if !ok || point == nil {
		return "venue:invalid"
	}
	return venueFingerprint(point.Lat, point.Long, in.Title, in.Address, in.Provider, in.VenueID, in.VenueType)
}
