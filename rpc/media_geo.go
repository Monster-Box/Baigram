package rpc

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/binary"
	"fmt"
	"math"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

const maxGeoAccuracyRadius = 100000

func validGeoCoord(v, bound float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= -bound && v <= bound
}

// isGeoInputMedia 判断是否是会写入 geo_points / venues 表的输入媒体。
func isGeoInputMedia(in tg.InputMediaClass) bool {
	switch in.(type) {
	case *tg.InputMediaGeoPoint, *tg.InputMediaVenue:
		return true
	}
	return false
}

// checkGeoWriteRate 对携带位置/场馆的 sendMedia/uploadMedia/sendMultiMedia 做按用户限速：
// 每次 uploadMedia/sendMedia 都会新建一行 geo_points/venues，不限制时孤儿行增速会远超清理速度。
// 配额按媒体条数计（相册里每条 geo/venue 都会创建一行），避免同一次请求创建 10 行却只扣 1 次。
func (d *Dispatcher) checkGeoWriteRate(ctx context.Context, st *database.Store, viewerID int64, medias ...tg.InputMediaClass) error {
	cost := 0
	for _, in := range medias {
		if isGeoInputMedia(in) {
			cost++
		}
	}
	if cost == 0 {
		return nil
	}
	return d.allowGeoRateN(ctx, st, "geowrite", viewerID, geoWriteUserRateMax, cost)
}

func (d *Dispatcher) createGeoPoint(ctx context.Context, st *database.Store, viewerID int64, in tg.InputGeoPointClass) (*database.GeoPoint, error) {
	point, ok := in.(*tg.InputGeoPoint)
	if !ok || point == nil {
		return nil, authErr(400, "MEDIA_INVALID")
	}
	lat, lng := point.Lat, point.Long
	if !validGeoCoord(lat, 90) || !validGeoCoord(lng, 180) {
		return nil, authErr(400, "MEDIA_INVALID")
	}
	accuracy := 0
	if value, ok := point.GetAccuracyRadius(); ok {
		if value < 0 || value > maxGeoAccuracyRadius {
			return nil, authErr(400, "MEDIA_INVALID")
		}
		accuracy = value
	}
	id, err := randomGeoPointInt64()
	if err != nil {
		return nil, err
	}
	accessHash, err := randomGeoPointInt64()
	if err != nil {
		return nil, err
	}
	geo := &database.GeoPoint{
		ID: id, OwnerID: viewerID, AccessHash: accessHash,
		Lat: lat, Lng: lng, AccuracyRadius: accuracy,
	}
	if err := st.CreateGeoPoint(ctx, geo); err != nil {
		return nil, err
	}
	return geo, nil
}

func randomGeoPointInt64() (int64, error) {
	var buf [8]byte
	if _, err := cryptorand.Read(buf[:]); err != nil {
		return 0, err
	}
	id := int64(binary.LittleEndian.Uint64(buf[:]) & 0x7fffffffffffffff)
	if id == 0 {
		id = 1
	}
	return id, nil
}

func geoMessageMedia(g *database.GeoPoint) tg.MessageMediaClass {
	if g == nil {
		return nil
	}
	point := &tg.GeoPoint{Long: g.Lng, Lat: g.Lat, AccessHash: g.AccessHash}
	if g.AccuracyRadius > 0 {
		point.SetAccuracyRadius(g.AccuracyRadius)
	}
	return &tg.MessageMediaGeo{Geo: point}
}

func geoPointFingerprint(lat, lng float64, accuracy int) string {
	return fmt.Sprintf("geo:%v:%v:%d", lat, lng, accuracy)
}

func geoInputFingerprint(in tg.InputGeoPointClass) string {
	point, ok := in.(*tg.InputGeoPoint)
	if !ok || point == nil {
		return "geo:invalid"
	}
	accuracy, _ := point.GetAccuracyRadius()
	return geoPointFingerprint(point.Lat, point.Long, accuracy)
}
