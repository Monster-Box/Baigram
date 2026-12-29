package media

import (
	"bytes"
	"container/list"
	"context"
	"errors"
	"image"
	"image/color"
	"image/png"
	"log/slog"
	"math"
	"sync"
	"time"
)


const (
	mapTileMinEdge  = 16
	mapTileMaxEdge  = 1024
	mapTileMinZoom  = 13
	mapTileMaxZoom  = 20
	mapTileMinScale = 1
	mapTileMaxScale = 3
	mapTileMaxPixels     = 1 << 20
	mapTileRenderSlots   = 2
	mapTileRenderWait    = 250 * time.Millisecond
	mapTileCacheMaxBytes = 16 << 20
	mapTileCacheTTL      = 10 * time.Minute
	mapTileLogInterval = 30 * time.Second
)

var ErrMapTileBusy = errors.New("map tile render busy")

type mapTileCacheKey struct {
	lat, long  float64
	w, h, zoom int
	scale      int
}

type mapTileCacheEntry struct {
	key  mapTileCacheKey
	data []byte
	at   time.Time
}

var (
	mapTileMu         sync.Mutex
	mapTileCache      = make(map[mapTileCacheKey]*list.Element)
	mapTileCacheOrder = list.New() // front = 最近使用
	mapTileCacheBytes int
	mapTileSlots      = make(chan struct{}, mapTileRenderSlots)
	mapTileProxy      *mapboxTileProxy

	mapTileLogMu   sync.Mutex
	mapTileLastLog time.Time
)

// SetMapTileConfig 配置地图缩略图数据源；token 为空则只用占位图渲染。
// cacheDir 为 Mapbox 磁盘缓存目录（空则返回占位图）。
func SetMapTileConfig(token, cacheDir string) {
	mapTileMu.Lock()
	defer mapTileMu.Unlock()
	if token == "" || cacheDir == "" {
		mapTileProxy = nil
		return
	}
	mapTileProxy = newMapboxTileProxy(token, cacheDir)
}

// GeoMapTile 返回 w×h（逻辑像素，输出按 scale 放大）的静态地图图片与 mime。
// 越界输入按协议范围 clamp（w/h 16-1024、zoom 13-20、scale 1-3）；坐标量化到 1e-5 度。
// 配置了 Mapbox 代理时优先取真实地图（落盘缓存），失败降级为确定性占位图。
// 渲染槽位繁忙时返回 ErrMapTileBusy；ctx 取消时返回 ctx.Err()。
func GeoMapTile(ctx context.Context, userID int64, lat, long float64, w, h, zoom, scale int) ([]byte, string, error) {
	w = clampInt(w, mapTileMinEdge, mapTileMaxEdge)
	h = clampInt(h, mapTileMinEdge, mapTileMaxEdge)
	zoom = clampInt(zoom, mapTileMinZoom, mapTileMaxZoom)
	scale = clampInt(scale, mapTileMinScale, mapTileMaxScale)
	lat = quantizeCoord(lat)
	long = quantizeCoord(long)
	// 像素上限收窄后 scale 会被降级，必须先把有效 scale 算出来，缓存键才和渲染结果一致。
	for scale > 1 && w*scale*h*scale > mapTileMaxPixels {
		scale--
	}

	mapTileMu.Lock()
	proxy := mapTileProxy
	mapTileMu.Unlock()
	if proxy != nil {
		if data, mime, err := proxy.tile(ctx, userID, lat, long, w, h, zoom, scale); err == nil {
			return data, mime, nil
		} else {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, "", ctxErr
			}
			logMapTileFailure(err, zoom)
		}
	}

	key := mapTileCacheKey{lat: lat, long: long, w: w, h: h, zoom: zoom, scale: scale}
	if data, ok := cachedMapTile(key); ok {
		return data, "image/png", nil
	}
	select {
	case mapTileSlots <- struct{}{}:
		defer func() { <-mapTileSlots }()
	case <-ctx.Done():
		return nil, "", ctx.Err()
	case <-time.After(mapTileRenderWait):
		return nil, "", ErrMapTileBusy
	}
	if data, ok := cachedMapTile(key); ok {
		return data, "image/png", nil
	}
	pw, ph := w*scale, h*scale

	img := image.NewRGBA(image.Rect(0, 0, pw, ph))
	background := color.RGBA{R: 0xEB, G: 0xE7, B: 0xDE, A: 0xFF}
	park := color.RGBA{R: 0xCF, G: 0xE4, B: 0xC2, A: 0xFF}
	road := color.RGBA{R: 0xFF, G: 0xFF, B: 0xFF, A: 0xFF}
	roadEdge := color.RGBA{R: 0xD9, G: 0xD3, B: 0xC7, A: 0xFF}
	fillRect(img, 0, 0, pw, ph, background)

	rng := newMapTileRNG(lat, long, zoom)

	// 街格：间距和抖动由坐标种子决定，偏移随经纬度连续变化，避免每个位置都长同一张脸。
	spacing := (48 + int(rng.next()%32)) * scale
	offX := int(math.Abs(long*1e4)) % spacing
	offY := int(math.Abs(lat*1e4)) % spacing
	for x := -offX; x < pw; x += spacing {
		major := ((x+offX)/spacing)%3 == int(rng.next()%3)
		drawVerticalRoad(img, x+int(rng.next()%uint64(spacing/3)), pw, ph, scale, major, road, roadEdge)
	}
	for y := -offY; y < ph; y += spacing {
		major := ((y+offY)/spacing)%3 == int(rng.next()%3)
		drawHorizontalRoad(img, y+int(rng.next()%uint64(spacing/3)), pw, ph, scale, major, road, roadEdge)
	}

	// 两块"绿地"：在网格中随机挑块填充。
	for i := 0; i < 2; i++ {
		bx := int(rng.next() % uint64(pw))
		by := int(rng.next() % uint64(ph))
		bw := (spacing * 3) / 4
		fillRect(img, bx, by, minInt(bx+bw, pw), minInt(by+bw, ph), park)
	}

	drawCenterPin(img, pw, ph, scale)

	var buf bytes.Buffer
	_ = png.Encode(&buf, img)
	data := buf.Bytes()
	storeMapTile(key, data)
	return data, "image/png", nil
}

// quantizeCoord 把经纬度量化到 1e-5 度（约 1 米），与代理缓存键精度一致。
func quantizeCoord(v float64) float64 {
	return math.Round(v*1e5) / 1e5
}

// logMapTileFailure 限频记录代理降级日志（不打印精确坐标，避免日志泄露用户位置）。
func logMapTileFailure(err error, zoom int) {
	mapTileLogMu.Lock()
	now := time.Now()
	should := now.Sub(mapTileLastLog) >= mapTileLogInterval
	if should {
		mapTileLastLog = now
	}
	mapTileLogMu.Unlock()
	if should {
		slog.Warn("map tile proxy failed, fallback to placeholder", "err", err, "zoom", zoom)
	} else {
		slog.Debug("map tile proxy failed, fallback to placeholder", "err", err, "zoom", zoom)
	}
}

func cachedMapTile(key mapTileCacheKey) ([]byte, bool) {
	mapTileMu.Lock()
	defer mapTileMu.Unlock()
	el, ok := mapTileCache[key]
	if !ok {
		return nil, false
	}
	entry := el.Value.(*mapTileCacheEntry)
	if time.Since(entry.at) > mapTileCacheTTL {
		mapTileCacheOrder.Remove(el)
		delete(mapTileCache, key)
		mapTileCacheBytes -= len(entry.data)
		return nil, false
	}
	mapTileCacheOrder.MoveToFront(el)
	return entry.data, true
}

func storeMapTile(key mapTileCacheKey, data []byte) {
	if len(data) == 0 || len(data) > mapTileCacheMaxBytes {
		return
	}
	mapTileMu.Lock()
	defer mapTileMu.Unlock()
	if el, ok := mapTileCache[key]; ok {
		entry := el.Value.(*mapTileCacheEntry)
		mapTileCacheBytes -= len(entry.data)
		entry.data = data
		entry.at = time.Now()
		mapTileCacheBytes += len(data)
		mapTileCacheOrder.MoveToFront(el)
	} else {
		el := mapTileCacheOrder.PushFront(&mapTileCacheEntry{key: key, data: data, at: time.Now()})
		mapTileCache[key] = el
		mapTileCacheBytes += len(data)
	}
	for mapTileCacheBytes > mapTileCacheMaxBytes && mapTileCacheOrder.Len() > 0 {
		back := mapTileCacheOrder.Back()
		entry := back.Value.(*mapTileCacheEntry)
		mapTileCacheOrder.Remove(back)
		delete(mapTileCache, entry.key)
		mapTileCacheBytes -= len(entry.data)
	}
}

// mapTileRNG 是由量化坐标和 zoom 播种的确定性 xorshift64。
type mapTileRNG struct{ state uint64 }

func newMapTileRNG(lat, long float64, zoom int) *mapTileRNG {
	seed := uint64(int64(lat*1e5))*1000003 ^ uint64(int64(long*1e5))*998244353 ^ uint64(zoom)*0x9E3779B97F4A7C15
	if seed == 0 {
		seed = 0x9E3779B97F4A7C15
	}
	return &mapTileRNG{state: seed}
}

func (r *mapTileRNG) next() uint64 {
	r.state ^= r.state << 13
	r.state ^= r.state >> 7
	r.state ^= r.state << 17
	return r.state
}

func fillRect(img *image.RGBA, x0, y0, x1, y1 int, c color.RGBA) {
	bounds := img.Bounds()
	x0, y0 = maxInt(x0, bounds.Min.X), maxInt(y0, bounds.Min.Y)
	x1, y1 = minInt(x1, bounds.Max.X), minInt(y1, bounds.Max.Y)
	for y := y0; y < y1; y++ {
		for x := x0; x < x1; x++ {
			img.SetRGBA(x, y, c)
		}
	}
}

func drawVerticalRoad(img *image.RGBA, x, pw, ph, scale int, major bool, road, edge color.RGBA) {
	width := 2 * scale
	if major {
		width = 4 * scale
	}
	fillRect(img, x-width/2-1, 0, x+width/2+1, ph, edge)
	fillRect(img, x-width/2, 0, x+width/2, ph, road)
}

func drawHorizontalRoad(img *image.RGBA, y, pw, ph, scale int, major bool, road, edge color.RGBA) {
	width := 2 * scale
	if major {
		width = 4 * scale
	}
	fillRect(img, 0, y-width/2-1, pw, y+width/2+1, edge)
	fillRect(img, 0, y-width/2, pw, y+width/2, road)
}

// drawCenterPin 在图片中心画红色定位标记（圆头 + 朝下的三角 + 白心），中心即坐标点。
func drawCenterPin(img *image.RGBA, pw, ph, scale int) {
	pin := color.RGBA{R: 0xE5, G: 0x39, B: 0x35, A: 0xFF}
	pinDark := color.RGBA{R: 0xB7, G: 0x1C, B: 0x1C, A: 0xFF}
	white := color.RGBA{R: 0xFF, G: 0xFF, B: 0xFF, A: 0xFF}
	cx, cy := pw/2, ph/2
	headR := 9 * scale
	headCY := cy - 14*scale
	for y := headCY; y <= cy; y++ {
		t := float64(y-headCY) / float64(cy-headCY)
		half := int(float64(headR) * (1 - t) * 0.82)
		for x := cx - half; x <= cx+half; x++ {
			img.SetRGBA(x, y, pin)
		}
	}
	for dy := -headR - scale; dy <= headR+scale; dy++ {
		for dx := -headR - scale; dx <= headR+scale; dx++ {
			d2 := dx*dx + dy*dy
			switch {
			case d2 <= headR*headR:
				img.SetRGBA(cx+dx, headCY+dy, pin)
			case d2 <= (headR+scale)*(headR+scale):
				img.SetRGBA(cx+dx, headCY+dy, pinDark)
			}
		}
	}
	innerR := 3 * scale
	for dy := -innerR; dy <= innerR; dy++ {
		for dx := -innerR; dx <= innerR; dx++ {
			if dx*dx+dy*dy <= innerR*innerR {
				img.SetRGBA(cx+dx, headCY+dy, white)
			}
		}
	}
}

func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}
