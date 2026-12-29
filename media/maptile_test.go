package media

import (
	"bytes"
	"container/list"
	"context"
	"fmt"
	"image/png"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakePNG 只需要通过魔数检测，不要求能解码。
var fakePNG = append([]byte{0x89, 'P', 'N', 'G', 0x0D, 0x0A, 0x1A, 0x0A}, bytes.Repeat([]byte{0x42}, 64)...)

func withTestProxy(t *testing.T, proxy *mapboxTileProxy) {
	t.Helper()
	mapTileMu.Lock()
	prev := mapTileProxy
	mapTileProxy = proxy
	mapTileMu.Unlock()
	t.Cleanup(func() {
		mapTileMu.Lock()
		mapTileProxy = prev
		mapTileCache = make(map[mapTileCacheKey]*list.Element)
		mapTileCacheOrder = list.New()
		mapTileCacheBytes = 0
		mapTileMu.Unlock()
	})
}

func TestGeoMapTileDeterministicPNG(t *testing.T) {
	first, mime, err := GeoMapTile(context.Background(), 1001, 39.9042, 116.4074, 256, 128, 15, 2)
	if err != nil {
		t.Fatalf("first tile: %v", err)
	}
	second, _, err := GeoMapTile(context.Background(), 1001, 39.9042, 116.4074, 256, 128, 15, 2)
	if err != nil {
		t.Fatalf("second tile: %v", err)
	}
	if mime != "image/png" {
		t.Fatalf("mime = %q, want image/png", mime)
	}
	if !bytes.Equal(first, second) {
		t.Fatal("map tile must be byte-identical for identical input (chunked download consistency)")
	}
	img, err := png.Decode(bytes.NewReader(first))
	if err != nil {
		t.Fatalf("decode png: %v", err)
	}
	if img.Bounds().Dx() != 512 || img.Bounds().Dy() != 256 {
		t.Fatalf("tile dims = %dx%d, want 512x256 (w*scale x h*scale)", img.Bounds().Dx(), img.Bounds().Dy())
	}
}

func TestGeoMapTileQuantizesCoordinates(t *testing.T) {
	// 1e-5 度以下的差异被量化掉：同一张缓存图，不会铸造新键。
	a, _, err := GeoMapTile(context.Background(), 1001, 39.904200001, 116.407400002, 128, 128, 15, 1)
	if err != nil {
		t.Fatalf("a: %v", err)
	}
	b, _, err := GeoMapTile(context.Background(), 1001, 39.904200004, 116.407400004, 128, 128, 15, 1)
	if err != nil {
		t.Fatalf("b: %v", err)
	}
	if !bytes.Equal(a, b) {
		t.Fatal("coordinates differing below 1e-5 must render identical tiles")
	}
}

func TestGeoMapTileClampsBounds(t *testing.T) {
	tile, _, err := GeoMapTile(context.Background(), 1001, 0, 0, 99999, -5, 99, 9)
	if err != nil {
		t.Fatalf("tile: %v", err)
	}
	img, err := png.Decode(bytes.NewReader(tile))
	if err != nil {
		t.Fatalf("decode png: %v", err)
	}
	// w clamp 1024、h clamp 16、scale clamp 3（3072x48=147456 像素未超 mapTileMaxPixels）。
	if img.Bounds().Dx() != 1024*3 || img.Bounds().Dy() != 16*3 {
		t.Fatalf("tile dims = %dx%d, want 3072x48", img.Bounds().Dx(), img.Bounds().Dy())
	}
}

func TestGeoMapTilePixelBudgetShrinksScale(t *testing.T) {
	// 1024x1024@2x=4M 像素超过 mapTileMaxPixels(1M)，scale 降为 1。
	tile, _, err := GeoMapTile(context.Background(), 1001, 12.34567, 45.67891, 1024, 1024, 15, 2)
	if err != nil {
		t.Fatalf("tile: %v", err)
	}
	img, err := png.Decode(bytes.NewReader(tile))
	if err != nil {
		t.Fatalf("decode png: %v", err)
	}
	if img.Bounds().Dx() != 1024 || img.Bounds().Dy() != 1024 {
		t.Fatalf("tile dims = %dx%d, want 1024x1024", img.Bounds().Dx(), img.Bounds().Dy())
	}
}

func TestGeoMapTileDiffersByLocation(t *testing.T) {
	a, _, err := GeoMapTile(context.Background(), 1001, 39.9042, 116.4074, 128, 128, 15, 1)
	if err != nil {
		t.Fatalf("a: %v", err)
	}
	b, _, err := GeoMapTile(context.Background(), 1001, 31.2304, 121.4737, 128, 128, 15, 1)
	if err != nil {
		t.Fatalf("b: %v", err)
	}
	if bytes.Equal(a, b) {
		t.Fatal("different locations should render different tiles")
	}
}

func TestGeoMapTileRenderSlotRespectsContext(t *testing.T) {
	// 占满全部渲染槽位，验证等待中的请求能快速返回 ErrMapTileBusy 而不是长时间阻塞 worker。
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for i := 0; i < mapTileRenderSlots; i++ {
		mapTileSlots <- struct{}{}
	}
	defer func() {
		for i := 0; i < mapTileRenderSlots; i++ {
			<-mapTileSlots
		}
	}()
	start := time.Now()
	_, _, err := GeoMapTile(ctx, 1001, 1.23456, 2.34567, 64, 64, 15, 1)
	if err != ErrMapTileBusy {
		t.Fatalf("err = %v, want ErrMapTileBusy", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("busy fallback took %v, want short wait", elapsed)
	}

	// ctx 取消时立即返回。
	canceled, stop := context.WithCancel(context.Background())
	stop()
	if _, _, err := GeoMapTile(canceled, 1001, 1.23456, 2.34567, 64, 64, 15, 1); err == nil {
		t.Fatal("canceled context must fail")
	}
}

func TestGeoMapTileProxyFetchesAndCaches(t *testing.T) {
	var calls atomic.Int32
	var mu sync.Mutex
	var lastPath, lastQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		mu.Lock()
		lastPath = r.URL.Path
		lastQuery = r.URL.RawQuery
		mu.Unlock()
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(fakePNG)
	}))
	t.Cleanup(srv.Close)
	proxy := newMapboxTileProxy("test-token", t.TempDir())
	proxy.baseURL = srv.URL
	withTestProxy(t, proxy)

	first, mime, err := GeoMapTile(context.Background(), 1001, 39.9042, 116.4074, 256, 128, 15, 2)
	if err != nil {
		t.Fatalf("first tile: %v", err)
	}
	if mime != "image/png" {
		t.Fatalf("mime = %q, want image/png", mime)
	}
	if !bytes.Equal(first, fakePNG) {
		t.Fatal("first fetch did not return upstream bytes")
	}
	// Mapbox form: /styles/v1/mapbox/streets-v12/static/{long},{lat},{zoom}/{w}x{h}@2x
	mu.Lock()
	path, query := lastPath, lastQuery
	mu.Unlock()
	if !strings.Contains(path, "/static/116.40740,39.90420,15/256x128@2x") {
		t.Fatalf("unexpected upstream path: %s", path)
	}
	if !strings.Contains(query, "access_token=test-token") {
		t.Fatalf("missing access token in query: %s", query)
	}

	// 第二次（包括重复分片读取）必须走缓存，不再请求上游。
	second, _, err := GeoMapTile(context.Background(), 1001, 39.9042, 116.4074, 256, 128, 15, 2)
	if err != nil {
		t.Fatalf("second tile: %v", err)
	}
	if !bytes.Equal(first, second) {
		t.Fatal("cached bytes differ from first fetch")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("upstream calls = %d, want 1 (second hit must be cached)", got)
	}
}

func TestGeoMapTileProxyScaleOneOmitsRetina(t *testing.T) {
	var mu sync.Mutex
	var lastPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		lastPath = r.URL.Path
		mu.Unlock()
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(fakePNG)
	}))
	t.Cleanup(srv.Close)
	proxy := newMapboxTileProxy("test-token", t.TempDir())
	proxy.baseURL = srv.URL
	withTestProxy(t, proxy)

	if _, _, err := GeoMapTile(context.Background(), 1001, 1.5, 2.5, 100, 100, 16, 1); err != nil {
		t.Fatalf("tile: %v", err)
	}
	mu.Lock()
	path := lastPath
	mu.Unlock()
	if strings.Contains(path, "@2x") {
		t.Fatalf("scale=1 must not request retina: %s", path)
	}
}

func TestGeoMapTileProxyFallsBackToPlaceholder(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)
	proxy := newMapboxTileProxy("test-token", t.TempDir())
	proxy.baseURL = srv.URL
	// 先算出纯占位图作为期望值（降级路径必须与它字节一致，分片重发才能前后一致）。
	expected, _, err := GeoMapTile(context.Background(), 1001, 39.9042, 116.4074, 256, 128, 15, 2)
	if err != nil {
		t.Fatalf("expected tile: %v", err)
	}
	withTestProxy(t, proxy)

	data, mime, err := GeoMapTile(context.Background(), 1001, 39.9042, 116.4074, 256, 128, 15, 2)
	if err != nil {
		t.Fatalf("fallback tile: %v", err)
	}
	if len(data) == 0 || mime != "image/png" {
		t.Fatalf("fallback placeholder missing: len=%d mime=%q", len(data), mime)
	}
	if !bytes.Equal(data, expected) {
		t.Fatal("fallback placeholder differs from deterministic rendering")
	}

	// 负缓存：失败后的后续分片请求不能再打上游。
	again, _, err := GeoMapTile(context.Background(), 1001, 39.9042, 116.4074, 256, 128, 15, 2)
	if err != nil {
		t.Fatalf("again tile: %v", err)
	}
	if !bytes.Equal(again, expected) {
		t.Fatal("placeholder must stay byte-identical during failure backoff")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("upstream calls = %d, want 1 (failure must be negative-cached)", got)
	}

	// 负缓存过期后允许重试并恢复真实地图。
	proxy.mu.Lock()
	for k := range proxy.failures {
		proxy.failures[k] = time.Now().Add(-2 * mapTileFailureTTL)
	}
	proxy.mu.Unlock()
	recovered := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(fakePNG)
	}))
	t.Cleanup(recovered.Close)
	proxy.baseURL = recovered.URL
	got, _, err := GeoMapTile(context.Background(), 1001, 39.9042, 116.4074, 256, 128, 15, 2)
	if err != nil {
		t.Fatalf("recovered tile: %v", err)
	}
	if !bytes.Equal(got, fakePNG) {
		t.Fatal("proxy must recover after failure TTL expires")
	}
}

func TestGeoMapTileProxyPerUserFetchQuota(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(fakePNG)
	}))
	t.Cleanup(srv.Close)
	proxy := newMapboxTileProxy("test-token", t.TempDir())
	proxy.baseURL = srv.URL
	withTestProxy(t, proxy)

	// 单个用户超过每分钟拉取上限后直接降级占位图（不访问上游）。
	for i := 0; i < mapTileFetchUserLimit; i++ {
		lat := 10.0 + float64(i)*0.01
		if _, _, err := GeoMapTile(context.Background(), 2001, lat, 20.0, 64, 64, 15, 1); err != nil {
			t.Fatalf("tile %d: %v", i, err)
		}
	}
	before := calls.Load()
	if _, _, err := GeoMapTile(context.Background(), 2001, 12.34567, 20.0, 64, 64, 15, 1); err != nil {
		t.Fatalf("quota tile: %v", err)
	}
	if calls.Load() != before {
		t.Fatalf("user over quota must not hit upstream (calls %d -> %d)", before, calls.Load())
	}
	// 另一个用户不受影响（换一个未被负缓存的坐标）。
	if _, _, err := GeoMapTile(context.Background(), 2002, 12.34567, 21.0, 64, 64, 15, 1); err != nil {
		t.Fatalf("other user tile: %v", err)
	}
	if calls.Load() != before+1 {
		t.Fatalf("other user should still fetch (calls %d -> %d)", before, calls.Load())
	}
}

func TestMapTileFailureTableBounded(t *testing.T) {
	proxy := newMapboxTileProxy("test-token", t.TempDir())
	for i := 0; i < mapTileFailureMaxEntries+100; i++ {
		proxy.markFailed(fmt.Sprintf("k-%d", i))
	}
	proxy.mu.Lock()
	size := len(proxy.failures)
	proxy.mu.Unlock()
	if size > mapTileFailureMaxEntries {
		t.Fatalf("failures table grew to %d, want <= %d", size, mapTileFailureMaxEntries)
	}
}

func TestGeoMapTileProxyServesFromMemoryAfterFetch(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(fakePNG)
	}))
	t.Cleanup(srv.Close)
	proxy := newMapboxTileProxy("test-token", t.TempDir())
	proxy.baseURL = srv.URL
	withTestProxy(t, proxy)

	first, _, err := GeoMapTile(context.Background(), 1001, 23.45678, 45.67891, 64, 64, 15, 1)
	if err != nil {
		t.Fatalf("first tile: %v", err)
	}
	// 篡改磁盘缓存文件：若仍返回原字节，说明命中了内存热缓存而不是每次都读盘。
	key := fmt.Sprintf("v2-%.5f-%.5f-%d-%dx%d", 23.45678, 45.67891, 15, 64, 64)
	if err := os.WriteFile(proxy.cachePath(key), []byte("corrupted"), 0o644); err != nil {
		t.Fatalf("tamper disk cache: %v", err)
	}
	second, _, err := GeoMapTile(context.Background(), 1001, 23.45678, 45.67891, 64, 64, 15, 1)
	if err != nil {
		t.Fatalf("second tile: %v", err)
	}
	if !bytes.Equal(first, second) {
		t.Fatal("second request should be served from memory hot cache")
	}
	if calls.Load() != 1 {
		t.Fatalf("upstream calls = %d, want 1", calls.Load())
	}
}
