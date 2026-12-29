package media

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"
)

const (
	mapTileFetchTimeout   = 15 * time.Second
	mapTileMaxFetchBytes  = 8 << 20 // 防御上限；640x640@2x
	mapTileFailureTTL     = 10 * time.Minute
	mapboxStaticStyleBase = "/styles/v1/mapbox/streets-v12/static"

	// mapTileEdgeStep 是拉取尺寸的量化步进（向上取整）；客户端拿到略大的图后自适应缩放。
	mapTileEdgeStep = 32
	// mapTileMemTTL/mapTileMemMaxBytes 是热缓存/写盘失败兜底字节缓存的保留期和总量上限。
	mapTileMemTTL      = 10 * time.Minute
	mapTileMemMaxBytes = 32 << 20
	// mapTileDiskMaxBytes 是磁盘缓存总上限；超出后按 mtime 淘汰到 90%。
	mapTileDiskMaxBytes = int64(256 << 20)
	// mapTileDiskMinAge 保护刚写入的文件（可能正在被分片下载），淘汰只删早于该年龄的文件。
	mapTileDiskMinAge = 10 * time.Minute
	// mapTileFetchRateLimit 是全局每分钟上游拉取上限；mapTileFetchUserLimit 是单用户每分钟上限，
	// 两者叠加防止单个用户抢光全站配额。
	mapTileFetchRateLimit  = 120
	mapTileFetchUserLimit  = 20
	mapTileFetchRateWindow = time.Minute
	// mapTileFetchConcurrency 是同时进行的外部拉取数上限（信号量，拿不到直接降级占位图）。
	mapTileFetchConcurrency = 4
	// mapTileUserFetchMaxEntries 限制按用户配额表的规模，避免无界内存。
	mapTileUserFetchMaxEntries = 4096
	// mapTileFailureMaxEntries 限制负缓存规模，超出时清空重建。
	mapTileFailureMaxEntries = 8192
	// mapTileFailureSweepInterval 控制失败表全量清理的频率（避免每次失败 O(n) 扫描）。
	mapTileFailureSweepInterval = 30 * time.Second
	// mapTileSweepInterval 控制磁盘淘汰的后台扫描节流；mapTileSweepIdleInterval 是低占用时
	// 定期打扫（回收 .tmp）的间隔。
	mapTileSweepInterval     = 30 * time.Second
	mapTileSweepIdleInterval = time.Hour
	// mapTileTmpMaxAge 是崩溃遗留 .tmp 文件的回收阈值。
	mapTileTmpMaxAge = time.Hour
)

var (
	errMapTileBackoff   = errors.New("map tile fetch in failure backoff")
	errMapTileRateLimit = errors.New("map tile fetch rate limited")
	errMapTileBusy      = errors.New("map tile fetch concurrency limited")
)

type memTileEntry struct {
	data []byte
	at   time.Time
}

type mapboxTileProxy struct {
	token        string
	baseURL      string // 默认 https://api.mapbox.com；测试注入 httptest 地址
	dir          string
	client       *http.Client
	maxDiskBytes int64
	fetchSem     chan struct{}

	group   singleflight.Group
	sweepMu sync.Mutex

	diskBytes    atomic.Int64
	sweepRunning atomic.Bool
	lastSweep    atomic.Int64 // unix nano

	mu             sync.Mutex
	failures       map[string]time.Time // key → 失败时间（负缓存）
	failuresSwept  time.Time
	memTiles       map[string]memTileEntry
	memBytes       int
	memSwept       time.Time
	fetchTimes     []time.Time // 全局上游拉取滑动窗口
	userFetch      map[int64][]time.Time
	userFetchSwept time.Time
}

func newMapboxTileProxy(token, cacheDir string) *mapboxTileProxy {
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:          8,
		MaxIdleConnsPerHost:   8,
		IdleConnTimeout:       30 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: 10 * time.Second,
	}
	p := &mapboxTileProxy{
		token:        token,
		baseURL:      "https://api.mapbox.com",
		dir:          cacheDir,
		client:       &http.Client{Timeout: mapTileFetchTimeout, Transport: transport},
		maxDiskBytes: mapTileDiskMaxBytes,
		fetchSem:     make(chan struct{}, mapTileFetchConcurrency),
		failures:     make(map[string]time.Time),
		memTiles:     make(map[string]memTileEntry),
		userFetch:    make(map[int64][]time.Time),
	}
	// 启动时同步扫一遍目录：校准磁盘占用并回收上次崩溃遗留的 .tmp。
	p.sweepDisk()
	p.lastSweep.Store(time.Now().UnixNano())
	return p
}

// tile 返回 (lat,long,zoom,w,h,scale) 的静态地图字节；输入须已 clamp 且坐标已量化。
func (p *mapboxTileProxy) tile(ctx context.Context, userID int64, lat, long float64, w, h, zoom, scale int) ([]byte, string, error) {
	// Mapbox 静态图只支持 @2x；scale 3 也按 2x 拉取（客户端自适应缩放到目标尺寸）。
	retina := ""
	if scale >= 2 {
		retina = "@2x"
	}
	// 尺寸量化收窄客户端可铸造的键空间；客户端把略大的图自适应缩放到目标矩形。
	w = quantizeTileEdge(w)
	h = quantizeTileEdge(h)
	key := fmt.Sprintf("v2-%.5f-%.5f-%d-%dx%d%s", lat, long, zoom, w, h, retina)
	path := p.cachePath(key)
	// 先查内存热缓存：落盘命中后曾放入热缓存的分片不再重复整文件读盘（读放大 M3）。
	if data, ok := p.cachedMemTile(key); ok {
		return data, mapTileMime(data), nil
	}
	if data, err := os.ReadFile(path); err == nil && len(data) > 0 {
		p.rememberMemTile(key, data)
		return data, mapTileMime(data), nil
	}
	if p.recentlyFailed(key) {
		return nil, "", errMapTileBackoff
	}
	// 用 DoChan + 调用方 ctx 取消：单个等待分片断开时立即释放 RPC worker；
	// 共享拉取不绑定首个调用方 ctx（context.WithoutCancel，仍受 15s 总超时约束），
	// 避免 leader 断开连带让同一张图的其他分片降级占位图造成字节不一致。
	ch := p.group.DoChan(key, func() (any, error) {
		if data, ok := p.cachedMemTile(key); ok {
			return data, nil
		}
		if data, err := os.ReadFile(path); err == nil && len(data) > 0 {
			p.rememberMemTile(key, data)
			return data, nil
		}
		if !p.allowFetch(userID) {
			// 全局限速/单用户限速：负缓存让该 key 短时间内稳定留在占位图，不访问上游也不翻面。
			p.markFailed(key)
			return nil, errMapTileRateLimit
		}
		select {
		case p.fetchSem <- struct{}{}:
			defer func() { <-p.fetchSem }()
		default:
			// 并发信号量已满：立即降级占位图，不阻塞 RPC worker。
			p.markFailed(key)
			return nil, errMapTileBusy
		}
		data, err := p.fetch(context.WithoutCancel(ctx), lat, long, w, h, zoom, retina)
		if err != nil {
			p.markFailed(key)
			return nil, err
		}
		if err := p.store(path, data); err != nil {
			// 写盘失败后必须放进内存兜底，否则持久磁盘故障会退化成每个分片一次外部请求。
			p.rememberMemTile(key, data)
			// 日志只记缓存文件名哈希，不打印含经纬度的 key。
			slog.Warn("map tile cache write failed, serving from memory", "err", err, "file", filepath.Base(path))
		} else {
			p.noteStored(len(data))
			// 拉取成功的字节也放进内存热缓存，后续分片直接命中内存，不再重复读盘。
			p.rememberMemTile(key, data)
		}
		return data, nil
	})
	select {
	case res := <-ch:
		if res.Err != nil {
			return nil, "", res.Err
		}
		data := res.Val.([]byte)
		return data, mapTileMime(data), nil
	case <-ctx.Done():
		return nil, "", ctx.Err()
	}
}

// quantizeTileEdge 把边长向上取整到 mapTileEdgeStep 的倍数（调用方已 clamp 到 16..1024）。
func quantizeTileEdge(v int) int {
	q := ((v + mapTileEdgeStep - 1) / mapTileEdgeStep) * mapTileEdgeStep
	if q > mapTileMaxEdge {
		return mapTileMaxEdge
	}
	return q
}

// fetch 请求 Mapbox Static Images API。注意 URL 坐标顺序是 {long},{lat}。
// ctx 派生自 RPC 请求并叠加总超时，客户端断开时不会继续占着 worker。
func (p *mapboxTileProxy) fetch(ctx context.Context, lat, long float64, w, h, zoom int, retina string) ([]byte, error) {
	endpoint := fmt.Sprintf("%s%s/%.5f,%.5f,%d/%dx%d%s?access_token=%s&attribution=false&logo=false",
		p.baseURL, mapboxStaticStyleBase, long, lat, zoom, w, h, retina, url.QueryEscape(p.token))
	fetchCtx, cancel := context.WithTimeout(ctx, mapTileFetchTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(fetchCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		// 构造请求失败的错误文本会带完整 URL（含 access_token 与经纬度），返回前脱敏并去掉 URL。
		return nil, fmt.Errorf("build map tile request: %s", p.redactToken(safeURLError(err)))
	}
	resp, err := p.client.Do(req)
	if err != nil {
		// 传输层错误会带完整 URL（含 access_token 与经纬度），返回/记录前脱敏并去掉 URL。
		return nil, fmt.Errorf("fetch map tile: %s", p.redactToken(safeURLError(err)))
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("fetch map tile: upstream status %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, mapTileMaxFetchBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read map tile body: %s", p.redactToken(safeURLError(err)))
	}
	if len(data) == 0 || len(data) > mapTileMaxFetchBytes {
		return nil, fmt.Errorf("map tile body size invalid: %d", len(data))
	}
	if mime := mapTileMime(data); mime == "" {
		return nil, errors.New("map tile body is not an image")
	}
	return data, nil
}

func (p *mapboxTileProxy) cachePath(key string) string {
	sum := sha256.Sum256([]byte(key))
	return filepath.Join(p.dir, hex.EncodeToString(sum[:])+".img")
}

func (p *mapboxTileProxy) store(path string, data []byte) error {
	if err := os.MkdirAll(p.dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(p.dir, "tile-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		os.Remove(tmpName)
		return err
	}
	return nil
}

// noteStored 在成功写盘后累计占用；超过上限时异步节流触发磁盘淘汰，不阻塞 RPC worker。
func (p *mapboxTileProxy) noteStored(n int) {
	if p.diskBytes.Add(int64(n)) > p.maxDiskBytes {
		p.triggerSweep()
		return
	}
	// 低占用时低频打扫一次（回收崩溃遗留 .tmp / 校准 diskBytes），每小时最多一次。
	if time.Now().UnixNano()-p.lastSweep.Load() >= int64(mapTileSweepIdleInterval) {
		p.triggerSweep()
	}
}

func (p *mapboxTileProxy) triggerSweep() {
	now := time.Now().UnixNano()
	if now-p.lastSweep.Load() < int64(mapTileSweepInterval) {
		return
	}
	if !p.sweepRunning.CompareAndSwap(false, true) {
		return
	}
	p.lastSweep.Store(now)
	go func() {
		defer p.sweepRunning.Store(false)
		p.sweepDisk()
	}()
}

// safeURLError 取 *url.Error 的内层错误文本，避免完整 URL（含 access_token 与用户经纬度）
// 进入错误信息/日志；非 URL 错误原样返回。
func safeURLError(err error) string {
	var urlErr *url.Error
	if errors.As(err, &urlErr) && urlErr.Err != nil {
		return urlErr.Err.Error()
	}
	return err.Error()
}

// redactToken 把错误文本里的 access token（原始或 URL 转义形式）替换成占位符。
func (p *mapboxTileProxy) redactToken(s string) string {
	if p.token == "" {
		return s
	}
	s = strings.ReplaceAll(s, p.token, "***")
	if escaped := url.QueryEscape(p.token); escaped != p.token {
		s = strings.ReplaceAll(s, escaped, "***")
	}
	return s
}

// cachedMemTile 从内存热缓存/兜底缓存取字节（在 TTL 内）。
func (p *mapboxTileProxy) cachedMemTile(key string) ([]byte, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	entry, ok := p.memTiles[key]
	if !ok {
		return nil, false
	}
	if time.Since(entry.at) > mapTileMemTTL {
		p.memBytes -= len(entry.data)
		delete(p.memTiles, key)
		return nil, false
	}
	return entry.data, true
}

// rememberMemTile 暂存字节（落盘命中热缓存 / 写盘失败兜底）；超出总量上限按最旧淘汰。
func (p *mapboxTileProxy) rememberMemTile(key string, data []byte) {
	if len(data) == 0 || len(data) > mapTileMemMaxBytes/2 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	if _, ok := p.memTiles[key]; ok {
		// 已在缓存里（含写盘失败后的兜底），无需重复写入或触发淘汰。
		return
	}
	if now.Sub(p.memSwept) >= mapTileFailureSweepInterval {
		for k, entry := range p.memTiles {
			if now.Sub(entry.at) > mapTileMemTTL {
				p.memBytes -= len(entry.data)
				delete(p.memTiles, k)
			}
		}
		p.memSwept = now
	}
	for p.memBytes+len(data) > mapTileMemMaxBytes && len(p.memTiles) > 0 {
		oldestKey := ""
		var oldestAt time.Time
		for k, entry := range p.memTiles {
			if oldestKey == "" || entry.at.Before(oldestAt) {
				oldestKey, oldestAt = k, entry.at
			}
		}
		p.memBytes -= len(p.memTiles[oldestKey].data)
		delete(p.memTiles, oldestKey)
	}
	p.memTiles[key] = memTileEntry{data: data, at: now}
	p.memBytes += len(data)
}

// 统计上游pull
func (p *mapboxTileProxy) allowFetch(userID int64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	kept := p.fetchTimes[:0]
	for _, at := range p.fetchTimes {
		if now.Sub(at) <= mapTileFetchRateWindow {
			kept = append(kept, at)
		}
	}
	p.fetchTimes = kept
	if len(p.fetchTimes) >= mapTileFetchRateLimit {
		return false
	}
	if userID != 0 {
		if now.Sub(p.userFetchSwept) >= mapTileFetchRateWindow || len(p.userFetch) >= mapTileUserFetchMaxEntries {
			for k, times := range p.userFetch {
				if len(times) == 0 || now.Sub(times[len(times)-1]) > mapTileFetchRateWindow {
					delete(p.userFetch, k)
				}
			}
			p.userFetchSwept = now
		}
		times := p.userFetch[userID]
		userKept := times[:0]
		for _, at := range times {
			if now.Sub(at) <= mapTileFetchRateWindow {
				userKept = append(userKept, at)
			}
		}
		if len(userKept) >= mapTileFetchUserLimit {
			p.userFetch[userID] = userKept
			return false
		}
		p.userFetch[userID] = append(userKept, now)
	}
	p.fetchTimes = append(p.fetchTimes, now)
	return true
}

// sweepDisk 量一遍缓存目录大小，超出上限按 mtime 最旧淘汰到 90%（跳过刚写入的文件，
// 保护正在分片下载的图片），同时回收崩溃遗留的过期 .tmp。启动时同步跑一次，之后由
// triggerSweep 在后台 goroutine 里节流执行。
func (p *mapboxTileProxy) sweepDisk() {
	p.sweepMu.Lock()
	defer p.sweepMu.Unlock()
	entries, err := os.ReadDir(p.dir)
	if err != nil {
		return
	}
	type tileFile struct {
		name string
		size int64
		mod  time.Time
	}
	var files []tileFile
	var total int64
	now := time.Now()
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue
		}
		if strings.HasSuffix(entry.Name(), ".tmp") {
			if now.Sub(info.ModTime()) > mapTileTmpMaxAge {
				_ = os.Remove(filepath.Join(p.dir, entry.Name()))
			}
			continue
		}
		if !strings.HasSuffix(entry.Name(), ".img") {
			continue
		}
		files = append(files, tileFile{name: entry.Name(), size: info.Size(), mod: info.ModTime()})
		total += info.Size()
	}
	p.diskBytes.Store(total)
	if total <= p.maxDiskBytes {
		return
	}
	sort.Slice(files, func(i, j int) bool { return files[i].mod.Before(files[j].mod) })
	target := p.maxDiskBytes * 9 / 10
	cutoff := now.Add(-mapTileDiskMinAge)
	removed := 0
	for _, f := range files {
		if total <= target {
			break
		}
		if f.mod.After(cutoff) {
			continue
		}
		if err := os.Remove(filepath.Join(p.dir, f.name)); err == nil {
			total -= f.size
			removed++
		}
	}
	p.diskBytes.Store(total)
	if removed > 0 {
		slog.Info("map tile cache swept", "removed", removed, "remaining_bytes", total)
	}
}

func (p *mapboxTileProxy) recentlyFailed(key string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	at, ok := p.failures[key]
	if !ok {
		return false
	}
	if time.Since(at) > mapTileFailureTTL {
		delete(p.failures, key)
		return false
	}
	return true
}

// markFailed 记负缓存；全量过期清理按 mapTileFailureSweepInterval 节流，且表满时整体重建，
// 避免每次失败都 O(n) 扫描整张 map（高并发失败下会变成 O(n²) CPU）。
func (p *mapboxTileProxy) markFailed(key string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	if len(p.failures) >= mapTileFailureMaxEntries {
		p.failures = make(map[string]time.Time)
	}
	if now.Sub(p.failuresSwept) >= mapTileFailureSweepInterval {
		for k, at := range p.failures {
			if now.Sub(at) > mapTileFailureTTL {
				delete(p.failures, k)
			}
		}
		p.failuresSwept = now
	}
	p.failures[key] = now
}

// mapTileMime 按魔数识别图片类型；非图片返回空串。
func mapTileMime(data []byte) string {
	switch {
	case len(data) > 8 && data[0] == 0x89 && data[1] == 'P' && data[2] == 'N' && data[3] == 'G':
		return "image/png"
	case len(data) > 3 && data[0] == 0xFF && data[1] == 0xD8:
		return "image/jpeg"
	case len(data) > 12 && string(data[0:4]) == "RIFF" && string(data[8:12]) == "WEBP":
		return "image/webp"
	default:
		return ""
	}
}
